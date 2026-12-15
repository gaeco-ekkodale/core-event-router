// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Gaeco.Graph.Projection.Entities;
using Gaeco.Graph.Projection.Internal;
using Gaeco.UseCase.Projection;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Gaeco.Graph.Contracts;
using static Gaeco.Graph.Projection.Tests.TestEvents;

namespace Gaeco.Graph.Projection.Tests;

/// <summary>
/// The reader against a real broker with transactions, and PostgreSQL. Each test has use cases of its
/// own and tells the reader only those.
/// </summary>
public sealed class GraphProjectionKafkaTests(Containers containers) : IAsyncLifetime
{
    /// <summary>What the reader logs when it reads a topic anew.</summary>
    private const string AnewMessage = "anew from its start";

    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(90);

    private readonly string _connectionString = containers.SkipReason is null ? containers.NewDatabase() : "";
    private readonly string _group = $"group_{Guid.NewGuid():N}";
    private readonly Guid _useCase = Guid.NewGuid();
    private readonly ConcurrentDictionary<string, bool> _topics = new();
    private readonly List<IHost> _hosts = [];
    private IHost? _host;
    private IProducer<string?, byte[]?>? _producer;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private HandlerLog Log { get; } = new();

    private LogCapture Logs { get; } = new();

    private GraphProjectionProgress Progress => _host!.Services.GetRequiredService<IGraphProjectionProgress>().Current;

    private GraphTopicProgress TopicProgress => ProgressOf(_useCase);

    public async ValueTask InitializeAsync()
    {
        if (containers.SkipReason is not null)
            return;
        await using var db = NewDb();
        await db.Database.EnsureCreatedAsync(Ct);
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var host in _hosts)
        {
            await host.StopAsync(CancellationToken.None);
            host.Dispose();
        }
        _producer?.Dispose();
        if (containers.SkipReason is null && !_topics.IsEmpty)
        {
            using var admin = Admin();
            try
            {
                await admin.DeleteTopicsAsync(_topics.Keys);
            }
            catch (DeleteTopicsException)
            {
                // Deleted by the test already.
            }
        }
    }

    [Fact]
    public async Task NormalRead_StoresNodesRelationsAndThePosition()
    {
        containers.SkipWithoutDocker();
        await CreateTopicAsync(_useCase);
        await SendAsync(_useCase, Node("a"), Node("b", version: 3), Relation("a", "b"),
            new BatchApplied { BatchId = "batch-1", App = "app-excelimport", Source = "app-excelimport", Nodes = 2, Relations = 1 });

        await StartAsync();

        await WaitUntilAsync(_useCase, "a", "b");
        var b = (await NodesAsync(_useCase))[1];
        Assert.Equal(("Room", NodeStatus.Active, 3L), (b.Classification, b.Status, b.Version));
        using (var values = JsonDocument.Parse(b.Values))
        {
            Assert.Equal("Room b", values.RootElement.GetProperty("Name").GetString());
            Assert.Equal(JsonValueKind.Null, values.RootElement.GetProperty("Area").ValueKind);
        }
        Assert.Equal("batch-1", b.CausedBy);
        Assert.Equal(["a>b"], (await RelationsAsync(_useCase, visibleOnly: true)).Select(r => Key(r)));
        Assert.Equal([("a", true), ("b", true)], Log.UpsertedNodes);
        Assert.Equal(["a>b"], Log.UpsertedRelations);
        await using (var db = NewDb())
        {
            var batch = await new GraphQueries<SampleDbContext>(db).Batches.SingleAsync(Ct);
            Assert.Equal((_useCase, "batch-1", "app-excelimport", 2, 1), (batch.UseCaseId, batch.BatchId, batch.Source, batch.Nodes, batch.Relations));
        }

        var checkpoint = await CheckpointAsync(_useCase);
        Assert.Equal((5L, _group), (checkpoint.NextOffset, checkpoint.ConsumerGroup));
        Assert.Equal(new GraphTopicProgress { Position = 5, CaughtUp = true }, TopicProgress);
    }

    [Fact]
    public async Task AbortedTransaction_StaysInvisible()
    {
        containers.SkipWithoutDocker();
        await CreateTopicAsync(_useCase);
        await StartAsync();

        await SendAsync(_useCase, Node("a"));
        await SendAsync(_useCase, abort: true, Node("b"), DeleteNode("a"));
        await SendAsync(_useCase, Node("c"));

        await WaitUntilAsync(_useCase, "a", "c");
        Assert.Empty(Log.DeletedNodes);
        Assert.DoesNotContain(("b", true), Log.UpsertedNodes);
    }

    [Fact]
    public async Task Tombstones_DeleteByKey_AndFireTheDeletionHooks()
    {
        containers.SkipWithoutDocker();
        await CreateTopicAsync(_useCase);
        await SendAsync(_useCase, Node("a"), Node("b"), Relation("a", "b"));
        await StartAsync();
        await WaitUntilAsync(_useCase, "a", "b");

        // The last message of a key in a batch counts: b is deleted and written again.
        await SendAsync(_useCase, DeleteRelation("a", "b"), DeleteNode("a"), DeleteNode("ghost"), DeleteNode("b"), Node("b", version: 2));

        await WaitUntilAsync(_useCase, "b");
        Assert.Empty(await RelationsAsync(_useCase));
        Assert.Equal(["a"], Log.DeletedNodes);
        Assert.Equal(["a>b"], Log.DeletedRelations);
        Assert.Equal(("b", false), Log.UpsertedNodes[^1]);
    }

    [Fact]
    public async Task NewerContractVersion_IsSkippedQuietly_WhateverItsKey()
    {
        containers.SkipWithoutDocker();
        await CreateTopicAsync(_useCase);
        await StartAsync();

        await SendRawAsync(_useCase, GraphKeys.Node("x"), "NodeRenamed", "{}");
        await SendRawAsync(_useCase, "run/1", "RunStarted", "{}");
        await SendRawAsync(_useCase, "run/1", "RunDeleted", null);
        await SendAsync(_useCase, Node("a"));

        await WaitUntilAsync(_useCase, "a");
        Assert.DoesNotContain(Logs.Messages, m => m.Contains("Skipping", StringComparison.Ordinal));
    }

    [Fact]
    public async Task UndecodableMessage_IsSkipped_ReaderContinues()
    {
        containers.SkipWithoutDocker();
        await CreateTopicAsync(_useCase);
        await StartAsync();
        const string node = """{"NodeId":"x","Classification":"Room","Version":1,"Status":"Active","CausedBy":"b"}""";

        await SendRawAsync(_useCase, GraphKeys.Node("x"), GraphEventTypes.NodeUpserted, "not json");
        await SendRawAsync(_useCase, GraphKeys.Node("x"), GraphEventTypes.NodeUpserted, """{"Version":1,"Status":"Active","CausedBy":"b"}""");
        await SendRawAsync(_useCase, GraphKeys.Node("x"), GraphEventTypes.NodeUpserted, node.Replace("\"Room\"", "\"\"", StringComparison.Ordinal));
        await SendRawAsync(_useCase, GraphKeys.Relation("x", "p", "y"), GraphEventTypes.NodeUpserted, node);
        await SendRawAsync(_useCase, "weird", GraphEventTypes.NodeUpserted, node);
        // A body under a tombstone type, and one without a type: malformed, not of a newer contract version.
        await SendRawAsync(_useCase, GraphKeys.Node("x"), GraphEventTypes.NodeDeleted, node);
        await SendRawAsync(_useCase, GraphKeys.Node("x"), null, node);
        await SendAsync(_useCase, Node("a"));

        await WaitUntilAsync(_useCase, "a");
        Assert.Equal(7, Logs.Messages.Count(m => m.StartsWith($"Skipping {Topic(_useCase)} [[0]] @", StringComparison.Ordinal)));
        Assert.Contains(Logs.Messages, m => m.Contains("(NodeUpserted, key weird)", StringComparison.Ordinal) && m.Contains("no state key", StringComparison.Ordinal));
        Assert.Contains(Logs.Messages, m => m.Contains("without a Classification", StringComparison.Ordinal));
        Assert.Contains(Logs.Messages, m => m.Contains("(NodeDeleted, key node/x)", StringComparison.Ordinal) && m.Contains("tombstone", StringComparison.Ordinal));
        Assert.Contains(Logs.Messages, m => m.Contains("without the ce_type header", StringComparison.Ordinal));
    }

    [Fact]
    public async Task KeyNotBodyId_IsSkipped()
    {
        containers.SkipWithoutDocker();
        await CreateTopicAsync(_useCase);
        await StartAsync();

        await SendRawAsync(_useCase, GraphKeys.Node("a"), GraphEventTypes.NodeUpserted,
            """{"NodeId":"b","Classification":"Room","Version":1,"Status":"Active","CausedBy":"b"}""");
        await SendAsync(_useCase, Node("c"));

        await WaitUntilAsync(_useCase, "c");
        Assert.Contains(Logs.Messages, m => m.Contains("key node/a): The body names node b, the key a", StringComparison.Ordinal));
    }

    [Fact]
    public async Task ReadAnew_KeepsTheRows_AndTellsOnlyTheNetChange()
    {
        containers.SkipWithoutDocker();
        await CreateTopicAsync(_useCase);
        // Deleted and recreated, changed and changed back: the topic keeps it all until compaction.
        await SendAsync(_useCase, Node("a"), Node("b"), Relation("a", "b"));
        await SendAsync(_useCase, DeleteNode("a"), DeleteRelation("a", "b"));
        await SendAsync(_useCase, Node("a"), Relation("a", "b"));
        await SendAsync(_useCase, Node("b", version: 2));
        await SendAsync(_useCase, Node("b"));
        await StartAsync();
        await WaitUntilAsync(_useCase, "a", "b");
        await StopAsync();

        // A position outside the partition: the next start reads all of it again.
        await ExecuteAsync("UPDATE graph_checkpoint SET next_offset = 1000");
        await SendAsync(_useCase, Node("c"), DeleteNode("b"));
        Log.Clear();
        await StartAsync();

        await WaitUntilAsync(_useCase, "a", "c");
        Assert.Contains(Logs.Messages, m => m.Contains(AnewMessage, StringComparison.Ordinal) && m.Contains("outside the partition", StringComparison.Ordinal));
        // The history of a in the topic deletes nothing; b goes at the end, as it is no longer on the topic.
        Assert.Equal(["b"], Log.DeletedNodes);
        Assert.Empty(Log.DeletedRelations);
        Assert.Contains(("c", true), Log.UpsertedNodes);
        Assert.DoesNotContain(Log.UpsertedNodes, n => n.Item1 == "a");
        Assert.Empty(Log.UpsertedRelations);
        Assert.False(TopicProgress.Rebuilding);
        Assert.False((await CheckpointAsync(_useCase)).Rebuilding);
    }

    [Fact]
    public async Task ReadAnew_AHandlerFailsAtTheEnd_TheRestartFinishesIt()
    {
        containers.SkipWithoutDocker();
        await CreateTopicAsync(_useCase);
        await SendAsync(_useCase, Node("a"), Node("b"));
        await StartAsync();
        await WaitUntilAsync(_useCase, "a", "b");
        await StopAsync();
        await ExecuteAsync("UPDATE graph_checkpoint SET next_offset = 1000");
        await SendAsync(_useCase, DeleteNode("b"));
        Log.Clear();

        // Deleting b at the end fails once; the reader restarts, resumes the rebuild and deletes it.
        Log.FailuresLeft = 1;
        await StartAsync();

        await WaitUntilAsync(_useCase, "a");
        Assert.Equal(["b"], Log.DeletedNodes);
        Assert.Empty(Log.UpsertedNodes);
        Assert.Contains(Logs.Messages, m => m.Contains("restarting in 1 s", StringComparison.Ordinal));
        Assert.Null(Progress.LastError);
        // The failed call's writes were rolled back.
        var handled = await HandledAsync();
        Assert.Equal(["b"], handled.Where(h => h.Hook == "NodeDeleted").Select(h => h.Key));
    }

    [Fact]
    public async Task TwoReaders_OnOneDatabase_NoDoubleHooks()
    {
        containers.SkipWithoutDocker();
        await CreateTopicAsync(_useCase);
        await StartAsync();
        await WaitUntilAsync(_useCase);
        // In a consumer group of its own: in the same group it would get no topic.
        var second = await StartHostAsync(o => o.ConsumerGroup = _group + "_second");
        var ids = Ids(20);

        foreach (var id in ids)
            await SendAsync(_useCase, Node(id));
        await SendAsync(_useCase, DeleteNode(ids[0]));

        await WaitUntilAsync(_useCase, [.. ids.Skip(1)]);
        await Task.Delay(TimeSpan.FromSeconds(2), Ct);
        var handled = await HandledAsync();
        Assert.Equal(ids.Count + 1, handled.Count);
        Assert.Equal(ids, handled.Where(h => h.Hook == "NodeUpserted").Select(h => h.Key).Order(StringComparer.Ordinal));
        Assert.Contains(Logs.Messages, m => m.Contains("Another reader moved the read position", StringComparison.Ordinal));
        Assert.False(second.Services.GetRequiredService<IGraphProjectionProgress>().Current.Rebuilding);
    }

    [Fact]
    public async Task RecreatedEmptyTopic_KeepsTheRows_UntilTheRouterPublishesAgain_ThenOnlyTheNetChange()
    {
        containers.SkipWithoutDocker();
        await CreateTopicAsync(_useCase);
        await SendAsync(_useCase, Node("a"), Node("b"), Node("c"), Relation("a", "b"));
        await StartAsync();
        await WaitUntilAsync(_useCase, "a", "b", "c");
        await StopAsync();
        await DeleteTopicAsync(_useCase);
        await CreateTopicAsync(_useCase);
        Log.Clear();

        await StartAsync();

        await WaitUntilAsync(() => Logs.Messages.Any(m => m.Contains("holds no message", StringComparison.Ordinal)), "the reader waits for messages");
        Assert.Empty(Log.Batches);
        Assert.Equal(["a", "b", "c"], await NodeIdsAsync(_useCase));
        Assert.True(TopicProgress.Rebuilding);
        Assert.False(Progress.CaughtUp);

        // The router publishes its state again.
        await SendAsync(_useCase, Node("a"), Node("b", version: 2));

        await WaitUntilAsync(_useCase, "a", "b");
        Assert.Equal(["c"], Log.DeletedNodes);
        Assert.Equal(["a>b"], Log.DeletedRelations);
        Assert.Equal([("b", false)], Log.UpsertedNodes);
        Assert.False(TopicProgress.Rebuilding);
    }

    [Fact]
    public async Task TopicRecreatedShorterWhileReading_IsReadAnew()
    {
        containers.SkipWithoutDocker();
        var old = Ids(600);
        var fresh = Ids(1, start: 1000);
        await CreateTopicAsync(_useCase);
        await SendAsync(_useCase, Node(old[0]));
        // Small fetches: the rest of the old topic waits in the broker while the reader is held.
        await StartAsync(o => o.ConfigureKafka = c => c.Set("queued.max.messages.kbytes", "1"));
        await WaitUntilAsync(_useCase, old[0]);
        var blocked = new TaskCompletionSource();
        var release = new TaskCompletionSource();
        Log.OnCall = async (_, _) =>
        {
            blocked.TrySetResult();
            await release.Task;
        };
        foreach (var part in old.Skip(1).Chunk(100))
            await SendAsync(_useCase, [.. part.Select(id => Node(id))]);
        await blocked.Task.WaitAsync(Timeout, Ct);

        // The held batch ends past offset 2, where the new topic ends.
        await DeleteTopicAsync(_useCase);
        await CreateTopicAsync(_useCase);
        await SendAsync(_useCase, [.. fresh.Select(id => Node(id))]);
        Log.OnCall = null;
        release.TrySetResult();

        await WaitUntilAsync(_useCase, [.. fresh]);
        // Seen as a read error, or as a topic revoked that is gone and assigned again: read anew either way.
        Assert.Contains(Logs.Messages, m => m.Contains(AnewMessage, StringComparison.Ordinal));
        Assert.DoesNotContain(Logs.Messages, m => m.Contains("Removing the use case", StringComparison.Ordinal));
        var deleted = Log.DeletedNodes;
        Assert.Equal(deleted.Count, deleted.Distinct().Count());
        Assert.All(deleted, id => Assert.Contains(id, old));
        Assert.Contains(old[0], deleted);
    }

    [Fact]
    public async Task CleanStart_OnAnEmptyTopic_IsCaughtUpAtOnce()
    {
        containers.SkipWithoutDocker();
        await CreateTopicAsync(_useCase);
        await SendAsync(_useCase, abort: true, Node("a"));

        await StartAsync();

        await WaitUntilAsync(_useCase);
        Assert.Equal(new GraphTopicProgress { CaughtUp = true, Position = 2 }, TopicProgress);
        Assert.Equal(2, (await CheckpointAsync(_useCase)).NextOffset);
        Assert.Empty(Log.Batches);
    }

    [Fact]
    public async Task CleanStart_WithoutTopics_IsCaughtUp_AndATopicAssignedLater_IsRead()
    {
        containers.SkipWithoutDocker();

        await StartAsync(QuickRefresh);

        await WaitUntilAsync(() => Progress.CaughtUp, "caught up without use cases");
        Assert.DoesNotContain(_useCase, Progress.UseCases);

        await CreateTopicAsync(_useCase);
        await SendAsync(_useCase, Node("a"));

        await WaitUntilAsync(_useCase, "a");
        Assert.Equal([_useCase], Progress.UseCases);
        Assert.DoesNotContain(Logs.Messages, m => m.Contains("Restarting", StringComparison.Ordinal));
    }

    [Fact]
    public async Task TopicNoLongerVisible_ItsUseCaseIsHiddenWithItsRows_AndVisibleAgain_OnlyTheNetChange()
    {
        containers.SkipWithoutDocker();
        var other = Guid.NewGuid();
        await CreateTopicAsync(_useCase);
        await CreateTopicAsync(other);
        await SendAsync(_useCase, Node("a"));
        await SendAsync(other, Node("x"), Relation("x", "y"));
        await StartAsync(QuickRefresh);
        await WaitUntilAsync(other, "x");
        await WaitUntilAsync(_useCase, "a");
        Log.Clear();

        // Withdrawn from the client or deleted: either way the client no longer sees the topic.
        await DeleteTopicAsync(other);

        await WaitUntilAsync(() => Progress.CaughtUp && !Progress.Topics.ContainsKey(Topic(other)), "the use case is hidden");
        await WaitForLogAsync("hidden until the topic is assigned again or the use case is deleted");
        Assert.Equal([_useCase], Progress.UseCases);
        Assert.Equal(["x"], await NodeIdsAsync(other));
        Assert.Single(await RelationsAsync(other));
        Assert.Empty(Log.Batches);
        Assert.Equivalent(new[] { Topic(_useCase), Topic(other) }, await CheckpointTopicsAsync(), strict: true);

        await SendAsync(_useCase, Node("b"));
        await WaitUntilAsync(_useCase, "a", "b");
        Log.Clear();

        // Back, shorter than the stored position: read anew, and only the relation is no longer on it.
        await CreateTopicAsync(other);
        await SendAsync(other, Node("x"));

        await WaitUntilAsync(async () => ProgressOf(other).CaughtUp && (await RelationsAsync(other)).Count == 0, "the use case is read again");
        Assert.Equal(["x>y"], Log.DeletedRelations);
        Assert.Empty(Log.DeletedNodes);
        Assert.Empty(Log.UpsertedNodes);
        Assert.Equal(["x"], await NodeIdsAsync(other));
        Assert.Contains(other, Progress.UseCases);
        Assert.DoesNotContain(Logs.Messages, m => m.Contains("Removing the use case", StringComparison.Ordinal));
    }

    [Fact]
    public async Task HiddenUseCase_IsHeld_AndForgettingItRemovesItWithTheHandlers()
    {
        containers.SkipWithoutDocker();
        var other = Guid.NewGuid();
        await CreateTopicAsync(_useCase);
        await CreateTopicAsync(other);
        await SendAsync(_useCase, Node("a"));
        await SendAsync(other, Node("x"), Relation("x", "y"));
        await StartAsync(QuickRefresh);
        await WaitUntilAsync(other, "x");
        await WaitUntilAsync(_useCase, "a");
        await DeleteTopicAsync(other);
        await WaitUntilAsync(() => Progress.CaughtUp && !Progress.Topics.ContainsKey(Topic(other)), "the use case is hidden");
        Log.Clear();

        Assert.Equal([other], await HeldAsync());

        await ForgetAsync(other);

        Assert.Equal([Topic(_useCase)], await CheckpointTopicsAsync());
        Assert.Empty(await HeldAsync());
        Assert.Empty(await NodeIdsAsync(other));
        Assert.Empty(await RelationsAsync(other));
        Assert.Equal(["x"], Log.DeletedNodes);
        Assert.Equal(["x>y"], Log.DeletedRelations);
        Assert.All(Log.Batches, b => Assert.Equal(other, b.UseCaseId));
        Assert.Equal(["a"], await NodeIdsAsync(_useCase));
        Assert.Equal([_useCase], Progress.UseCases);
    }

    [Fact]
    public async Task UseCaseRead_IsNotHeld_ForgettingItIsLeftToItsTopic_AndTheRestGoesOnceItIsHidden()
    {
        containers.SkipWithoutDocker();
        await CreateTopicAsync(_useCase);
        await SendAsync(_useCase, Node("a"), Node("b"));
        await StartAsync(QuickRefresh);
        await WaitUntilAsync(_useCase, "a", "b");
        Log.Clear();

        Assert.Empty(await HeldAsync());
        await ForgetAsync(_useCase);

        Assert.Equal(["a", "b"], await NodeIdsAsync(_useCase));
        Assert.Empty(Log.Batches);
        Assert.Equal([_useCase], Progress.UseCases);

        // The router deletes the rows on the topic, then the topic; b is left over here.
        await SendAsync(_useCase, DeleteNode("a"));
        await WaitUntilAsync(_useCase, "b");
        Assert.Equal(["a"], Log.DeletedNodes);
        await DeleteTopicAsync(_useCase);
        await WaitUntilAsync(() => !Progress.Topics.ContainsKey(Topic(_useCase)), "the use case is hidden");
        Assert.Equal([_useCase], await HeldAsync());

        await ForgetAsync(_useCase);

        Assert.Empty(await CheckpointTopicsAsync());
        Assert.Empty(await NodeIdsAsync(_useCase));
        Assert.Equal(["a", "b"], Log.DeletedNodes);
        Assert.Empty(Progress.UseCases);
    }

    [Fact]
    public async Task TopicRecreatedShorter_WhileIdle_IsReadAnew()
    {
        containers.SkipWithoutDocker();
        await CreateTopicAsync(_useCase);
        await SendAsync(_useCase, Node("a"), Node("b"), Node("c"));
        await StartAsync();
        await WaitUntilAsync(_useCase, "a", "b", "c");
        Log.Clear();

        await DeleteTopicAsync(_useCase);
        await CreateTopicAsync(_useCase);
        await SendAsync(_useCase, Node("a"));

        await WaitUntilAsync(_useCase, "a");
        // Read anew after the read error, or once the topic revoked as gone is assigned again: only b and c change.
        Assert.Contains(Logs.Messages, m => m.Contains(AnewMessage, StringComparison.Ordinal));
        Assert.Equal(["b", "c"], Log.DeletedNodes);
        Assert.Empty(Log.UpsertedNodes);
    }

    [Fact]
    public async Task UnreadMessagesOlderThanDeleteRetention_AreReadAnew_APositionAtTheEndIsNot()
    {
        containers.SkipWithoutDocker();
        var old = DateTimeOffset.UtcNow - StartPosition.DeleteRetention - TimeSpan.FromDays(1);
        await CreateTopicAsync(_useCase);
        await SendAsync(_useCase, old, Node("a"));
        await StartAsync();
        await WaitUntilAsync(_useCase, "a");
        await StopAsync();
        // At the end, however old the messages: nothing missed.
        await StartAsync();
        await WaitUntilAsync(_useCase, "a");
        Assert.DoesNotContain(Logs.Messages, m => m.Contains(AnewMessage, StringComparison.Ordinal) && !m.Contains("no position is stored", StringComparison.Ordinal));
        await StopAsync();
        Log.Clear();

        await SendAsync(_useCase, old, Node("b"));
        await StartAsync();

        await WaitUntilAsync(_useCase, "a", "b");
        Assert.Contains(Logs.Messages, m => m.Contains(AnewMessage, StringComparison.Ordinal) && m.Contains("delete.retention.ms", StringComparison.Ordinal));
        Assert.Empty(Log.DeletedNodes);
        Assert.Equal([("b", true)], Log.UpsertedNodes);
    }

    [Fact]
    public async Task CaughtUp_WithoutWaitingForAnEmptyFetchAnswer()
    {
        containers.SkipWithoutDocker();
        var other = Guid.NewGuid();
        await CreateTopicAsync(_useCase);
        await CreateTopicAsync(other);
        // The broker holds an empty fetch for fetch.wait.max.ms (5 s); the end is known before.
        var quick = TimeSpan.FromSeconds(4.5);
        var clock = System.Diagnostics.Stopwatch.StartNew();
        await StartAsync();
        await WaitUntilAsync(_useCase);
        Assert.InRange(clock.Elapsed, TimeSpan.Zero, quick);

        // How soon the broker answers a held fetch once messages arrive is up to the broker, not the reader.
        await SendAsync(_useCase, Node("a"));
        await WaitUntilAsync(_useCase, "a");
        Assert.Equal(2, (await CheckpointAsync(_useCase)).NextOffset);

        // Messages while the reader is at the end.
        await SendAsync(_useCase, Node("b"));
        await SendAsync(other, Node("x"));
        await WaitUntilAsync(_useCase, "a", "b");
        await WaitUntilAsync(other, "x");
        Assert.Equal((4L, 2L), ((await CheckpointAsync(_useCase)).NextOffset, (await CheckpointAsync(other)).NextOffset));

        // Stopping does not wait for the fetch the broker holds.
        clock.Restart();
        await StopAsync();
        Assert.InRange(clock.Elapsed, TimeSpan.Zero, TimeSpan.FromSeconds(10));
    }

    [Fact]
    public async Task TopicRecreatedWhileCaughtUpAndIdle_EndsWithTheNewState()
    {
        containers.SkipWithoutDocker();
        await CreateTopicAsync(_useCase);
        await SendAsync(_useCase, Node("a"), Node("b"));
        await StartAsync();
        await WaitUntilAsync(_useCase, "a", "b");
        await Task.Delay(TimeSpan.FromSeconds(2), Ct);
        Log.Clear();

        await DeleteTopicAsync(_useCase);
        await CreateTopicAsync(_useCase);
        await SendAsync(_useCase, Node("a"));

        // The fetch at the old position is out of range, or the topic is revoked as gone and assigned again: read anew either way.
        await WaitUntilAsync(_useCase, "a");
        Assert.Equal(["b"], Log.DeletedNodes);
        Assert.Empty(Log.UpsertedNodes);
    }

    [Fact]
    public async Task TopicGoneWhileTheServiceWasDown_IsHiddenAtStart()
    {
        containers.SkipWithoutDocker();
        var other = Guid.NewGuid();
        await CreateTopicAsync(_useCase);
        await CreateTopicAsync(other);
        await SendAsync(_useCase, Node("a"));
        await SendAsync(other, Node("x"));
        await StartAsync();
        await WaitUntilAsync(other, "x");
        await WaitUntilAsync(_useCase, "a");
        await StopAsync();
        await DeleteTopicAsync(other);
        Log.Clear();

        await StartAsync();

        await WaitUntilAsync(_useCase, "a");
        Assert.Equal(["x"], await NodeIdsAsync(other));
        Assert.Empty(Log.Batches);
        Assert.Equal([Topic(_useCase)], Progress.Topics.Keys);
        Assert.Contains(Logs.Messages, m => m.Contains($"does not read {Topic(other)}; it keeps the rows of its use case hidden", StringComparison.Ordinal));
    }

    [Fact]
    public async Task RemovalInterrupted_ThenTheTopicIsVisibleAgain_IsRebuilt_WithoutChangesForTheHandlers()
    {
        containers.SkipWithoutDocker();
        await CreateTopicAsync(_useCase);
        await SendAsync(_useCase, Node("a"), Node("b"), Relation("a", "b"));
        await StartAsync(QuickRefresh);
        await WaitUntilAsync(_useCase, "a", "b");
        await DeleteTopicAsync(_useCase);
        await WaitUntilAsync(() => !Progress.Topics.ContainsKey(Topic(_useCase)), "the use case is hidden");
        Log.Clear();

        // The removal of the deleted use case fails while it deletes the rows.
        Log.FailWhen = c => c is NodeDeletedChange;
        await Assert.ThrowsAnyAsync<Exception>(() => ForgetAsync(_useCase));
        Assert.Equal(GraphCheckpoints.Clearing, (await CheckpointAsync(_useCase)).NextOffset);
        Assert.DoesNotContain(_useCase, Progress.UseCases);

        await CreateTopicAsync(_useCase);
        await SendAsync(_useCase, Node("a"), Node("b"), Relation("a", "b"));
        Log.FailWhen = null;

        // The rolled-back rows are there all along: wait for the rebuild to end.
        await WaitUntilAsync(async () => TopicProgress.CaughtUp && (await CheckpointAsync(_useCase)) is { Rebuilding: false, NextOffset: > 0 },
            "the topic is read anew");
        Assert.Contains(Logs.Messages, m => m.Contains(AnewMessage, StringComparison.Ordinal));
        Assert.Equal(["a", "b"], await NodeIdsAsync(_useCase));
        Assert.Single(await RelationsAsync(_useCase));
        Assert.Empty(Log.Batches);
    }

    [Fact]
    public async Task Restart_ResumesAtTheStoredPosition()
    {
        containers.SkipWithoutDocker();
        await CreateTopicAsync(_useCase);
        await StartAsync();
        await SendAsync(_useCase, Node("a"));
        await WaitUntilAsync(_useCase, "a");
        await StopAsync();

        await SendAsync(_useCase, Node("b"));
        await StartAsync();

        await WaitUntilAsync(_useCase, "a", "b");
        Assert.Equal([("a", true), ("b", true)], Log.UpsertedNodes);
        Assert.DoesNotContain(Logs.Messages, m => m.Contains(AnewMessage, StringComparison.Ordinal) && !m.Contains("no position is stored", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Handlers_AreToldWhenTheReaderReachesTheEnd()
    {
        containers.SkipWithoutDocker();
        await CreateTopicAsync(_useCase);
        await StartAsync();
        await WaitUntilAsync(_useCase);

        Assert.Contains(_useCase, Log.CaughtUp);
    }

    [Fact]
    public async Task CaughtUp_OnlyAtTheSavedEnd_AndFalseWhileABatchIsSaved()
    {
        containers.SkipWithoutDocker();
        await CreateTopicAsync(_useCase);
        await StartAsync();
        await WaitUntilAsync(_useCase);
        Assert.Equal(0, TopicProgress.Position);
        var caughtUpInHooks = new ConcurrentQueue<bool>();
        Log.OnCall = (_, _) =>
        {
            caughtUpInHooks.Enqueue(Progress.CaughtUp);
            return Task.CompletedTask;
        };

        // Each transaction ends with a commit marker: the end lies behind it.
        await SendAsync(_useCase, Node("a"), Node("b"));
        await WaitUntilAsync(_useCase, "a", "b");
        Assert.Equal((3L, 3L), ((await CheckpointAsync(_useCase)).NextOffset, TopicProgress.Position));

        await SendAsync(_useCase, Node("c"));
        await WaitUntilAsync(_useCase, "a", "b", "c");
        Assert.Equal((5L, 5L), ((await CheckpointAsync(_useCase)).NextOffset, TopicProgress.Position));

        // The handlers run inside the batch's transaction.
        Assert.NotEmpty(caughtUpInHooks);
        Assert.DoesNotContain(true, caughtUpInHooks);
    }

    [Fact]
    public async Task Position_IsLoadedFromTheCheckpoint_WhenTheTopicIsAssigned()
    {
        containers.SkipWithoutDocker();
        await CreateTopicAsync(_useCase);
        await StartAsync();
        await SendAsync(_useCase, Node("a"));
        await WaitUntilAsync(_useCase, "a");
        await StopAsync();
        var stored = (await CheckpointAsync(_useCase)).NextOffset;
        Assert.NotEqual(0, stored);
        await SendAsync(_useCase, Node("b"));

        // Blocks the first batch after the restart, before it is saved.
        var blocked = new TaskCompletionSource();
        var release = new TaskCompletionSource();
        Log.OnCall = async (_, _) =>
        {
            blocked.TrySetResult();
            await release.Task;
        };
        try
        {
            await StartAsync();
            await blocked.Task.WaitAsync(Timeout, Ct);

            Assert.Equal(new GraphTopicProgress { Pending = 4 - stored, Position = stored }, TopicProgress);
        }
        finally
        {
            release.TrySetResult();
        }
        await WaitUntilAsync(() => TopicProgress.Position == 4, "the position is 4");
    }

    [Fact]
    public async Task ConsumerGroup_GetsTheReadPosition_ForMonitoring()
    {
        containers.SkipWithoutDocker();
        await CreateTopicAsync(_useCase);
        await StartAsync();
        await SendAsync(_useCase, Node("a"), Node("b"));
        await WaitUntilAsync(_useCase, "a", "b");

        // The end of the topic, past the commit marker at 2.
        using var admin = Admin();
        var partition = new ConsumerGroupTopicPartitions(_group, [new TopicPartition(Topic(_useCase), 0)]);
        await WaitUntilAsync(async () => (await admin.ListConsumerGroupOffsetsAsync([partition])).Single().Partitions.Single().Offset.Value == 3,
            "the consumer group is at 3");
        Assert.Equal((await CheckpointAsync(_useCase)).NextOffset, TopicProgress.Position);
    }

    [Fact]
    public async Task Pending_ComesFromTheHighWatermark()
    {
        containers.SkipWithoutDocker();
        await CreateTopicAsync(_useCase);
        await StartAsync();
        await SendAsync(_useCase, Node("a"));
        await WaitUntilAsync(_useCase, "a");

        // Blocks the second batch, after the first was saved.
        var blocked = new TaskCompletionSource();
        var release = new TaskCompletionSource();
        var calls = 0;
        Log.OnCall = async (_, _) =>
        {
            if (Interlocked.Increment(ref calls) == 2)
            {
                blocked.TrySetResult();
                await release.Task;
            }
        };
        // Outside a transaction, so that the high watermark has no commit marker.
        using (var producer = new ProducerBuilder<string, byte[]>(new ProducerConfig { BootstrapServers = BootstrapServers }).Build())
        {
            foreach (var id in Ids(3000))
            {
                producer.Produce(Topic(_useCase), new Message<string, byte[]>
                {
                    Key = GraphKeys.Node(id),
                    Value = GraphJson.SerializeToUtf8Bytes(Node(id)),
                    Headers = new Headers { { GraphHeaders.Type, Encoding.UTF8.GetBytes(GraphEventTypes.NodeUpserted) } },
                });
            }
            producer.Flush(Ct);
        }
        try
        {
            await blocked.Task.WaitAsync(Timeout, Ct);

            var applied = (await CheckpointAsync(_useCase)).NextOffset;
            Assert.InRange(applied, 3, 2 + GraphProjectionConsumer<SampleDbContext>.MaxBatchSize);
            Assert.Equal(new GraphTopicProgress { Pending = 3002 - applied, Position = applied }, TopicProgress);
            Assert.Equal(3002 - applied, Progress.Pending);
        }
        finally
        {
            release.TrySetResult();
        }

        await WaitUntilAsync(() => Progress.CaughtUp && TopicProgress.Position == 3002, "caught up at 3002");
        Assert.Equal(0, Progress.Pending);
    }

    [Fact]
    public async Task PositionOutsideThePartition_IsReadAnew()
    {
        containers.SkipWithoutDocker();
        // DeleteRecords needs the delete policy.
        await CreateTopicAsync(_useCase, compacted: false);
        await SendAsync(_useCase, Node("a"), Node("b"), Node("c"));
        await StartAsync();
        await WaitUntilAsync(_useCase, "a", "b", "c");
        await StopAsync();

        await SendAsync(_useCase, Node("d"));
        var e = await SendAsync(_useCase, Node("e"));
        using (var admin = Admin())
            await admin.DeleteRecordsAsync([new TopicPartitionOffset(Topic(_useCase), 0, e[0])]);
        Log.Clear();

        await StartAsync();

        await WaitUntilAsync(_useCase, "e");
        Assert.Equal(["a", "b", "c"], Log.DeletedNodes);
        Assert.Contains(Logs.Messages, m => m.Contains("outside the partition", StringComparison.Ordinal));
    }

    [Fact]
    public async Task TwoUseCases_AreReadSideBySide_ReadingOneAnewLeavesTheOther()
    {
        containers.SkipWithoutDocker();
        var second = Guid.NewGuid();
        await CreateTopicAsync(_useCase);
        await CreateTopicAsync(second);
        await SendAsync(_useCase, Node("n", classification: "Room"), Node("only-first"));
        await SendAsync(second, Node("n", classification: "Storey"));

        await StartAsync();
        await WaitUntilAsync(_useCase, "n", "only-first");
        await WaitUntilAsync(second, "n");
        Assert.Equal(2, Progress.Topics.Count);
        Assert.Equal("Storey", Assert.Single(await NodesAsync(second)).Classification);

        await SendAsync(_useCase, DeleteNode("n"));
        await WaitUntilAsync(_useCase, "only-first");
        Assert.Equal(["n"], await NodeIdsAsync(second));

        await StopAsync();
        await DeleteTopicAsync(_useCase);
        await CreateTopicAsync(_useCase);
        await SendAsync(_useCase, Node("new"));
        await StartAsync();
        await WaitUntilAsync(_useCase, "new");
        Assert.Equal(["n"], await NodeIdsAsync(second));
    }

    [Fact]
    public async Task RelationBeforeItsEnds_IsKeptAndVisibleOnceBothEndsAreActive()
    {
        containers.SkipWithoutDocker();
        await CreateTopicAsync(_useCase);
        await StartAsync();

        await SendAsync(_useCase, Relation("a", "b"));
        await WaitUntilAsync(async () => (await RelationsAsync(_useCase)).Count == 1, "the relation is stored");
        Assert.Empty(await RelationsAsync(_useCase, visibleOnly: true));

        await SendAsync(_useCase, Node("a"), Node("b"));
        await WaitUntilAsync(async () => (await RelationsAsync(_useCase, visibleOnly: true)).Count == 1, "the relation is visible");

        await SendAsync(_useCase, Node("b", status: NodeStatus.Archived, version: 2));
        await WaitUntilAsync(async () => (await RelationsAsync(_useCase, visibleOnly: true)).Count == 0, "the relation is hidden");
        Assert.Single(await RelationsAsync(_useCase));
    }

    private string BootstrapServers => containers.Kafka!.GetBootstrapAddress();

    private static string Topic(Guid useCase) => GraphTopics.Current(useCase);

    /// <summary>The reader sees a topic created or deleted within a second.</summary>
    private static void QuickRefresh(GraphProjectionOptions options) =>
        options.ConfigureKafka = c => c.TopicMetadataRefreshIntervalMs = 1000;

    private GraphTopicProgress ProgressOf(Guid useCase) => Progress.Topics.GetValueOrDefault(Topic(useCase)) ?? new GraphTopicProgress();

    private SampleDbContext NewDb() => new(new DbContextOptionsBuilder<SampleDbContext>().UseNpgsql(_connectionString).Options);

    private IAdminClient Admin() => new AdminClientBuilder(new AdminClientConfig { BootstrapServers = BootstrapServers }).Build();

    private async Task StartAsync(Action<GraphProjectionOptions>? configure = null) => _host = await StartHostAsync(configure);

    private async Task<IHost> StartHostAsync(Action<GraphProjectionOptions>? configure = null)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.AddProvider(Logs);
        builder.Services.AddSingleton(Log);
        builder.Services.AddDbContext<SampleDbContext>(o => o.UseNpgsql(_connectionString));
        builder.Services.AddGraphProjection<SampleDbContext>(o =>
        {
            o.ConsumerGroup = _group;
            o.BootstrapServers = BootstrapServers;
            configure?.Invoke(o);
        });
        builder.Services.AddGraphProjectionHandler<RecordingHandler>();
        // Needed by the use case cleanup; the tests call the graph projection's part of it themselves.
        builder.Services.AddUseCaseProjection<SampleDbContext>(o => (o.ConsumerGroup, o.BootstrapServers) = (_group + ".usecase", BootstrapServers));
        var host = builder.Build();
        _hosts.Add(host);
        await host.StartAsync(Ct);
        return host;
    }

    private async Task StopAsync()
    {
        await _host!.StopAsync(Ct);
        _hosts.Remove(_host);
        _host.Dispose();
        _host = null;
    }

    private async Task ExecuteAsync(string sql)
    {
        await using var db = NewDb();
        await db.Database.ExecuteSqlRawAsync(sql, Ct);
    }

    private Task WaitForLogAsync(string text) =>
        WaitUntilAsync(() => Logs.Messages.Any(m => m.Contains(text, StringComparison.Ordinal)), $"a log message contains \"{text}\"");

    private async Task<List<ProjectedNode>> NodesAsync(Guid useCase)
    {
        await using var db = NewDb();
        return await db.Set<ProjectedNode>().AsNoTracking().Where(n => n.UseCaseId == useCase).OrderBy(n => n.NodeId).ToListAsync(Ct);
    }

    private async Task<List<string>> NodeIdsAsync(Guid useCase) => (await NodesAsync(useCase)).Select(n => n.NodeId).ToList();

    private async Task<List<ProjectedRelation>> RelationsAsync(Guid useCase, bool visibleOnly = false)
    {
        await using var db = NewDb();
        var queries = new GraphQueries<SampleDbContext>(db);
        return await (visibleOnly ? queries.VisibleRelations : queries.Relations).Where(r => r.UseCaseId == useCase).ToListAsync(Ct);
    }

    private async Task<List<HandledEvent>> HandledAsync()
    {
        await using var db = NewDb();
        return await db.HandledEvents.AsNoTracking().ToListAsync(Ct);
    }

    private Task<GraphCheckpoint> CheckpointAsync(Guid useCase) => CheckpointAsync(Topic(useCase));

    private async Task<GraphCheckpoint> CheckpointAsync(string topic)
    {
        await using var db = NewDb();
        return await db.Set<GraphCheckpoint>().AsNoTracking().SingleAsync(c => c.Topic == topic, Ct);
    }

    private async Task<List<string>> CheckpointTopicsAsync()
    {
        await using var db = NewDb();
        return await db.Set<GraphCheckpoint>().Select(c => c.Topic).ToListAsync(Ct);
    }

    /// <summary>Waits until the reader is caught up and the use case holds exactly the nodes <paramref name="expected"/>, in key order.</summary>
    private async Task WaitUntilAsync(Guid useCase, params string[] expected)
    {
        var deadline = DateTime.UtcNow + Timeout;
        while (true)
        {
            var nodes = await NodeIdsAsync(useCase);
            if (_host is not null && Progress.CaughtUp && nodes.SequenceEqual(expected))
                return;
            if (DateTime.UtcNow > deadline)
                Assert.Fail($"The use case holds [{string.Join(", ", nodes.Take(5))}{(nodes.Count > 5 ? ", ..." : "")}] ({ProgressOf(useCase)}), expected [{string.Join(", ", expected.Take(5))}].");
            await Task.Delay(200, Ct);
        }
    }

    private Task WaitUntilAsync(Func<bool> condition, string what) => WaitUntilAsync(() => Task.FromResult(condition()), what);

    private static async Task WaitUntilAsync(Func<Task<bool>> condition, string what)
    {
        var deadline = DateTime.UtcNow + Timeout;
        while (!await condition())
        {
            if (DateTime.UtcNow > deadline)
                Assert.Fail($"Timed out waiting until {what}.");
            await Task.Delay(200, Ct);
        }
    }

    private Task<long[]> SendAsync(Guid useCase, params StateEvent[] events) => SendAsync(useCase, abort: false, events);

    /// <summary>
    /// Sends the messages with the timestamp <paramref name="at"/>, without a transaction: a commit marker
    /// would carry the time it is written.
    /// </summary>
    private Task<long[]> SendAsync(Guid useCase, DateTimeOffset at, params StateEvent[] events) => SendAsync(useCase, abort: false, events, at);

    /// <summary>Sends the messages in one transaction, as the router does; aborts it if asked. Returns their offsets.</summary>
    private Task<long[]> SendAsync(Guid useCase, bool abort, params StateEvent[] events) => SendAsync(useCase, abort, events, at: null);

    private Task<long[]> SendAsync(Guid useCase, bool abort, StateEvent[] events, DateTimeOffset? at)
    {
        using var plain = at is null ? null : new ProducerBuilder<string?, byte[]?>(new ProducerConfig { BootstrapServers = BootstrapServers }).Build();
        var producer = plain ?? (_producer ??= CreateProducer());
        if (plain is null)
            producer.BeginTransaction();
        var offsets = new long[events.Length];
        string? error = null;
        for (var i = 0; i < events.Length; i++)
        {
            var stateEvent = events[i];
            var index = i;
            var tombstone = stateEvent is NodeStateDeleted or RelationStateDeleted or BatchAppliedDeleted;
            var headers = new Headers();
            foreach (var (name, value) in GraphHeaders.Create(GraphEventTypes.Of(stateEvent), "core-event-router", tombstone: tombstone))
                headers.Add(name, Encoding.UTF8.GetBytes(value));
            producer.Produce(Topic(useCase), new Message<string?, byte[]?>
            {
                Key = GraphKeys.ForState(stateEvent),
                Value = tombstone ? null : GraphJson.SerializeToUtf8Bytes(stateEvent),
                Headers = headers,
                Timestamp = at is { } time ? new Timestamp(time) : Timestamp.Default,
            }, report =>
            {
                offsets[index] = report.Offset.Value;
                if (report.Error.IsError)
                    error = report.Error.Reason;
            });
        }
        producer.Flush(TimeSpan.FromSeconds(30));
        Assert.Null(error);
        if (plain is not null)
            return Task.FromResult(offsets);
        if (abort)
            producer.AbortTransaction();
        else
            producer.CommitTransaction();
        return Task.FromResult(offsets);
    }

    private IProducer<string?, byte[]?> CreateProducer()
    {
        var producer = new ProducerBuilder<string?, byte[]?>(new ProducerConfig
        {
            BootstrapServers = BootstrapServers,
            TransactionalId = $"core-event-router.test-{Guid.NewGuid():N}",
        }).Build();
        producer.InitTransactions(TimeSpan.FromSeconds(30));
        return producer;
    }

    /// <summary>
    /// Sends one message as it is; without a <c>ce_type</c> header for a null <paramref name="eventType"/>,
    /// a tombstone for a null <paramref name="body"/>.
    /// </summary>
    private async Task SendRawAsync(Guid useCase, string key, string? eventType, string? body)
    {
        using var producer = new ProducerBuilder<string, string?>(new ProducerConfig { BootstrapServers = BootstrapServers }).Build();
        var headers = new Headers();
        if (eventType is not null)
            headers.Add(GraphHeaders.Type, Encoding.UTF8.GetBytes(eventType));
        await producer.ProduceAsync(Topic(useCase), new Message<string, string?> { Key = key, Value = body, Headers = headers }, Ct);
    }

    private Task CreateTopicAsync(Guid useCase, bool compacted = true, Dictionary<string, string>? configs = null) =>
        CreateTopicAsync(Topic(useCase), configs ?? (compacted ? GraphTopics.StateConfigs.ToDictionary() : new Dictionary<string, string> { ["cleanup.policy"] = "delete" }));

    /// <summary>The use cases the graph projection hands to the use case cleanup.</summary>
    private async Task<IReadOnlyCollection<Guid>> HeldAsync()
    {
        await using var scope = _host!.Services.CreateAsyncScope();
        return await Owner(scope).HeldUseCasesAsync(Ct);
    }

    /// <summary>What the use case cleanup does once the use case no longer exists.</summary>
    private async Task ForgetAsync(Guid useCase)
    {
        await using var scope = _host!.Services.CreateAsyncScope();
        await Owner(scope).ForgetAsync(useCase, Ct);
    }

    private static IUseCaseDataOwner Owner(AsyncServiceScope scope) =>
        scope.ServiceProvider.GetServices<IUseCaseDataOwner>().OfType<HiddenGraphUseCases<SampleDbContext>>().Single();

    private async Task CreateTopicAsync(string topic, Dictionary<string, string> configs)
    {
        using var admin = Admin();
        _topics[topic] = true;
        await WaitUntilAsync(async () =>
        {
            try
            {
                await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = 1, ReplicationFactor = 1, Configs = configs }]);
                return true;
            }
            catch (CreateTopicsException ex) when (ex.Results.All(r => r.Error.Code == ErrorCode.TopicAlreadyExists))
            {
                // Still being deleted.
                return false;
            }
        }, $"{topic} is created");
        // A new topic takes a moment to show up in the metadata.
        await WaitUntilAsync(() =>
        {
            var metadata = admin.GetMetadata(topic, TimeSpan.FromSeconds(5)).Topics.Single();
            return metadata.Error.Code == ErrorCode.NoError && metadata.Partitions.Count == 1;
        }, $"{topic} is in the metadata");
    }

    private async Task DeleteTopicAsync(Guid useCase)
    {
        using var admin = Admin();
        var topic = Topic(useCase);
        await admin.DeleteTopicsAsync([topic]);
        await WaitUntilAsync(() => admin.GetMetadata(TimeSpan.FromSeconds(5)).Topics.All(t => t.Topic != topic), $"{topic} is deleted");
    }
}
