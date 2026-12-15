// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Gaeco.EventRouter.Api.Data;
using Gaeco.EventRouter.Api.Graph;
using Gaeco.EventRouter.Api.Routing;
using Gaeco.EventRouter.Api.Batches;
using Gaeco.Graph.Contracts;
using Gaeco.UseCase.Contracts;
using Gaeco.UseCase.Projection;
using Gaeco.UseCase.Projection.Testing;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Gaeco.EventRouter.Api.Tests;

using static Gaeco.EventRouter.Api.Tests.TestGraph;

/// <summary>
/// A use case the UseCase projection deletes: every source that delivered through it is withdrawn
/// there, nodes no other source knows are deleted for good, what others assert and what departments
/// changed stays, its staging runs are rejected and its state topic gets a tombstone for every key it
/// may hold. Each step is recorded and survives a crash.
/// </summary>
public sealed class UseCaseDeletionTests : PostgresTest
{
    private static readonly Guid A = UseCase;
    private static readonly Guid B = OtherUseCase;
    private readonly GraphStore _graph = new();

    /// <summary>
    /// A and B may read and write buildings, only A storeys. Through A: run r1 of Excel (b1 with Name,
    /// s1, b1→s1), s2 with a withdrawn relation b1→s2, Baujahr of b1 set by a department, an open
    /// conflict of A's department on Hoehe, the staging run r2. Through B: run r9 of ExcelB (o2, and
    /// b1 with Hoehe), and o1 of Excel.
    /// </summary>
    private async Task SeedAsync(RouterProcessor processor)
    {
        await ProjectAsync(Created(A), Created(B));
        Rules.Released.Add((B, Building));
        await processor.ProcessMessagesAsync(
        [
            Message(Upsert("b1", values: Values((Name, "A"))), batchId: "r1"),
            Message(Upsert("s1", Storey), batchId: "r1"),
            Message(Relation("b1", "s1"), batchId: "r1"),
            Message(Completed("r1")),
            Message(Upsert("o2"), ExcelB, batchId: "r9", useCase: B),
            Message(Upsert("b1", values: Values((Hoehe, "7"))), ExcelB, batchId: "r9", useCase: B),
            Message(Completed("r9"), ExcelB, useCase: B),
        ], CancellationToken.None);
        await processor.ProcessReadyBatchesAsync(CancellationToken.None);
        await processor.ProcessMessagesAsync(
        [
            Message(Upsert("s2", Storey)),
            Message(Relation("b1", "s2")),
            Message(Unrelation("b1", "s2")),
            Message(Upsert("b1", values: Values((Baujahr, "1999"))), Instance, basedOn: 5),
            Message(Upsert("b1", values: Values((Hoehe, "D"))), Instance, basedOn: 1),
            Message(Upsert("b9"), batchId: "r2"),
            Message(Upsert("o1", values: Values((Name, "other"))), useCase: B),
        ], CancellationToken.None);
        Assert.Equal(1, (await SavedAsync()).OpenConflictCount);
        await PublishedAsync(Building, Storey);
        Sender.Sent.Clear();
    }

    /// <summary>The projection deletes the use case and the rules no longer know it.</summary>
    private async Task DeleteAsync(Guid useCase)
    {
        await ProjectAsync(Deleted(useCase));
        Rules.UseCases.Remove(useCase);
    }

    private static UseCaseUpserted Created(Guid id) => new() { UseCaseId = id, Name = $"Use case {id.ToString()[..4]}" };

    private static UseCaseDeleted Deleted(Guid id) => new() { UseCaseId = id };

    /// <summary>Applies use case events through the projection and its handlers, as the consumer does.</summary>
    private async Task ProjectAsync(params UseCaseEvent[] events)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(TimeProvider.System);
        services.AddSingleton(Due);
        services.AddDbContext<RouterDbContext>(o => o.UseNpgsql(ConnectionString));
        services.AddUseCaseProjection<RouterDbContext>(o =>
        {
            o.ConsumerGroup = "core-event-router.usecase";
            o.BootstrapServers = "localhost:1";
        });
        services.AddUseCaseProjectionHandler<UseCaseDeletionHandler>();
        services.AddUseCaseProjector<RouterDbContext>();
        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();
        var projector = scope.ServiceProvider.GetRequiredService<IUseCaseProjector>();
        foreach (var useCaseEvent in events)
            await projector.ApplyAsync(useCaseEvent, CancellationToken.None);
    }

    private async Task<(string Status, int Nodes, int Relations, int Conflicts, int RejectedBatches, int Tombstones, bool TopicDeleted)> Deletion(long id)
    {
        await using var command = Database.CreateCommand(
            $"SELECT status, nodes, relations, conflicts, rejected_batches, tombstones, topic_deleted FROM use_case_deletion WHERE id = {id}");
        await using var reader = await command.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync(), $"No deletion {id}.");
        return (reader.GetString(0), reader.GetInt32(1), reader.GetInt32(2), reader.GetInt32(3), reader.GetInt32(4), reader.GetInt32(5), reader.GetBoolean(6));
    }

    /// <summary>
    /// Every key the state topic of A may hold after <see cref="SeedAsync"/>; b1→s2 was withdrawn
    /// before, so its tombstone is there already.
    /// </summary>
    private static readonly (string, string)[] TopicOfA =
    [
        (GraphKeys.Node("b1"), GraphEventTypes.NodeDeleted),
        (GraphKeys.Node("o1"), GraphEventTypes.NodeDeleted),
        (GraphKeys.Node("o2"), GraphEventTypes.NodeDeleted),
        (GraphKeys.Node("s1"), GraphEventTypes.NodeDeleted),
        (GraphKeys.Node("s2"), GraphEventTypes.NodeDeleted),
        (GraphKeys.Relation("b1", HasStorey, "s1"), GraphEventTypes.RelationDeleted),
        (GraphKeys.Batch("r1"), GraphEventTypes.BatchDeleted),
        (GraphKeys.Batch("r9"), GraphEventTypes.BatchDeleted),
    ];

    /// <param name="page">The page size of the withdrawal; 0 keeps the default, 1 puts b1, s1 and s2 on pages of their own.</param>
    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public async Task ADeletedUseCase_WithdrawsItsSources_DeletesWhatOnlyItKnew_KeepsWhatOthersAssert_AndClearsItsTopic(int page)
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await SeedAsync(processor);
        if (page > 0)
            processor.FanoutPage = page;

        await DeleteAsync(A);
        await processor.ProcessUseCaseDeletionsAsync(CancellationToken.None);

        var saved = await SavedAsync();
        // ExcelB still asserts b1: it stays, without Excel's Name, with the department's Baujahr.
        var b1 = saved.Node("b1")!;
        Assert.Equal((NodeStatus.Active, ExcelB), (b1.Status, Assert.Single(b1.Existence.Keys)));
        Assert.False(b1.Properties[Name].HasValue);
        Assert.Equal(("7", "1999"), (b1.Properties[Hoehe].Value, b1.Properties[Baujahr].Value));
        // Only Excel asserted the storeys through A: deleted for good, with the relations at them. o1 came through B.
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM node WHERE id IN ('s1', 's2')"));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM relation"));
        Assert.Equal(NodeStatus.Active, saved.Node("o1")!.Status);
        Assert.Equal(NodeStatus.Active, saved.Node("o2")!.Status);
        Assert.Empty(saved.Conflicts);
        Assert.Equal(1L, await Scalar<long>($"SELECT count(*) FROM conflict WHERE status = '{ConflictStatus.Superseded}' AND use_case_id = '{A}'"));
        Assert.Equal(0, _graph.NodeCount);

        // B, which may read buildings, gets b1's new states; A's topic only tombstones.
        Assert.All(SentTo(B), m => Assert.Equal("node/b1", m.Key));
        Assert.Equal(b1.Version, GraphJson.Deserialize<NodeState>(SentTo(B)[^1].Value!)!.Version);
        Assert.Equal(TopicOfA.Order(), SentTo(A).Select(m => (m.Key, m.EventType)).Order());
        Assert.All(SentTo(A), m => Assert.Null(m.Value));
        Assert.Equal(SentTo(A).Count + SentTo(B).Count, Sender.Sent.Count);

        Assert.Equal((UseCaseDeletionStatus.Done, 3, 1, 1, 1, TopicOfA.Length, false), await Deletion(1));
        Assert.Equal(0L, await Scalar<long>($"SELECT count(*) FROM published_right WHERE use_case_id = '{A}'"));
        Assert.Equal(0L, await Scalar<long>($"SELECT count(*) FROM source_use_case WHERE use_case_id = '{A}'"));
        Assert.Empty(Sender.DeletedTopics);
        var decision = Assert.Single(Activity.Recent(UseCaseDeletions.Module, null, null, 10));
        Assert.Equal($"Use case {A} deleted: 3 nodes, 1 relations withdrawn, {TopicOfA.Length} tombstones.", decision.Reason);
    }

    [Fact]
    public async Task AStagingRun_IsRejected_AndItsLaterEventsAreIgnored()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await SeedAsync(processor);

        await DeleteAsync(A);
        await processor.ProcessUseCaseDeletionsAsync(CancellationToken.None);

        Assert.Equal(BatchStatus.Rejected, await Scalar<string>("SELECT status FROM batch WHERE batch_id = 'r2'"));
        Assert.Equal($"[\"{UseCaseDeletions.Reason}\"]", await Scalar<string>("SELECT reasons FROM batch WHERE batch_id = 'r2'"));
        var rejected = Assert.Single(Activity.Recent(ExcelModule, DecisionOutcome.Rejected, null, 10));
        Assert.Equal(("r2", UseCaseDeletions.Reason), (rejected.Key, rejected.Reason));

        await processor.ProcessMessagesAsync([Message(Upsert("b10"), batchId: "r2"), Message(Completed("r2"))], CancellationToken.None);
        Assert.Empty(await processor.ProcessReadyBatchesAsync(CancellationToken.None));
        Assert.Equal(BatchStatus.Rejected, await Scalar<string>("SELECT status FROM batch WHERE batch_id = 'r2'"));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM batch_event"));
        // Changes for the deleted use case are rejected as for any unknown one.
        var refused = await processor.ProcessMessagesAsync([Message(Upsert("b1"), eventId: "e-late")], CancellationToken.None);
        Assert.Equal(DecisionOutcome.Rejected, refused.Results["e-late"].Outcome);
    }

    [Fact]
    public async Task TheDeletion_IsIdempotent_AlsoWhenTheUseCaseTopicIsReadAgain()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await SeedAsync(processor);

        // Deleted twice before the loop gets to it: one request.
        await DeleteAsync(A);
        await ProjectAsync(Created(A), Deleted(A));
        Assert.Equal(1L, await Scalar<long>("SELECT count(*) FROM use_case_deletion"));
        await processor.ProcessUseCaseDeletionsAsync(CancellationToken.None);
        var sent = Sender.Sent.Count;
        var versions = (await SavedAsync()).Nodes.ToDictionary(n => n.Id, n => n.Version);

        // Nothing open: nothing happens.
        await processor.ProcessUseCaseDeletionsAsync(CancellationToken.None);
        Assert.Equal(sent, Sender.Sent.Count);

        // The UseCase topic read again from the start deletes it once more: nothing left to withdraw or clear.
        await ProjectAsync(Created(A), Deleted(A));
        await processor.ProcessUseCaseDeletionsAsync(CancellationToken.None);
        Assert.Equal((UseCaseDeletionStatus.Done, 0, 0, 0, 0, 0, false), await Deletion(2));
        Assert.Equal(sent, Sender.Sent.Count);
        Assert.Equal(versions, (await SavedAsync()).Nodes.ToDictionary(n => n.Id, n => n.Version));
    }

    [Fact]
    public async Task ABatchStillSending_IsSavedBeforeTheDeletion_AndItsKeysGetTombstones()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await ProjectAsync(Created(A));
        await PublishedAsync(Building);
        await processor.ProcessMessagesAsync(
            [Message(Upsert("b1"), batchId: "r1"), Message(Upsert("b2"), batchId: "r1"), Message(Completed("r1"))], CancellationToken.None);
        Sender.FailAfter = 1;
        await Assert.ThrowsAsync<InvalidOperationException>(() => processor.ProcessReadyBatchesAsync(CancellationToken.None));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM node"));

        await DeleteAsync(A);
        Sender.Sent.Clear();
        var restarted = Processor(new GraphStore());
        await restarted.ResetGraphAsync(CancellationToken.None);
        await restarted.ProcessUseCaseDeletionsAsync(CancellationToken.None);

        // The batch goes out again as far as anyone may still read it (its BatchApplied), is saved and
        // withdrawn, which deletes its nodes, then each of its keys gets a tombstone.
        Assert.Equal(BatchStatus.Applied, await Scalar<string>("SELECT status FROM batch WHERE batch_id = 'r1'"));
        Assert.Equal(
            [GraphEventTypes.BatchApplied, GraphEventTypes.NodeDeleted, GraphEventTypes.NodeDeleted, GraphEventTypes.BatchDeleted],
            Sender.Sent.Select(m => m.EventType));
        Assert.Equal(["batch/r1", "node/b1", "node/b2"], Sender.Sent.Skip(1).Select(m => m.Key).Order());
        Assert.All(Sender.Sent.Skip(1), m => Assert.Null(m.Value));
        Assert.Empty((await SavedAsync()).Nodes);
    }

    [Fact]
    public async Task ACrashWhileWithdrawing_RollsThePageBack_AndAppliesItAgain_AtTheSameTime()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        Rules.Released.Add((B, Building));
        var processor = Processor(_graph);
        await ProjectAsync(Created(A), Created(B));
        // b1 to b4 through A; ExcelB knows b4 through B too.
        await processor.ProcessMessagesAsync(
            [.. Enumerable.Range(1, 4).Select(i => Message(Upsert($"b{i}", values: Values((Name, $"N{i}"))), batchId: "r1")), Message(Completed("r1"))],
            CancellationToken.None);
        await processor.ProcessReadyBatchesAsync(CancellationToken.None);
        await processor.ProcessMessagesAsync([Message(Upsert("b4", values: Values((Hoehe, "7"))), ExcelB, useCase: B)], CancellationToken.None);
        await PublishedAsync(Building);
        Sender.Sent.Clear();

        await DeleteAsync(A);
        processor.FanoutPage = 2;
        // The second page of the withdrawal (b3 deleted, b4 kept) dies after b3's tombstone and b4's state went out.
        var sends = 0;
        Sender.OnSend = () =>
        {
            if (++sends == 2)
                Sender.FailAfter = 2;
        };
        await Assert.ThrowsAsync<InvalidOperationException>(() => processor.ProcessUseCaseDeletionsAsync(CancellationToken.None));
        Assert.Equal(UseCaseDeletionStatus.Withdrawing, (await Deletion(1)).Status);
        // The first page is committed; the second one's transaction was aborted and its delete rolled back.
        Assert.Equal(["node/b1", "node/b2"], SentTo(B).Select(m => m.Key));
        Assert.All(SentTo(B), m => Assert.Null(m.Value));
        Assert.Equal(["node/b3", "node/b4"], Sender.Uncommitted.Select(m => m.Key));
        var lost = Sender.Uncommitted[1];
        var crashed = await SavedAsync();
        Assert.Equal(["b3", "b4"], crashed.Nodes.Select(n => n.Id).Order());
        Assert.Equal(Excel, Assert.Single(crashed.Node("b3")!.Existence.Keys));
        Assert.Equal("N4", crashed.Node("b4")!.Properties[Name].Value);

        Sender.OnSend = null;
        var restarted = Processor(new GraphStore());
        restarted.FanoutPage = 2;
        await restarted.ResetGraphAsync(CancellationToken.None);
        await restarted.ProcessUseCaseDeletionsAsync(CancellationToken.None);

        // b3 is deleted now; b4 keeps ExcelB's Hoehe, in the same state as before the crash: same version, same time.
        var saved = await SavedAsync();
        var b4 = Assert.Single(saved.Nodes);
        Assert.Equal(("b4", ExcelB, "7"), (b4.Id, Assert.Single(b4.Existence.Keys), b4.Properties[Hoehe].Value));
        Assert.False(b4.Properties[Name].HasValue);
        Assert.Null(SentTo(B).Skip(2).Single(m => m.Key == "node/b3").Value);
        var again = SentTo(B).Skip(2).Single(m => m.Key == "node/b4");
        Assert.Equal(lost.Value, again.Value);
        Assert.Equal(b4.Version, GraphJson.Deserialize<NodeState>(again.Value!)!.Version);
        // A's topic: the deleted nodes from the withdrawal, b4 and the run from clearing it.
        Assert.Equal(["node/b1", "node/b2", "node/b3", "node/b4", "batch/r1"], SentTo(A).Select(m => m.Key));
        Assert.Equal((UseCaseDeletionStatus.Done, 4, 0), ((await Deletion(1)).Status, (await Deletion(1)).Nodes, (await Deletion(1)).Relations));
    }

    [Fact]
    public async Task ANodeAnotherSourceKnows_KeepsOnlyThatContribution_AndANodeOnlyTheUseCaseKnew_IsDeleted()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        Rules.Released.Add((B, Building));
        var processor = Processor(_graph);
        await ProjectAsync(Created(A), Created(B));
        // b1 through A with Name and b1→s1; through B ExcelB knows b1 with Hoehe. b2 only through A.
        await processor.ProcessMessagesAsync(
        [
            Message(Upsert("b1", values: Values((Name, "A")))),
            Message(Upsert("b2", values: Values((Name, "only A")))),
            Message(Upsert("s1", Storey)),
            Message(Relation("b1", "s1")),
            Message(Upsert("b1", values: Values((Hoehe, "7"))), ExcelB, useCase: B),
        ], CancellationToken.None);
        await PublishedAsync(Building, Storey);
        var before = (await SavedAsync()).Node("b1")!.Version;
        Sender.Sent.Clear();

        await DeleteAsync(A);
        await processor.ProcessUseCaseDeletionsAsync(CancellationToken.None);

        // b1 stays, with ExcelB's statement and value only, at a new version; s1 and b1→s1 went with Excel.
        var saved = await SavedAsync();
        var b1 = Assert.Single(saved.Nodes);
        Assert.Equal(("b1", NodeStatus.Active, ExcelB), (b1.Id, b1.Status, Assert.Single(b1.Existence.Keys)));
        Assert.Equal(ExcelB, Assert.Single(b1.Provenance.Keys));
        Assert.False(b1.Properties[Name].HasValue);
        Assert.Equal("7", b1.Properties[Hoehe].Value);
        Assert.True(b1.Version > before);
        Assert.Empty(saved.Relations);
        // B, which may read buildings, gets b1's new state and b2's tombstone; storeys it may not read.
        Assert.Equal([("node/b1", true), ("node/b2", false)], SentTo(B).Select(m => (m.Key, m.Value is not null)).Order());
        Assert.Equal(b1.Version, GraphJson.Deserialize<NodeState>(SentTo(B).Single(m => m.Key == "node/b1").Value!)!.Version);
        Assert.Equal(
            new[] { "node/b1", "node/b2", "node/s1", GraphKeys.Relation("b1", HasStorey, "s1") }.Order(StringComparer.Ordinal),
            SentTo(A).Select(m => m.Key).Order(StringComparer.Ordinal));
        Assert.All(SentTo(A), m => Assert.Null(m.Value));
        Assert.Equal((UseCaseDeletionStatus.Done, 3, 1), ((await Deletion(1)).Status, (await Deletion(1)).Nodes, (await Deletion(1)).Relations));
    }

    /// <summary>ExcelB asserts b1 to b<paramref name="count"/> through B as well, without values.</summary>
    private async Task KnownThroughBAsync(RouterProcessor processor, int count)
    {
        Rules.Released.Add((B, Building));
        await processor.ProcessMessagesAsync(
            [.. Enumerable.Range(1, count).Select(i => Message(Upsert($"b{i}"), ExcelB, useCase: B))], CancellationToken.None);
    }

    [Fact]
    public async Task ACrashWhileClearingTheTopic_GoesOnFromWhereItStood()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await ProjectAsync(Created(A), Created(B));
        await processor.ProcessMessagesAsync(
            [.. Enumerable.Range(1, 5).Select(i => Message(Upsert($"b{i}"), batchId: "r1")), Message(Completed("r1"))], CancellationToken.None);
        await processor.ProcessReadyBatchesAsync(CancellationToken.None);
        await KnownThroughBAsync(processor, 5);
        await PublishedAsync(Building);
        Sender.Sent.Clear();

        await DeleteAsync(A);
        processor.FanoutPage = 2;
        // Three pages of withdrawal send nothing (the nodes stay as B sees them); the second page of tombstones dies.
        var sends = 0;
        Sender.OnSend = () =>
        {
            if (++sends == 5)
                Sender.FailNext = true;
        };
        await Assert.ThrowsAsync<InvalidOperationException>(() => processor.ProcessUseCaseDeletionsAsync(CancellationToken.None));
        Assert.Equal((UseCaseDeletionStatus.Clearing, "b2"), ((await Deletion(1)).Status, await Scalar<string>("SELECT cursor FROM use_case_deletion")));

        Sender.OnSend = null;
        var restarted = Processor(new GraphStore());
        restarted.FanoutPage = 2;
        await restarted.ResetGraphAsync(CancellationToken.None);
        await restarted.ProcessUseCaseDeletionsAsync(CancellationToken.None);

        Assert.Equal(["node/b1", "node/b2", "node/b3", "node/b4", "node/b5", "batch/r1"], Sender.Sent.Select(m => m.Key));
        Assert.Equal((UseCaseDeletionStatus.Done, 6), ((await Deletion(1)).Status, (await Deletion(1)).Tombstones));
    }

    [Fact]
    public async Task WithDeleteStateTopics_TheTopicIsDeleted_OnlyAfterItsTombstonesWereSent()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        Options.DeleteStateTopics = true;
        var processor = Processor(_graph);
        await SeedAsync(processor);

        await DeleteAsync(A);
        // Fails on the batch tombstones, the last thing sent before the topic is deleted: after the page of
        // nodes (the relations through A went with s1 and s2) and the page of node tombstones.
        var sends = 0;
        Sender.OnSend = () =>
        {
            if (++sends == 3)
                Sender.FailNext = true;
        };
        await Assert.ThrowsAsync<InvalidOperationException>(() => processor.ProcessUseCaseDeletionsAsync(CancellationToken.None));
        Assert.Equal(UseCaseDeletionStatus.Clearing, (await Deletion(1)).Status);
        Assert.Empty(Sender.DeletedTopics);

        Sender.OnSend = null;
        var restarted = Processor(new GraphStore());
        await restarted.ResetGraphAsync(CancellationToken.None);
        await restarted.ProcessUseCaseDeletionsAsync(CancellationToken.None);

        var (topic, sentBefore) = Assert.Single(Sender.DeletedTopics);
        Assert.Equal((GraphTopics.Current(A), Sender.Sent.Count), (topic, sentBefore));
        Assert.Equal((UseCaseDeletionStatus.Done, true), ((await Deletion(1)).Status, (await Deletion(1)).TopicDeleted));
    }

    /// <summary>
    /// The projection deleted the use case, but the rules the router read before still know it, as when
    /// the deletion arrives between reading the rules and deciding the run.
    /// </summary>
    private async Task DeleteBehindTheRulesAsync(Guid useCase) => await ProjectAsync(Deleted(useCase));

    private async Task StageRunAsync(RouterProcessor processor, string runId, params string[] buildings)
    {
        await processor.ProcessMessagesAsync(
            [.. buildings.Select(id => Message(Upsert(id), batchId: runId)), Message(Upsert("s1", Storey), batchId: runId),
                Message(Relation(buildings[0], "s1"), batchId: runId), Message(Completed(runId))],
            CancellationToken.None);
    }

    [Fact]
    public async Task ARunCompletedAfterTheDeletion_IsRejected_EvenIfTheRulesStillKnowTheUseCase()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await ProjectAsync(Created(A));
        await DeleteBehindTheRulesAsync(A);
        await processor.ProcessUseCaseDeletionsAsync(CancellationToken.None);
        Assert.Equal(UseCaseDeletionStatus.Done, (await Deletion(1)).Status);

        await StageRunAsync(processor, "r5", "b1", "b2");
        var result = Assert.Single(await processor.ProcessReadyBatchesAsync(CancellationToken.None));

        Assert.Equal((BatchStatus.Rejected, UseCaseDeletions.Reason), (result.BatchStatus, Assert.Single(result.Reasons)));
        Assert.Equal(BatchStatus.Rejected, await Scalar<string>("SELECT status FROM batch WHERE batch_id = 'r5'"));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM node"));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM relation"));
        Assert.Equal(0L, await Scalar<long>($"SELECT count(*) FROM source_use_case WHERE use_case_id = '{A}'"));
        Assert.Empty(Sender.Sent);
        Assert.Equal(0, _graph.NodeCount);
    }

    [Fact]
    public async Task ADeletionBetweenStagingAndDecision_RejectsTheRun_AndTheNextRunAppliesNormally()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        Rules.Released.Add((B, Building));
        var processor = Processor(_graph);
        await ProjectAsync(Created(A), Created(B));
        await StageRunAsync(processor, "r5", "b1", "b2");
        // The projection saves the deletion after the run was staged, before the loop decides it.
        await DeleteBehindTheRulesAsync(A);

        var result = Assert.Single(await processor.ProcessReadyBatchesAsync(CancellationToken.None));
        Assert.Equal((BatchStatus.Rejected, UseCaseDeletions.Reason), (result.BatchStatus, Assert.Single(result.Reasons)));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM node"));
        Assert.Empty(Sender.Sent);

        await processor.ProcessUseCaseDeletionsAsync(CancellationToken.None);
        Assert.Equal((UseCaseDeletionStatus.Done, 0, 0), ((await Deletion(1)).Status, (await Deletion(1)).Nodes, (await Deletion(1)).Relations));

        // The router forgot the rejected run in memory: a run of B applies onto the saved graph.
        await processor.ProcessMessagesAsync(
            [Message(Upsert("b1"), ExcelB, batchId: "r6", useCase: B), Message(Completed("r6"), ExcelB, useCase: B)],
            CancellationToken.None);
        Assert.Equal(BatchStatus.Applied, Assert.Single(await processor.ProcessReadyBatchesAsync(CancellationToken.None)).BatchStatus);
        var b1 = (await SavedAsync()).Node("b1")!;
        Assert.Equal((NodeStatus.Active, ExcelB), (b1.Status, Assert.Single(b1.Existence.Keys)));
    }

    /// <summary>
    /// What a run applied into the use case while it was deleted, as before the deletion was decided
    /// atomically: its deletion is done, but its nodes, relations and run key are left, and its source
    /// is not recorded.
    /// </summary>
    private async Task LeaveOrphansAsync(RouterProcessor processor)
    {
        await ProjectAsync(Created(A));
        await StageRunAsync(processor, "r5", "b1", "b2");
        await processor.ProcessReadyBatchesAsync(CancellationToken.None);
        await DeleteBehindTheRulesAsync(A);
        await using var command = Database.CreateCommand($"""
            UPDATE use_case_deletion SET status = '{UseCaseDeletionStatus.Done}', done_at = now();
            DELETE FROM source_use_case;
            """);
        await command.ExecuteNonQueryAsync();
        // The rules read the projection again: A is gone.
        Rules.UseCases.Remove(A);
        Assert.Equal(3L, await Scalar<long>($"SELECT count(*) FROM node WHERE status = '{NodeStatus.Active}'"));
        Assert.Equal(1L, await Scalar<long>("SELECT count(*) FROM relation WHERE cardinality(provenance) > 0"));
        Sender.Sent.Clear();
    }

    [Fact]
    public async Task OnStart_ADeletedUseCaseLeftInTheGraph_IsDeletedAgain_AndItsTopicGetsTombstones()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        await LeaveOrphansAsync(Processor(_graph));

        var restarted = Processor(new GraphStore());
        await restarted.ResetGraphAsync(CancellationToken.None);
        await restarted.ProcessUseCaseDeletionsAsync(CancellationToken.None);

        var saved = await SavedAsync();
        Assert.Empty(saved.Nodes);
        Assert.Empty(saved.Relations);
        // Nobody published A's classifications: the withdrawal deletes and tombstones the nodes and relations, clearing the run.
        Assert.Equal(
            new[] { GraphKeys.Node("b1"), GraphKeys.Node("b2"), GraphKeys.Node("s1"), GraphKeys.Relation("b1", HasStorey, "s1"), GraphKeys.Batch("r5") }
                .Order(StringComparer.Ordinal),
            SentTo(A).Select(m => m.Key).Order(StringComparer.Ordinal));
        Assert.All(SentTo(A), m => Assert.Null(m.Value));
        var again = await Deletion(2);
        Assert.Equal((UseCaseDeletionStatus.Done, 3, 1, 5), (again.Status, again.Nodes, again.Relations, again.Tombstones));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM source_use_case"));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM batch WHERE cardinality(use_cases) > 0"));

        // Nothing is left: neither this start nor the next deletes it again.
        var sent = Sender.Sent.Count;
        await restarted.ProcessUseCaseDeletionsAsync(CancellationToken.None);
        var next = Processor(new GraphStore());
        await next.ProcessUseCaseDeletionsAsync(CancellationToken.None);
        Assert.Equal(2L, await Scalar<long>("SELECT count(*) FROM use_case_deletion"));
        Assert.Equal(sent, Sender.Sent.Count);
    }

    [Fact]
    public async Task AfterADeletion_ADeletedUseCaseASourceStillDeliversThrough_IsDeletedAgain()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        // Checked at the first call, before anything is left.
        await processor.ProcessUseCaseDeletionsAsync(CancellationToken.None);
        await LeaveOrphansAsync(processor);
        await using (var command = Database.CreateCommand($"INSERT INTO source_use_case (use_case_id, source) VALUES ('{A}', '{Excel}')"))
            await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);

        // Another use case's deletion looks for what deleted use cases left.
        await ProjectAsync(Created(B), Deleted(B));
        await processor.ProcessUseCaseDeletionsAsync(CancellationToken.None);
        Assert.Equal(UseCaseDeletionStatus.Pending, await Scalar<string>($"SELECT status FROM use_case_deletion WHERE use_case_id = '{A}' ORDER BY id DESC LIMIT 1"));

        await processor.ProcessUseCaseDeletionsAsync(CancellationToken.None);
        Assert.Empty((await SavedAsync()).Nodes);
        Assert.Equal(0L, await Scalar<long>($"SELECT count(*) FROM use_case_deletion WHERE status <> '{UseCaseDeletionStatus.Done}'"));
    }

    [Fact]
    public async Task ATombstonePageWhoseCommitHasAnUnknownOutcome_IsNotCounted_AndIsSentAgain()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await ProjectAsync(Created(A), Created(B));
        await processor.ProcessMessagesAsync(
            [.. Enumerable.Range(1, 3).Select(i => Message(Upsert($"b{i}"), batchId: "r1")), Message(Completed("r1"))], CancellationToken.None);
        await processor.ProcessReadyBatchesAsync(CancellationToken.None);
        await KnownThroughBAsync(processor, 3);
        await PublishedAsync(Building);
        Sender.Sent.Clear();

        await DeleteAsync(A);
        processor.FanoutPage = 2;
        // Two pages of withdrawal send nothing (the nodes stay as B sees them); the first page of tombstones
        // is committed on the broker, but the router does not know.
        var sends = 0;
        Sender.OnSend = () =>
        {
            if (++sends == 3)
                Sender.CommitUnknown = true;
        };
        await Assert.ThrowsAsync<Confluent.Kafka.KafkaException>(() => processor.ProcessUseCaseDeletionsAsync(CancellationToken.None));
        Assert.Equal(["node/b1", "node/b2"], Sender.Sent.Select(m => m.Key));
        Assert.Equal(UseCaseDeletionStatus.Clearing, (await Deletion(1)).Status);
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM use_case_deletion WHERE cursor IS NOT NULL OR tombstones > 0"));

        Sender.OnSend = null;
        var restarted = Processor(new GraphStore());
        restarted.FanoutPage = 2;
        await restarted.ResetGraphAsync(CancellationToken.None);
        await restarted.ProcessUseCaseDeletionsAsync(CancellationToken.None);

        Assert.Equal(["node/b1", "node/b2", "node/b1", "node/b2", "node/b3", "batch/r1"], Sender.Sent.Select(m => m.Key));
        Assert.Equal((UseCaseDeletionStatus.Done, 4), ((await Deletion(1)).Status, (await Deletion(1)).Tombstones));
    }
}
