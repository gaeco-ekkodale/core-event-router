// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Text;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using DotNet.Testcontainers.Builders;
using Gaeco.EventRouter.Api.Kafka;
using Gaeco.EventRouter.Api.Options;
using Gaeco.EventRouter.Api.Routing;
using Gaeco.Graph.Contracts;
using Gaeco.UseCase.Projection;
using Microsoft.Extensions.Logging.Abstractions;
using Testcontainers.Kafka;

namespace Gaeco.EventRouter.Api.Tests;

using static Gaeco.EventRouter.Api.Tests.TestGraph;

/// <summary>One Kafka broker for the tests that need a real one; skipped without Docker.</summary>
public sealed class KafkaFixture : IAsyncLifetime
{
    public KafkaContainer? Kafka { get; private set; }

    /// <summary>Why the tests are skipped, or null.</summary>
    public string? SkipReason { get; private set; }

    public string Address => Kafka!.GetBootstrapAddress();

    public async ValueTask InitializeAsync()
    {
        try
        {
            Kafka = new KafkaBuilder("apache/kafka:3.7.2")
                .WithCreateParameterModifier(p => p.HostConfig!.Memory = 1L << 30)
                .Build();
            await Kafka.StartAsync();
        }
        catch (DockerUnavailableException exception)
        {
            SkipReason = $"Docker is not available: {exception.Message}";
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Kafka is not null)
            await Kafka.DisposeAsync();
    }
}

/// <summary>
/// The router against a real broker: inboxes read with <c>read_committed</c> and their settings
/// corrected; state topics created compacted, every message with CloudEvents headers; and the state
/// producer's transactions, which readers see whole or not at all.
/// </summary>
public sealed class KafkaTests(KafkaFixture kafka) : IClassFixture<KafkaFixture>
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(30);

    private void Skip() => Assert.SkipWhen(kafka.SkipReason is not null, kafka.SkipReason ?? string.Empty);

    private static string Unique(string name) => $"{name}{Guid.NewGuid():N}"[..20];

    private KafkaOptions Options() => new() { Address = kafka.Address };

    private IAdminClient Admin() => new AdminClientBuilder(new AdminClientConfig { BootstrapServers = kafka.Address }).Build();

    private RouterProducer Producer() => new(
        Microsoft.Extensions.Options.Options.Create(Options()),
        Microsoft.Extensions.Options.Options.Create(new RouterOptions { StateTransactionTimeout = TimeSpan.FromMinutes(1) }),
        NullLogger<RouterProducer>.Instance);

    private static async Task CreateAsync(IAdminClient admin, string topic, Dictionary<string, string> configs) =>
        await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = 1, ReplicationFactor = 1, Configs = configs }]);

    private static async Task<Dictionary<string, string>> ConfigsAsync(IAdminClient admin, string topic) =>
        (await admin.DescribeConfigsAsync([new ConfigResource { Type = ResourceType.Topic, Name = topic }]))
            .Single().Entries.ToDictionary(e => e.Key, e => e.Value.Value);

    /// <summary>The settings once they hold <paramref name="expected"/>: a broker applies an altered config shortly after it acknowledged it.</summary>
    private static async Task<Dictionary<string, string>> ConfigsAsync(IAdminClient admin, string topic, IReadOnlyDictionary<string, string> expected)
    {
        var deadline = DateTime.UtcNow + Wait;
        while (true)
        {
            var configs = await ConfigsAsync(admin, topic);
            if (expected.All(e => configs.GetValueOrDefault(e.Key) == e.Value) || DateTime.UtcNow > deadline)
                return configs;
            await Task.Delay(100);
        }
    }

    /// <summary>Everything a reader with <paramref name="isolation"/> gets from the topic, up to its end.</summary>
    private List<ConsumeResult<string?, string?>> ReadAll(string topic, IsolationLevel isolation)
    {
        using var consumer = new ConsumerBuilder<string?, string?>(new ConsumerConfig
        {
            BootstrapServers = kafka.Address,
            GroupId = Unique("test-"),
            IsolationLevel = isolation,
            EnablePartitionEof = true,
            EnableAutoCommit = false,
        }).Build();
        consumer.Assign(new TopicPartitionOffset(topic, 0, Offset.Beginning));
        var results = new List<ConsumeResult<string?, string?>>();
        var deadline = DateTime.UtcNow + Wait;
        while (DateTime.UtcNow < deadline)
        {
            var result = consumer.Consume(TimeSpan.FromSeconds(1));
            if (result is null)
                continue;
            if (result.IsPartitionEOF)
                return results;
            results.Add(result);
        }
        throw new TimeoutException($"Topic {topic} was not read to its end in {Wait}.");
    }

    private static Message<string, string> InboxMessage(string module, InboxEvent body) =>
        new()
        {
            Key = GraphKeys.ForInbox(module, body),
            Value = GraphJson.Serialize(body),
            Headers = Headers(GraphHeaders.Create(GraphEventTypes.Of(body), "app-" + module)),
        };

    private static Headers Headers(IEnumerable<KeyValuePair<string, string>> values)
    {
        var headers = new Headers();
        foreach (var (name, value) in values)
            headers.Add(name, Encoding.UTF8.GetBytes(value));
        return headers;
    }

    private static string Header(ConsumeResult<string?, string?> result, string name) =>
        result.Message.Headers.TryGetLastBytes(name, out var bytes) ? Encoding.UTF8.GetString(bytes) : string.Empty;

    // ── inboxes ────────────────────────────────────────────────────────────────

    [Fact]
    public async Task AnInboxWithOtherSettings_IsCorrected_ToDeleteAfterSevenDays_NeverCompacted()
    {
        Skip();
        using var admin = Admin();
        var topic = GraphTopics.Inbox(Unique("cfg"));
        await CreateAsync(admin, topic, new() { ["cleanup.policy"] = "compact,delete", ["retention.ms"] = "1000" });

        var corrected = await TopicConfigs.CorrectAsync(admin, [topic], GraphTopics.InboxConfigs, NullLogger.Instance);

        Assert.Equal([topic], corrected);
        var configs = await ConfigsAsync(admin, topic, GraphTopics.InboxConfigs);
        Assert.Equal(("delete", "604800000"), (configs["cleanup.policy"], configs["retention.ms"]));
        Assert.Empty(await TopicConfigs.CorrectAsync(admin, [topic], GraphTopics.InboxConfigs, NullLogger.Instance));
    }

    [Fact]
    public async Task AnAbortedBatch_IsNeverSeen_ByTheInboxReader()
    {
        Skip();
        var module = Unique("mod");
        var topic = GraphTopics.Inbox(module);
        using (var admin = Admin())
            await CreateAsync(admin, topic, new(GraphTopics.InboxConfigs));

        using (var producer = new ProducerBuilder<string, string>(new ProducerConfig
        {
            BootstrapServers = kafka.Address,
            TransactionalId = $"app-{module}.import",
        }).Build())
        {
            producer.InitTransactions(Wait);
            foreach (var (batchId, commit) in new[] { ("aborted", false), ("committed", true) })
            {
                producer.BeginTransaction();
                await producer.ProduceAsync(topic, InboxMessage(module, Upsert("b1") with { Source = "s1", BatchId = batchId }));
                await producer.ProduceAsync(topic, InboxMessage(module, Completed(batchId) with { Source = "s1" }));
                if (commit)
                    producer.CommitTransaction(Wait);
                else
                    producer.AbortTransaction(Wait);
            }
        }

        var config = InboxConsumer.ConsumerConfig(Options());
        Assert.Equal(IsolationLevel.ReadCommitted, config.IsolationLevel);
        config.GroupId = Unique("inbox-");
        config.EnablePartitionEof = true;
        using var consumer = new ConsumerBuilder<string?, string>(config).Build();
        consumer.Assign(new TopicPartitionOffset(topic, 0, Offset.Beginning));
        var read = new List<InboxMessage>();
        var deadline = DateTime.UtcNow + Wait;
        while (DateTime.UtcNow < deadline)
        {
            var result = consumer.Consume(TimeSpan.FromSeconds(1));
            if (result is { IsPartitionEOF: true })
                break;
            if (result is not null)
                read.Add(InboxConsumer.ToInboxMessage(result, "id-1"));
        }

        Assert.Equal([GraphEventTypes.NodeUpserted, GraphEventTypes.BatchCompleted], read.Select(m => m.EventType));
        Assert.All(read, m => Assert.Equal((module, "s1", "id-1"), (m.Module, m.Key, m.TopicId)));
        Assert.All(read, m => Assert.Equal("committed", GraphJson.DeserializeInbox(m.EventType, m.Value)!.BatchId));
        Assert.All(read, m => Assert.True(Guid.TryParse(m.EventId, out _)));
    }

    // ── state topics ───────────────────────────────────────────────────────────

    [Fact]
    public async Task AStateTopic_IsCreatedCompacted_AndEveryMessage_CarriesCloudEventsHeaders_TombstonesIncluded()
    {
        Skip();
        var useCase = Guid.NewGuid();
        var topic = GraphTopics.Current(useCase);
        var state = GraphJson.Serialize(new NodeState { NodeId = "b1", Classification = Building, Version = 1, Status = NodeStatus.Active, CausedBy = "e-1" });
        using (var producer = Producer())
        {
            await ((IMessageSender)producer).SendAsync(
            [
                new OutgoingMessage(topic, GraphKeys.Node("b1"), state, GraphEventTypes.NodeUpserted, useCase, "e-1", IsState: true),
                RouterMessages.Tombstone(useCase, GraphKeys.Relation("b1", HasStorey, "s1"), GraphEventTypes.RelationDeleted, "e-1"),
            ], CancellationToken.None);
        }

        using (var admin = Admin())
        {
            var configs = await ConfigsAsync(admin, topic);
            foreach (var (name, value) in GraphTopics.StateConfigs)
                Assert.Equal(value, configs[name]);
        }
        var read = ReadAll(topic, IsolationLevel.ReadCommitted);
        Assert.Equal(2, read.Count);
        Assert.All(read, r =>
        {
            Assert.Equal("1.0", Header(r, GraphHeaders.SpecVersion));
            Assert.True(Guid.TryParse(Header(r, GraphHeaders.Id), out _));
            Assert.Equal("core-event-router", Header(r, GraphHeaders.Source));
            Assert.True(DateTimeOffset.TryParse(Header(r, GraphHeaders.Time), out _));
        });
        Assert.Equal((GraphEventTypes.NodeUpserted, "application/json", state), (Header(read[0], GraphHeaders.Type), Header(read[0], GraphHeaders.ContentType), read[0].Message.Value));
        Assert.Equal((GraphEventTypes.RelationDeleted, string.Empty, (string?)null), (Header(read[1], GraphHeaders.Type), Header(read[1], GraphHeaders.ContentType), read[1].Message.Value));
    }

    [Fact]
    public async Task AnUpsertedUseCase_GetsItsStateTopic_BeforeItsFirstMessage()
    {
        Skip();
        var (fresh, existing) = (Guid.NewGuid(), Guid.NewGuid());
        using var admin = Admin();
        await CreateAsync(admin, GraphTopics.Current(existing), new() { ["cleanup.policy"] = "delete" });
        static UseCaseUpsertedChange Upserted(Guid id) => new() { UseCaseId = id, Name = "Use case", IsNew = true };
        var changes = new UseCaseChanges { UpsertedUseCases = [Upserted(fresh), Upserted(existing), Upserted(fresh)] };

        using (var producer = Producer())
        {
            var handler = new StateTopicHandler(producer);
            await handler.OnBatchAppliedAsync(changes, CancellationToken.None);
            // Known now: nothing to ask the broker.
            await handler.OnBatchAppliedAsync(changes, CancellationToken.None);
        }

        var described = await admin.DescribeTopicsAsync(TopicCollection.OfTopicNames([GraphTopics.Current(fresh)]));
        Assert.Equal(GraphTopics.Partitions, described.TopicDescriptions.Single().Partitions.Count);
        foreach (var useCase in new[] { fresh, existing })
        {
            var configs = await ConfigsAsync(admin, GraphTopics.Current(useCase), GraphTopics.StateConfigs);
            foreach (var (name, value) in GraphTopics.StateConfigs)
                Assert.Equal(value, configs[name]);
        }
    }

    [Fact]
    public async Task AnExistingStateTopicWithOtherSettings_IsCorrected_BeforeItsFirstMessage()
    {
        Skip();
        var useCase = Guid.NewGuid();
        var topic = GraphTopics.Current(useCase);
        using var admin = Admin();
        await CreateAsync(admin, topic, new() { ["cleanup.policy"] = "delete" });

        using (var producer = Producer())
            await ((IMessageSender)producer).SendAsync([RouterMessages.Tombstone(useCase, GraphKeys.Node("b1"), GraphEventTypes.NodeDeleted, "x")], CancellationToken.None);

        var configs = await ConfigsAsync(admin, topic, GraphTopics.StateConfigs);
        Assert.Equal(("compact", "604800000"), (configs["cleanup.policy"], configs["delete.retention.ms"]));
    }

    [Fact]
    public async Task AFanOut_IsOneTransaction_ReadersSeeAllOfItOrNothing()
    {
        Skip();
        var useCase = Guid.NewGuid();
        List<OutgoingMessage> Page(int from) => Enumerable.Range(from, 3)
            .Select(i => RouterMessages.Tombstone(useCase, GraphKeys.Node($"b{i}"), GraphEventTypes.NodeDeleted, "rights:1"))
            .ToList();
        var applied = RouterMessages.BatchApplied(new BatchApplied { BatchId = "r1", App = ExcelModule, Source = Excel, Nodes = 6 }, useCase);
        using var producer = Producer();

        // Two pages, then the router dies: the transaction is aborted.
        await using (var transaction = await producer.BeginAsync(CancellationToken.None))
        {
            await transaction.SendAsync(Page(1), CancellationToken.None);
            await transaction.SendAsync(Page(4), CancellationToken.None);
        }
        var topic = GraphTopics.Current(useCase);
        Assert.Empty(ReadAll(topic, IsolationLevel.ReadCommitted));
        Assert.Equal(6, ReadAll(topic, IsolationLevel.ReadUncommitted).Count);

        // Sent again, with the batch's BatchApplied, and committed: readers get all of it.
        await using (var transaction = await producer.BeginAsync(CancellationToken.None))
        {
            await transaction.SendAsync(Page(1), CancellationToken.None);
            await transaction.SendAsync([.. Page(4), applied], CancellationToken.None);
            await transaction.CommitAsync(CancellationToken.None);
        }
        var read = ReadAll(topic, IsolationLevel.ReadCommitted);
        Assert.Equal(["node/b1", "node/b2", "node/b3", "node/b4", "node/b5", "node/b6", "batch/r1"], read.Select(r => r.Message.Key));
        Assert.Equal(GraphEventTypes.BatchApplied, Header(read[^1], GraphHeaders.Type));
        Assert.Equal(6, GraphJson.Deserialize<BatchApplied>(read[^1].Message.Value!)!.Nodes);
    }
}
