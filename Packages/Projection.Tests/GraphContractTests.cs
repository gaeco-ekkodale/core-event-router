// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Gaeco.Graph.Projection.Entities;
using Gaeco.Graph.Projection.Internal;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Metadata;
using Gaeco.Graph.Projection.Testing;
using Microsoft.Extensions.DependencyInjection;
using Gaeco.Graph.Contracts;
using static Gaeco.Graph.Projection.Tests.TestEvents;

namespace Gaeco.Graph.Projection.Tests;

/// <summary>The schema, the options, the client settings and the decoding rules, without a database.</summary>
public sealed class GraphContractTests
{
    [Fact]
    public void ApplyGraphProjection_MapsSnakeCaseTables_UuidIds_TextKeysInCollationC_NoForeignKeys()
    {
        using var db = new SchemaDbContext(new DbContextOptionsBuilder<SchemaDbContext>().UseNpgsql("Host=unused").Options);
        var model = db.GetService<IDesignTimeModel>().Model;

        var tables = model.GetEntityTypes().ToDictionary(e => e.ClrType, e => (e.GetSchema(), e.GetTableName()));
        Assert.Equal(4, tables.Count);
        Assert.Equal(("projection", "x_node"), tables[typeof(ProjectedNode)]);
        Assert.Equal(("projection", "x_relation"), tables[typeof(ProjectedRelation)]);
        Assert.Equal(("projection", "x_batch"), tables[typeof(ProjectedBatch)]);
        Assert.Equal(("projection", "x_checkpoint"), tables[typeof(GraphCheckpoint)]);
        Assert.All(model.GetEntityTypes(), e => Assert.Empty(e.GetForeignKeys()));

        var node = model.FindEntityType(typeof(ProjectedNode))!;
        Assert.Equal("PK_x_node", node.FindPrimaryKey()!.GetName());
        Assert.Equal("uuid", Column(node, nameof(ProjectedNode.UseCaseId)).GetColumnType());
        Assert.Equal(("C", "C"), (Column(node, nameof(ProjectedNode.NodeId)).GetCollation(), Column(node, nameof(ProjectedNode.Classification)).GetCollation()));
        Assert.Equal(("property_values", "jsonb"), (Column(node, nameof(ProjectedNode.Values)).GetColumnName(), Column(node, nameof(ProjectedNode.Values)).GetColumnType()));
        Assert.Equal(
            ["archived_at", "archived_by", "archived_cause", "caused_by", "classification", "generation", "node_id", "property_values", "sources", "status",
                "updated_at", "use_case_id", "version"],
            node.GetProperties().Select(p => p.GetColumnName()).Order());
        Assert.True(Column(node, nameof(ProjectedNode.ArchivedAt)).IsNullable);
        Assert.Equal("C", Column(node, nameof(ProjectedNode.CausedBy)).GetCollation());
        Assert.Equal(["IX_x_node_use_case_id_classification"], node.GetIndexes().Select(i => i.GetDatabaseName()));

        var relation = model.FindEntityType(typeof(ProjectedRelation))!;
        Assert.All(new[] { nameof(ProjectedRelation.Subject), nameof(ProjectedRelation.Predicate), nameof(ProjectedRelation.Object) },
            p => Assert.Equal("C", Column(relation, p).GetCollation()));
        Assert.Equal(["generation", "object", "predicate", "subject", "updated_at", "use_case_id", "version"], relation.GetProperties().Select(p => p.GetColumnName()).Order());

        var batch = model.FindEntityType(typeof(ProjectedBatch))!;
        Assert.Equal(["UseCaseId", "BatchId"], batch.FindPrimaryKey()!.Properties.Select(p => p.Name));
        Assert.Equal(("uuid", "C"), (Column(batch, nameof(ProjectedBatch.UseCaseId)).GetColumnType(), Column(batch, nameof(ProjectedBatch.BatchId)).GetCollation()));
        Assert.Equal(["app", "batch_id", "conflicts", "generation", "nodes", "relations", "source", "updated_at", "use_case_id"],
            batch.GetProperties().Select(p => p.GetColumnName()).Order());

        var checkpoint = model.FindEntityType(typeof(GraphCheckpoint))!;
        Assert.Equal(["Topic", "Partition"], checkpoint.FindPrimaryKey()!.Properties.Select(p => p.Name));
        Assert.Equal("C", Column(checkpoint, nameof(GraphCheckpoint.Topic)).GetCollation());
        Assert.Equal(
            ["consumer_group", "generation", "next_offset", "partition", "rebuilding", "topic", "topic_id", "updated_at"],
            checkpoint.GetProperties().Select(p => p.GetColumnName()).Order());
    }

    [Fact]
    public void TestProjector_OnlyWhereTheTestsAddIt()
    {
        var services = new ServiceCollection();
        Assert.Throws<InvalidOperationException>(() => services.AddGraphProjector<SampleDbContext>());

        services.AddGraphProjection<SampleDbContext>(o => { o.ConsumerGroup = "group"; o.BootstrapServers = "broker:9092"; });
        Assert.DoesNotContain(services, d => d.ServiceType == typeof(IGraphProjector));

        services.AddGraphProjector<SampleDbContext>();
        Assert.Contains(services, d => d.ServiceType == typeof(IGraphProjector));
    }

    [Fact]
    public void AddGraphProjection_MissingOptionOrCalledTwice_Throws()
    {
        var services = new ServiceCollection();

        Assert.Contains(nameof(GraphProjectionOptions.ConsumerGroup), Assert.Throws<ArgumentException>(
            () => services.AddGraphProjection<SampleDbContext>(o => o.BootstrapServers = "broker:9092")).Message);
        Assert.Contains(nameof(GraphProjectionOptions.BootstrapServers), Assert.Throws<ArgumentException>(
            () => services.AddGraphProjection<SampleDbContext>(o => { o.ConsumerGroup = "group"; o.BootstrapServers = " "; })).Message);

        services.AddGraphProjection<SampleDbContext>(o => { o.ConsumerGroup = "group"; o.BootstrapServers = "broker:9092"; });
        Assert.Throws<InvalidOperationException>(() =>
            services.AddGraphProjection<SampleDbContext>(o => { o.ConsumerGroup = "group"; o.BootstrapServers = "broker:9092"; }));
    }

    [Fact]
    public void ConsumerConfig_FollowsTheRuleSet()
    {
        var config = GraphProjectionConsumer<SampleDbContext>.CreateConsumerConfig(new GraphProjectionOptions
        {
            ConsumerGroup = "app-test.graph",
            BootstrapServers = "broker:9092",
            ConfigureKafka = c => c.Set("sasl.mechanism", "OAUTHBEARER"),
        });

        Assert.Equal(Confluent.Kafka.IsolationLevel.ReadCommitted, config.IsolationLevel);
        Assert.Equal(Confluent.Kafka.AutoOffsetReset.Error, config.AutoOffsetReset);
        Assert.True(config.EnablePartitionEof);
        Assert.False(config.EnableAutoOffsetStore);
        Assert.True(config.EnableAutoCommit);
        Assert.Equal(0, config.FetchQueueBackoffMs);
        Assert.Equal(5000, config.FetchWaitMaxMs);
        Assert.Equal(("broker:9092", "app-test.graph", "app-test.graph"), (config.BootstrapServers, config.GroupId, config.ClientId));
        Assert.Equal("OAUTHBEARER", config.Get("sasl.mechanism"));
        Assert.Equal(Confluent.Kafka.PartitionAssignmentStrategy.CooperativeSticky, config.PartitionAssignmentStrategy);
        Assert.Equal((30_000, 10_000), (config.TopicMetadataRefreshIntervalMs, config.HeartbeatIntervalMs));
    }

    [Fact]
    public void ConsumerConfig_TheServiceMaySetTheTopicRefresh()
    {
        var config = GraphProjectionConsumer<SampleDbContext>.CreateConsumerConfig(new GraphProjectionOptions
        {
            ConsumerGroup = "app-test.graph",
            BootstrapServers = "broker:9092",
            ConfigureKafka = c =>
            {
                c.TopicMetadataRefreshIntervalMs = 5000;
                c.Set("partition.assignment.strategy", "range");
            },
        });

        Assert.Equal(5000, config.TopicMetadataRefreshIntervalMs);
        Assert.Equal(Confluent.Kafka.PartitionAssignmentStrategy.CooperativeSticky, config.PartitionAssignmentStrategy);
    }

    [Fact]
    public void ConsumerConfig_TheServiceCannotChangeTheReadingSettings_ButMayTuneTheBuffers()
    {
        var config = GraphProjectionConsumer<SampleDbContext>.CreateConsumerConfig(new GraphProjectionOptions
        {
            ConsumerGroup = "app-test.graph",
            BootstrapServers = "broker:9092",
            ConfigureKafka = c =>
            {
                c.Set("bootstrap.servers", "other:9092");
                c.Set("group.id", "other");
                c.Set("client.id", "other");
                c.Set("isolation.level", "read_uncommitted");
                c.Set("auto.offset.reset", "earliest");
                c.Set("enable.partition.eof", "false");
                c.Set("enable.auto.offset.store", "true");
                c.Set("enable.auto.commit", "false");
                c.Set("fetch.queue.backoff.ms", "1000");
                c.Set("fetch.wait.max.ms", "100");
                c.Set("queued.max.messages.kbytes", "1");
                c.Set("sasl.mechanism", "OAUTHBEARER");
            },
        });

        Assert.Equal(("broker:9092", "app-test.graph", "app-test.graph"), (config.BootstrapServers, config.GroupId, config.ClientId));
        Assert.Equal(Confluent.Kafka.IsolationLevel.ReadCommitted, config.IsolationLevel);
        Assert.Equal(Confluent.Kafka.AutoOffsetReset.Error, config.AutoOffsetReset);
        Assert.True(config.EnablePartitionEof);
        Assert.False(config.EnableAutoOffsetStore);
        Assert.True(config.EnableAutoCommit);
        Assert.Equal(0, config.FetchQueueBackoffMs);
        Assert.Equal(5000, config.FetchWaitMaxMs);
        // The login and the buffer sizes are the service's.
        Assert.Equal("OAUTHBEARER", config.Get("sasl.mechanism"));
        Assert.Equal(1, config.QueuedMaxMessagesKbytes);
    }

    [Fact]
    public void DeleteRetention_ComesFromTheStateTopicsOfTheContract()
    {
        Assert.Equal(TimeSpan.FromDays(7), StartPosition.DeleteRetention);
    }

    [Fact]
    public void StartPosition_ReadsAnew_WithoutAPosition_RecreatedOutsideThePartition_OrBehindOldMessages()
    {
        GraphCheckpoint At(long next, string? id = "a") => new() { Topic = "t", TopicId = id, NextOffset = next };

        Assert.Equal("no position is stored", StartPosition.ReadAnewBecause(null, "a", 0, 0, 0));
        Assert.Contains("recreated (id b, stored a)", StartPosition.ReadAnewBecause(At(5), "b", 3, 9, 3), StringComparison.Ordinal);
        Assert.Contains("recreated (id a, stored none)", StartPosition.ReadAnewBecause(At(5, null), "a", 3, 9, 3), StringComparison.Ordinal);
        Assert.Contains("outside the partition (3 to 9)", StartPosition.ReadAnewBecause(At(2), "a", 3, 9, 3), StringComparison.Ordinal);
        Assert.Contains("outside the partition", StartPosition.ReadAnewBecause(At(10), "a", 3, 9, 3), StringComparison.Ordinal);
        Assert.Contains("outside the partition", StartPosition.ReadAnewBecause(At(GraphCheckpoints.Clearing), "a", 0, 0, 0), StringComparison.Ordinal);
        // Messages from 5 on are unread; only those from 7 on are younger than delete.retention.ms.
        Assert.Contains("delete.retention.ms", StartPosition.ReadAnewBecause(At(5), "a", 3, 9, 7), StringComparison.Ordinal);
        // Read on: the unread messages are young enough, or none is unread.
        Assert.Null(StartPosition.ReadAnewBecause(At(5), "a", 3, 9, 5));
        Assert.Null(StartPosition.ReadAnewBecause(At(9), "a", 3, 9, 9));
        Assert.Null(StartPosition.ReadAnewBecause(At(5, null), null, 3, 9, 3));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("_")]
    [InlineData("graph")]
    [InlineData("Graph_")]
    [InlineData("gra-ph_")]
    public void ApplyGraphProjection_InvalidTablePrefix_Throws(string? tablePrefix)
    {
        var error = Assert.ThrowsAny<ArgumentException>(() => new ModelBuilder().ApplyGraphProjection(tablePrefix!));

        Assert.Equal("tablePrefix", error.ParamName);
    }

    [Fact]
    public void UseCaseOf_TakesTheStateTopicsOfUseCasesWithACanonicalGuid()
    {
        var useCase = Guid.Parse("3fa85f64-5717-4562-b3fc-2c963f66afa6");

        Assert.Equal(useCase, GraphProjector<SampleDbContext>.UseCaseOf(GraphTopics.Current(useCase)));
        Assert.Null(GraphProjector<SampleDbContext>.UseCaseOf(GraphTopics.Current(useCase).ToUpperInvariant()));
        Assert.Null(GraphProjector<SampleDbContext>.UseCaseOf(string.Format(GraphTopics.CurrentFormat, useCase.ToString("N"))));
        Assert.Null(GraphProjector<SampleDbContext>.UseCaseOf(string.Format(GraphTopics.CurrentFormat, "uc1")));
        Assert.Null(GraphProjector<SampleDbContext>.UseCaseOf(GraphTopics.Inbox("app-excelimport")));
    }

    [Fact]
    public void LastPerKey_KeepsTheLastMessageOfEachKey_InTheOrderOfTheseLastMessages()
    {
        var messages = new[] { Node("a"), Node("b"), DeleteNode("a") as StateEvent, Node("c"), Node("b", version: 2) }
            .Select(Message).OfType<NodeMessage>().ToList();

        var last = GraphProjector<SampleDbContext>.LastPerKey(messages, m => m.NodeId);

        Assert.Equal([("a", (long?)null), ("c", 1), ("b", 2)], last.Select(m => (m.NodeId, m.State?.Version)));
    }

    [Fact]
    public void GraphMessage_KeepsBatchMessages_AndRefusesIncompleteOnes()
    {
        var applied = new BatchApplied { BatchId = "b", App = "a", Source = "a" };
        Assert.Equal(new BatchMessage("b", applied), GraphMessage.From(applied));
        Assert.Equal(new BatchMessage("b", null), GraphMessage.From(new BatchAppliedDeleted { BatchId = "b" }));
        Assert.Throws<FormatException>(() => GraphMessage.From(applied with { BatchId = "" }));
        Assert.Equal(new RelationMessage(new RelationKey("a", Contains, "b"), null), GraphMessage.From(DeleteRelation("a", "b")));
        Assert.Throws<FormatException>(() => GraphMessage.From(Node("a") with { Status = null! }));
        Assert.Throws<FormatException>(() => GraphMessage.From(DeleteRelation("a", "")));
    }

    private static IProperty Column(IEntityType entity, string property) => entity.FindProperty(property)!;

    private sealed class SchemaDbContext(DbContextOptions<SchemaDbContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder) => modelBuilder.ApplyGraphProjection("x_", "projection");
    }
}
