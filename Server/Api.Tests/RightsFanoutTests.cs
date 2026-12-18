// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Gaeco.EventRouter.Api.Graph;
using Gaeco.EventRouter.Api.Routing;
using Gaeco.Graph.Contracts;
using Npgsql;

namespace Gaeco.EventRouter.Api.Tests;

using static Gaeco.EventRouter.Api.Tests.TestGraph;

/// <summary>
/// A change of the access rights, once the Access projection has caught up: a use case that may now
/// read a classification gets its nodes and relations, one that may no longer read it tombstones, one
/// whose readable properties changed the states again. Recorded as a job that survives a crash.
/// </summary>
public sealed class RightsFanoutTests : PostgresTest
{
    private static readonly Guid A = UseCase;
    private static readonly Guid B = OtherUseCase;
    private readonly GraphStore _graph = new();

    private static NodeState State(OutgoingMessage message) => GraphJson.Deserialize<NodeState>(message.Value!)!;

    /// <summary>A imports b1, b2 (Name, Hoehe), s1 and b1→s1; the topics hold what the rules let each use case read.</summary>
    private async Task<RouterProcessor> ImportAsync()
    {
        var processor = Processor(_graph);
        await processor.ProcessMessagesAsync(
        [
            Message(Upsert("b1", values: Values((Name, "RIVERSIDE"), (Hoehe, "12"))), batchId: "r1"),
            Message(Upsert("b2", values: Values((Name, "PRISMA"), (Hoehe, "30"))), batchId: "r1"),
            Message(Upsert("s1", Storey, Values((Name, "EG"))), batchId: "r1"),
            Message(Relation("b1", "s1"), batchId: "r1"),
            Message(Completed("r1")),
        ], CancellationToken.None);
        await processor.ProcessReadyBatchesAsync(CancellationToken.None);
        await PublishedAsync(Building, Storey);
        Sender.Sent.Clear();
        return processor;
    }

    private Task<string[]> PublishedFor(Guid useCase, string classification) =>
        Scalar<string[]>($"SELECT properties FROM published_right WHERE use_case_id = '{useCase}' AND classification = '{classification}'");

    [Fact]
    public async Task BGainingRead_GetsTheStatesOfTheNodes_ThenTheirRelations()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = await ImportAsync();

        Rules.Rights[(B, Building)] = ([Name], []);
        Rules.Rights[(B, Storey)] = ([Name], []);
        await MarkRightsChangedAsync(Building, Storey);
        await processor.ProcessRightsChangesAsync(CancellationToken.None);

        Assert.Empty(SentTo(A));
        var nodes = SentTo(B).Where(m => m.EventType == GraphEventTypes.NodeUpserted).ToList();
        Assert.Equal(["node/b1", "node/b2", "node/s1"], nodes.Select(m => m.Key).Order());
        Assert.All(nodes, m => Assert.Equal([Name], State(m).Values.Keys));
        // Every node first, then the relation, once although both its ends' classifications changed.
        var relation = Assert.Single(SentTo(B).Select((m, i) => (m, i)), x => x.m.EventType == GraphEventTypes.RelationUpserted);
        Assert.Equal(GraphKeys.Relation("b1", HasStorey, "s1"), relation.m.Key);
        Assert.True(relation.i > SentTo(B).FindLastIndex(m => m.EventType == GraphEventTypes.NodeUpserted));
        Assert.Equal(State(nodes.Single(m => m.Key == "node/b1")).Version, (await SavedAsync()).Node("b1")!.Version);

        Assert.Equal([Name], await PublishedFor(B, Building));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM rights_change"));
        Assert.Equal(FanoutStage.Done, await Scalar<string>("SELECT stage FROM fanout_job"));

        // Nothing changed since: nothing more to send.
        Sender.Sent.Clear();
        await MarkRightsChangedAsync(Building);
        await processor.ProcessRightsChangesAsync(CancellationToken.None);
        Assert.Empty(Sender.Sent);
        Assert.Equal(1L, await Scalar<long>("SELECT count(*) FROM fanout_job"));
    }

    [Fact]
    public async Task BGainingReadOnTheObjectsOnly_GetsTheRelationsFromThem_WhileAChangesOnTheSubjects()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        Rules.Released.Add((B, Building));
        var processor = await ImportAsync();

        Rules.Released.Add((B, Storey));
        Rules.Released.Remove((A, Building));
        await MarkRightsChangedAsync(Building, Storey);
        await processor.ProcessRightsChangesAsync(CancellationToken.None);

        Assert.Equal(
            [(GraphKeys.Node("b1"), GraphEventTypes.NodeDeleted), (GraphKeys.Node("b2"), GraphEventTypes.NodeDeleted),
             (GraphKeys.Relation("b1", HasStorey, "s1"), GraphEventTypes.RelationDeleted)],
            SentTo(A).Select(m => (m.Key, m.EventType)).Order());
        Assert.Equal(
            [(GraphKeys.Node("s1"), GraphEventTypes.NodeUpserted), (GraphKeys.Relation("b1", HasStorey, "s1"), GraphEventTypes.RelationUpserted)],
            SentTo(B).Select(m => (m.Key, m.EventType)));
    }

    [Fact]
    public async Task BLosingRead_GetsTombstones_ForTheNodesAndTheirRelations()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        Rules.Released.Add((B, Building));
        Rules.Released.Add((B, Storey));
        var processor = await ImportAsync();

        Rules.Released.Remove((B, Storey));
        await MarkRightsChangedAsync(Storey);
        await processor.ProcessRightsChangesAsync(CancellationToken.None);

        Assert.Empty(SentTo(A));
        Assert.All(SentTo(B), m => Assert.Null(m.Value));
        Assert.Equal(
            [(GraphKeys.Node("s1"), GraphEventTypes.NodeDeleted), (GraphKeys.Relation("b1", HasStorey, "s1"), GraphEventTypes.RelationDeleted)],
            SentTo(B).Select(m => (m.Key, m.EventType)));
        Assert.Equal(0L, await Scalar<long>($"SELECT count(*) FROM published_right WHERE use_case_id = '{B}' AND classification = '{Storey}'"));

        // A later import no longer reaches B for storeys.
        Sender.Sent.Clear();
        await processor.ProcessMessagesAsync([Message(Upsert("s2", Storey))], CancellationToken.None);
        Assert.Empty(SentTo(B));
    }

    [Fact]
    public async Task APropertyRightRemoved_SendsTheStatesAgainWithoutIt()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        Rules.Rights[(B, Building)] = ([Name, Hoehe], []);
        var processor = await ImportAsync();

        Rules.Rights[(B, Building)] = ([Name], []);
        await MarkRightsChangedAsync(Building);
        await processor.ProcessRightsChangesAsync(CancellationToken.None);

        Assert.Empty(SentTo(A));
        Assert.Equal(["node/b1", "node/b2"], SentTo(B).Select(m => m.Key));
        Assert.All(SentTo(B), m => Assert.Equal([Name], State(m).Values.Keys));
        Assert.Equal([Name], await PublishedFor(B, Building));
    }

    [Fact]
    public async Task ARightsChange_WaitsUntilTheProjectionsHaveCaughtUp()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = await ImportAsync();

        // The projection is behind: the rights it shows may be half applied.
        Rules.Ready = false;
        Rules.Rights[(B, Building)] = ([Name], []);
        await MarkRightsChangedAsync(Building);
        await processor.ProcessRightsChangesAsync(CancellationToken.None);
        Assert.Empty(Sender.Sent);
        Assert.Equal(1L, await Scalar<long>("SELECT count(*) FROM rights_change"));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM fanout_job"));

        Rules.Ready = true;
        await processor.ProcessRightsChangesAsync(CancellationToken.None);
        Assert.Equal(["node/b1", "node/b2"], SentTo(B).Select(m => m.Key).Order());
    }

    [Fact]
    public async Task APublicationTheProjectionSavesInTwoBatches_IsOneFanOut_ThatSendsTheRelationBetweenThemOnce()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = await ImportAsync();
        Sender.Transactions.Clear();

        // One transaction of the AccessService gives B buildings and storeys. The projection saves the
        // buildings first; its progress still says caught up, at the position before them.
        Rules.Rights[(B, Building)] = ([Name], []);
        Rules.Rights[(B, Storey)] = ([Name], []);
        await MarkRightsChangedAsync(Building);
        await SaveAccessPositionAsync(1);
        await processor.ProcessRightsChangesAsync(CancellationToken.None);
        Assert.Empty(Sender.Sent);
        Assert.Equal(1L, await Scalar<long>("SELECT count(*) FROM rights_change"));

        // The storeys follow, then the end of the topic.
        await MarkRightsChangedAsync(Storey);
        await SaveAccessPositionAsync(2);
        Rules.AccessPosition = 2;
        await processor.ProcessRightsChangesAsync(CancellationToken.None);

        var sent = Assert.Single(Sender.Transactions).Where(m => m.Topic == GraphTopics.Current(B)).ToList();
        Assert.Equal(["node/b1", "node/b2", "node/s1"], sent.Where(m => m.EventType == GraphEventTypes.NodeUpserted).Select(m => m.Key).Order());
        var relation = Assert.Single(sent, m => m.EventType == GraphEventTypes.RelationUpserted);
        Assert.Equal(GraphKeys.Relation("b1", HasStorey, "s1"), relation.Key);
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM rights_change"));
    }

    [Fact]
    public async Task AMarkWithALowerIdCommittedWhileAPlanRuns_StaysAndIsPlannedNext()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = await ImportAsync();
        Rules.Rights[(B, Building)] = ([Name], []);
        Rules.Rights[(B, Storey)] = ([Name], []);

        // One projection's transaction takes the lower mark id; another commits a higher one first.
        await using var connection = await Database.OpenConnectionAsync();
        await using var open = await connection.BeginTransactionAsync();
        await using (var insert = new NpgsqlCommand("INSERT INTO rights_change (classification, created_at) VALUES ($1, now())", connection, open))
        {
            insert.Parameters.Add(new NpgsqlParameter { Value = Storey });
            await insert.ExecuteNonQueryAsync();
        }
        await MarkRightsChangedAsync(Building);
        // The lower mark commits after the plan read the marks, before the plan ends.
        Rules.OnPrepareRights = () => open.CommitAsync();
        await processor.ProcessRightsChangesAsync(CancellationToken.None);

        Assert.Equal(["node/b1", "node/b2", "node/s1"], SentTo(B).Where(m => m.EventType == GraphEventTypes.NodeUpserted).Select(m => m.Key).Order());
        Assert.Equal(2L, await Scalar<long>("SELECT count(*) FROM fanout_job"));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM rights_change"));
    }

    /// <summary>The position the Access projection saves in the rights topic with its data and marks.</summary>
    private async Task SaveAccessPositionAsync(long nextOffset)
    {
        await using var command = Database.CreateCommand("""
            INSERT INTO access_checkpoint (topic, "partition", next_offset, topic_id, generation, rebuilding, consumer_group, updated_at)
            VALUES ($1, 0, $2, 'rights', 1, false, 'core-event-router.access', now())
            ON CONFLICT (topic, "partition") DO UPDATE SET next_offset = excluded.next_offset
            """);
        command.Parameters.Add(new NpgsqlParameter { Value = Gaeco.Access.Contracts.AccessTopics.ClassificationRights });
        command.Parameters.Add(new NpgsqlParameter { Value = nextOffset });
        await command.ExecuteNonQueryAsync();
    }

    [Fact]
    public async Task AFanOut_IsOneTransaction_ThatACrashLeavesInvisible_AndARestartSendsWhole()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await processor.ProcessMessagesAsync(
            [.. Enumerable.Range(1, 5).Select(i => Message(Upsert($"b{i}", values: Values((Name, $"N{i}"))), batchId: "r1")), Message(Completed("r1"))],
            CancellationToken.None);
        await processor.ProcessReadyBatchesAsync(CancellationToken.None);
        await PublishedAsync(Building);
        Sender.Sent.Clear();
        Sender.Transactions.Clear();

        Rules.Rights[(B, Building)] = ([Name], []);
        await MarkRightsChangedAsync(Building);
        processor.FanoutPage = 2;
        // The second page dies while it is sent.
        var sends = 0;
        Sender.OnSend = () =>
        {
            if (++sends == 2)
                Sender.FailAfter = 1;
        };
        await Assert.ThrowsAsync<InvalidOperationException>(() => processor.ProcessRightsChangesAsync(CancellationToken.None));
        // The broker had three of the states; their transaction was aborted, so no reader sees them.
        Assert.Empty(Sender.Sent);
        Assert.Equal(3L, Sender.Aborted);
        Assert.Equal(FanoutStage.Open, await Scalar<string>("SELECT stage FROM fanout_job"));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM published_right WHERE use_case_id = '" + B + "'"));

        Sender.OnSend = null;
        var restarted = Processor(new GraphStore());
        restarted.FanoutPage = 2;
        await restarted.ResetGraphAsync(CancellationToken.None);
        await restarted.ProcessRightsChangesAsync(CancellationToken.None);

        // The job goes out again from its start, in one transaction.
        Assert.Equal(["node/b1", "node/b2", "node/b3", "node/b4", "node/b5"], Assert.Single(Sender.Transactions).Select(m => m.Key));
        Assert.Equal(FanoutStage.Done, await Scalar<string>("SELECT stage FROM fanout_job"));
        Assert.Equal([Name], await PublishedFor(B, Building));
        Assert.Equal(5L, await Scalar<long>("SELECT sent FROM fanout_job"));
    }

    [Fact]
    public async Task AFanOutWhoseCommitHasAnUnknownOutcome_IsNotDone_AndIsSentAgain()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = await ImportAsync();
        Sender.Transactions.Clear();

        Rules.Rights[(B, Building)] = ([Name], []);
        await MarkRightsChangedAsync(Building);
        // The broker committed the fan-out, but the router does not know.
        Sender.CommitUnknown = true;
        await Assert.ThrowsAsync<Confluent.Kafka.KafkaException>(() => processor.ProcessRightsChangesAsync(CancellationToken.None));
        Assert.Equal(FanoutStage.Open, await Scalar<string>("SELECT stage FROM fanout_job"));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM published_right WHERE use_case_id = '" + B + "'"));

        await processor.ResetGraphAsync(CancellationToken.None);
        await processor.ProcessRightsChangesAsync(CancellationToken.None);

        // The same states again, a harmless repeat: full states by key.
        Assert.Equal(2, Sender.Transactions.Count);
        Assert.Equal(Sender.Transactions[0].Select(m => (m.Key, m.Value)), Sender.Transactions[1].Select(m => (m.Key, m.Value)));
        Assert.Equal(FanoutStage.Done, await Scalar<string>("SELECT stage FROM fanout_job"));
        Assert.Equal([Name], await PublishedFor(B, Building));
    }
}
