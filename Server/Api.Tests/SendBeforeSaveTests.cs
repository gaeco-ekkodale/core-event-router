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
using Gaeco.EventRouter.Api.Batches;
using Gaeco.Graph.Contracts;

namespace Gaeco.EventRouter.Api.Tests;

using static Gaeco.EventRouter.Api.Tests.TestGraph;

/// <summary>
/// A batch is sent before it is saved, in one Kafka transaction. A batch the router dies with while
/// sending leaves nothing readers see; it is applied again after the restart from its staging, at the
/// same time and with the same conflict ids, so the broker gets the same versions with the same
/// values, and the saved graph matches what was sent.
/// </summary>
public sealed class SendBeforeSaveTests : PostgresTest
{
    private readonly GraphStore _graph = new();

    private async Task Stage(RouterProcessor processor, string runId, params InboxEvent[] events) =>
        await processor.ProcessMessagesAsync(
            [.. events.Select(e => Message(e, batchId: runId)), Message(Completed(runId))], CancellationToken.None);

    private async Task<(GraphStore Graph, RouterProcessor Processor)> Restart()
    {
        var graph = new GraphStore();
        var processor = Processor(graph);
        await processor.ResetGraphAsync(CancellationToken.None);
        return (graph, processor);
    }

    /// <summary>Every state sent is the state of the saved graph.</summary>
    private async Task AssertTheDatabaseMatches(IEnumerable<OutgoingMessage> sent)
    {
        var saved = await SavedAsync();
        foreach (var message in sent.Where(m => m.IsState))
        {
            Assert.True(GraphKeys.TryParse(message.Key, out var key));
            var expected = key.Kind == GraphKeys.NodeKind
                ? RouterMessages.NodeState(saved.Node(key.Parts[0])!,
                    new Reader(message.UseCase, Rules.RightsOf(message.UseCase, saved.Node(key.Parts[0])!.Classification)!.Read), message.CausedBy, message.Origin)
                : RouterMessages.RelationState(saved.Relation(new RelationKey(key.Parts[0], key.Parts[1], key.Parts[2]))!, message.UseCase, message.CausedBy, message.Origin);
            Assert.Equal(expected.Value, message.Value);
        }
    }

    [Fact]
    public async Task ACrashWhileSending_SendsTheSameStatesAgain_AndTheDatabaseMatches()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await Stage(processor, "r1",
            Upsert("b1", values: Values((Hoehe, "12"))), Upsert("b2", values: Values((Name, "X"))), Upsert("s1", Storey), Relation("b1", "s1"));
        await processor.ProcessReadyBatchesAsync(CancellationToken.None);
        await processor.ProcessMessagesAsync([Message(Upsert("b1", values: Values((Hoehe, "14"))), Instance, basedOn: 1)], CancellationToken.None);
        // As if a deleted use case had held conflicts up to c-99: the saved rows no longer say so.
        _graph.ConflictSeed = 100;
        Sender.Sent.Clear();

        // b1 meets the department's newer value, b2 is withdrawn and deleted, b3 and its relation are new.
        await Stage(processor, "r2",
            Upsert("b1", values: Values((Hoehe, "13"))), Upsert("s1", Storey), Relation("b1", "s1"),
            Upsert("b3", values: Values((Name, "Y"), (Baujahr, "1990"))), Relation("b3", "s1"));
        Sender.FailAfter = 2;
        await Assert.ThrowsAsync<InvalidOperationException>(() => processor.ProcessReadyBatchesAsync(CancellationToken.None));
        // The broker had two messages of the aborted transaction; no reader sees them.
        Assert.Empty(Sender.Sent);
        var first = Sender.Uncommitted.ToList();
        Assert.Equal(2, first.Count);
        Assert.Equal(BatchStatus.Sending, await Scalar<string>("SELECT status FROM batch WHERE batch_id = 'r2'"));
        Assert.Equal(100L, await Scalar<long>("SELECT conflict_seed FROM batch WHERE batch_id = 'r2'"));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM node WHERE id = 'b3'"));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM conflict"));
        var decidedAt = await Scalar<DateTime>("SELECT decided_at FROM batch WHERE batch_id = 'r2'");

        // Some time passes before the restart; the batch is applied again at the time it was sent.
        await Task.Delay(20, TestContext.Current.CancellationToken);
        Sender.Sent.Clear();
        var (_, restarted) = await Restart();
        await restarted.SendPendingAsync(CancellationToken.None);
        var again = Sender.Sent.ToList();

        foreach (var message in first)
            Assert.Equal(message.Value, Assert.Single(again, m => m.Key == message.Key).Value);
        Assert.Equal(
            [GraphKeys.Batch("r2"), GraphKeys.Node("b2"), GraphKeys.Node("b3"), GraphKeys.Relation("b3", HasStorey, "s1")],
            again.Select(m => m.Key).Order());
        Assert.Null(Assert.Single(again, m => m.Key == GraphKeys.Node("b2")).Value);
        Assert.Equal(decidedAt, await Scalar<DateTime>("SELECT updated_at FROM node WHERE id = 'b3'"));

        Assert.Equal(BatchStatus.Applied, await Scalar<string>("SELECT status FROM batch WHERE batch_id = 'r2'"));
        Assert.Equal("c-100", Assert.Single((await SavedAsync()).Conflicts).Id);
        Assert.Equal("c-100", await Scalar<string>("SELECT id FROM conflict"));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM batch_event"));
        await AssertTheDatabaseMatches(again);
    }

    [Fact]
    public async Task RulesChangedBeforeTheRestart_TheBatchIsStillAppliedAsSent()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await Stage(processor, "r1", Upsert("b1", values: Values((Name, "A"))), Upsert("s1", Storey), Relation("b1", "s1"));
        Sender.FailAfter = 1;
        await Assert.ThrowsAsync<InvalidOperationException>(() => processor.ProcessReadyBatchesAsync(CancellationToken.None));
        var first = Sender.Uncommitted.ToList();

        // The use case may still read buildings, but no longer write them.
        Rules.Rights[(UseCase, Building)] = ([Name, Hoehe, Baujahr], []);
        Sender.Sent.Clear();
        var (_, restarted) = await Restart();
        await restarted.SendPendingAsync(CancellationToken.None);

        Assert.Equal(first[0].Value, Assert.Single(Sender.Sent, m => m.Key == first[0].Key).Value);
        Assert.Equal(4, Sender.Sent.Count);
        Assert.Equal("A", (await SavedAsync()).Node("b1")!.Properties[Name].Value);
        Assert.Equal(BatchStatus.Applied, await Scalar<string>("SELECT status FROM batch WHERE batch_id = 'r1'"));
        await AssertTheDatabaseMatches(Sender.Sent);

        // A new batch of the same is now rejected.
        await Stage(restarted, "r2", Upsert("b1", values: Values((Name, "B"))));
        Assert.Equal(DecisionOutcome.Rejected, Assert.Single(await restarted.ProcessReadyBatchesAsync(CancellationToken.None)).Outcome);
    }

    [Fact]
    public async Task ABatchStillSending_GoesOutBeforeAnythingNew()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await Stage(processor, "r1", Upsert("b1", values: Values((Name, "A"))));
        Sender.FailNext = true;
        await Assert.ThrowsAsync<InvalidOperationException>(() => processor.ProcessReadyBatchesAsync(CancellationToken.None));

        var (_, restarted) = await Restart();
        await restarted.ProcessMessagesAsync([Message(Upsert("b1", values: Values((Name, "B"))))], CancellationToken.None);

        var versions = Sender.Of(GraphEventTypes.NodeUpserted).Select(m => GraphJson.Deserialize<NodeState>(m.Value!)!)
            .Select(s => $"{s.Version}:{s.Values!["Name"]}").ToList();
        Assert.Equal(["1:A", "2:B"], versions);
        Assert.Equal(GraphEventTypes.BatchApplied, Sender.Sent[1].EventType);
    }

    [Fact]
    public async Task TheFirstState_IsSentBeforeTheBatchIsSaved()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await Stage(processor, "r1", Upsert("b1"), Upsert("b2"));
        var statusWhileSending = new List<string>();
        Sender.OnSend = () => statusWhileSending.Add(Scalar<string>("SELECT status FROM batch WHERE batch_id = 'r1'").GetAwaiter().GetResult());

        await processor.ProcessReadyBatchesAsync(CancellationToken.None);

        Assert.Equal([BatchStatus.Sending], statusWhileSending);
        Assert.Equal(BatchStatus.Applied, await Scalar<string>("SELECT status FROM batch WHERE batch_id = 'r1'"));
    }

    [Fact]
    public async Task ABatchWhoseCommitHasAnUnknownOutcome_StaysSending_AndIsSentAgain()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await Stage(processor, "r1", Upsert("b1", values: Values((Name, "A"))), Upsert("s1", Storey), Relation("b1", "s1"));
        // The broker committed the batch, but the router does not know.
        Sender.CommitUnknown = true;
        await Assert.ThrowsAsync<Confluent.Kafka.KafkaException>(() => processor.ProcessReadyBatchesAsync(CancellationToken.None));
        var first = Sender.Sent.ToList();
        Assert.NotEmpty(first);
        Assert.Equal(BatchStatus.Sending, await Scalar<string>("SELECT status FROM batch WHERE batch_id = 'r1'"));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM node"));

        Sender.Sent.Clear();
        var (_, restarted) = await Restart();
        await restarted.SendPendingAsync(CancellationToken.None);

        // The same states again, a harmless repeat: full states by key.
        Assert.Equal(first.Select(m => (m.Key, m.Value)).Order(), Sender.Sent.Select(m => (m.Key, m.Value)).Order());
        Assert.Equal(BatchStatus.Applied, await Scalar<string>("SELECT status FROM batch WHERE batch_id = 'r1'"));
        await AssertTheDatabaseMatches(Sender.Sent);
    }
}
