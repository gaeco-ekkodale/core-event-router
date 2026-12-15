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
using Npgsql;

namespace Gaeco.EventRouter.Api.Tests;

using static Gaeco.EventRouter.Api.Tests.TestGraph;

/// <summary>
/// Saving against PostgreSQL: a run larger than one statement, and what a failed save leaves. The graph
/// in memory and the database must never drift apart: after a failure the next step loads the graph
/// again, and the step is retried from what the database holds.
/// </summary>
public sealed class SaveTests : PostgresTest
{
    private const int Nodes = GraphPersistence.RowsPerStatement * 2 + 500;
    private const int Relations = GraphPersistence.RowsPerStatement + 300;

    private readonly GraphStore _graph = new();

    private static List<InboxEvent> BigRun() =>
        Enumerable.Range(0, Nodes)
            .Select(i => (InboxEvent)Upsert($"n{i:D6}", values: Values((Name, $"Building {i}"))))
            .Concat(Enumerable.Range(0, Relations).Select(i => (InboxEvent)Relation($"n{i:D6}", $"n{i + 1:D6}")))
            .ToList();

    private async Task Stage(RouterProcessor processor, string runId, List<InboxEvent> events)
    {
        var messages = events.Select(e => Message(e, batchId: runId)).Append(Message(Completed(runId))).ToList();
        foreach (var chunk in messages.Chunk(Options.ReadSize))
            await processor.ProcessMessagesAsync(chunk, CancellationToken.None);
    }

    /// <summary>
    /// Makes every save to the table fail while it lasts, with the SQL state; reading it still works, as
    /// a step reads the graph before it changes it.
    /// </summary>
    private async Task<IAsyncDisposable> Break(string table, string sqlState = "P0001")
    {
        await using (var command = Database.CreateCommand($"""
            CREATE OR REPLACE FUNCTION broken() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'broken' USING ERRCODE = '{sqlState}'; END $$;
            CREATE TRIGGER broken BEFORE INSERT OR UPDATE OR DELETE ON {table} FOR EACH ROW EXECUTE FUNCTION broken();
            """))
            await command.ExecuteNonQueryAsync();
        return new Restore(Database, table);
    }

    private sealed class Restore(NpgsqlDataSource database, string table) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            await using var command = database.CreateCommand($"DROP TRIGGER broken ON {table}");
            await command.ExecuteNonQueryAsync();
        }
    }

    /// <summary>Once a step is saved, the router holds nothing of the graph: memory and database cannot part.</summary>
    private void AssertNothingHeldInMemory()
    {
        Assert.Equal(0, _graph.NodeCount);
        Assert.Empty(_graph.Relations);
        Assert.Empty(_graph.Conflicts);
        Assert.True(_graph.Changes.IsEmpty);
    }

    [Fact]
    public async Task ARunLargerThanOneStatement_IsSentAndSaved_WithoutOutbox()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await Stage(processor, "big", BigRun());

        Assert.Equal(DecisionOutcome.Accepted, Assert.Single(await processor.ProcessReadyBatchesAsync(CancellationToken.None)).Outcome);

        Assert.Equal((long)Nodes, await Scalar<long>("SELECT count(*) FROM node"));
        Assert.Equal((long)Relations, await Scalar<long>("SELECT count(*) FROM relation"));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM outbox"));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM batch_event"));
        Assert.Equal(BatchStatus.Applied, await Scalar<string>("SELECT status FROM batch WHERE batch_id = 'big'"));
        // Every node and relation state, then BatchApplied.
        Assert.Equal(Nodes + Relations + 1, Sender.Sent.Count);
        Assert.Equal(GraphEventTypes.BatchApplied, Sender.Sent[^1].EventType);
        AssertNothingHeldInMemory();
    }

    [Fact]
    public async Task ARunWhoseSendFails_StaysSending_AndIsSentAndSavedByTheNextStep()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await Stage(processor, "big", BigRun());

        Sender.FailNext = true;
        await Assert.ThrowsAsync<InvalidOperationException>(() => processor.ProcessReadyBatchesAsync(CancellationToken.None));
        Assert.Equal(BatchStatus.Sending, await Scalar<string>("SELECT status FROM batch WHERE batch_id = 'big'"));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM node"));
        Assert.Equal((long)Nodes + Relations, await Scalar<long>("SELECT count(*) FROM batch_event"));

        // The next step loads the graph, applies the run again from its staging and sends it.
        Assert.Empty(await processor.ProcessReadyBatchesAsync(CancellationToken.None));
        Assert.Equal(BatchStatus.Applied, await Scalar<string>("SELECT status FROM batch WHERE batch_id = 'big'"));
        Assert.Equal(Nodes + Relations + 1, Sender.Sent.Count);
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM batch_event"));
        AssertNothingHeldInMemory();
    }

    [Fact]
    public async Task AFailedSave_AbortsTheSending_AndTheRunIsSentAndSavedAfterTheRestart()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await Stage(processor, "r1", BigRun());

        await using (await Break("relation"))
        {
            await Assert.ThrowsAnyAsync<PostgresException>(() => processor.ProcessReadyBatchesAsync(CancellationToken.None));
            // No reader sees anything; the database holds nothing of the run, which is still sending.
            Assert.Empty(Sender.Sent);
            Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM node"));
            Assert.Equal(BatchStatus.Sending, await Scalar<string>("SELECT status FROM batch WHERE batch_id = 'r1'"));
        }
        var first = Sender.Uncommitted.ToList();

        var restarted = new GraphStore();
        var again = Processor(restarted);
        await again.ResetGraphAsync(CancellationToken.None);
        await again.SendPendingAsync(CancellationToken.None);

        // What the aborted transaction had, the same states again.
        Assert.All(first, m => Assert.Equal(m.Value, Assert.Single(Sender.Sent, s => s.Key == m.Key).Value));
        Assert.Equal(Nodes + Relations + 1, Sender.Sent.Count);
        Assert.Equal(BatchStatus.Applied, await Scalar<string>("SELECT status FROM batch WHERE batch_id = 'r1'"));
        Assert.Equal(1L, await Scalar<long>($"SELECT version FROM node WHERE id = 'n{Nodes - 1:D6}'"));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM batch_event"));
        Assert.Equal(Nodes, (await SavedAsync()).NodeCount);
    }

    [Fact]
    public async Task ABatchWhoseSaveKeepsFailingWithAnErrorThatComesAgain_IsRejected_AndHoldsUpNothing()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await Stage(processor, "r1", [Upsert("b1"), Upsert("s1", Storey), Relation("b1", "s1")]);

        // As an index row that is too large: the same every time.
        await using (await Break("relation", PostgresErrorCodes.ProgramLimitExceeded))
        {
            await Assert.ThrowsAnyAsync<PostgresException>(() => processor.ProcessReadyBatchesAsync(CancellationToken.None));
            for (var attempt = 2; attempt < RouterProcessor.SendAttempts; attempt++)
                await Assert.ThrowsAnyAsync<PostgresException>(() => processor.SendPendingAsync(CancellationToken.None));
            await processor.SendPendingAsync(CancellationToken.None);
        }

        Assert.Equal(BatchStatus.Rejected, await Scalar<string>("SELECT status FROM batch WHERE batch_id = 'r1'"));
        var reasons = await Scalar<string>("SELECT reasons FROM batch WHERE batch_id = 'r1'");
        Assert.Contains("Could not be sent and saved in 3 attempts", reasons);
        Assert.Contains("broken", reasons);
        Assert.Empty(Sender.Sent);
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM node"));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM batch_event"));

        await Stage(processor, "r2", [Upsert("b2")]);
        Assert.Equal(DecisionOutcome.Accepted, Assert.Single(await processor.ProcessReadyBatchesAsync(CancellationToken.None)).Outcome);
        Assert.Equal(["b2"], (await SavedAsync()).Nodes.Select(n => n.Id));
        AssertNothingHeldInMemory();
    }

    [Fact]
    public async Task AnErrorThatMayPass_IsRetried_WithoutLimit()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await Stage(processor, "r1", [Upsert("b1")]);

        await using (await Break("node"))
        {
            await Assert.ThrowsAnyAsync<PostgresException>(() => processor.ProcessReadyBatchesAsync(CancellationToken.None));
            for (var attempt = 2; attempt <= RouterProcessor.SendAttempts + 1; attempt++)
                await Assert.ThrowsAnyAsync<PostgresException>(() => processor.SendPendingAsync(CancellationToken.None));
        }
        Assert.Equal(BatchStatus.Sending, await Scalar<string>("SELECT status FROM batch WHERE batch_id = 'r1'"));

        await processor.SendPendingAsync(CancellationToken.None);
        Assert.Equal(BatchStatus.Applied, await Scalar<string>("SELECT status FROM batch WHERE batch_id = 'r1'"));
    }

    [Fact]
    public async Task ASingleChangeWhoseSaveFails_LeavesNoTrace_AndItsRedeliveryIsAppliedOnce()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await processor.ProcessMessagesAsync([Message(Upsert("b1", values: Values((Name, "A"))))], CancellationToken.None);
        var change = Message(Upsert("b1", values: Values((Name, "B"))), eventId: "e-2");

        await using (await Break("node"))
        {
            await Assert.ThrowsAnyAsync<PostgresException>(() => processor.ProcessMessagesAsync([change], CancellationToken.None));
            Assert.Equal("B", _graph.Node("b1")!.Properties[Name].Value);
        }
        Assert.Equal(1L, await Scalar<long>("SELECT next_offset FROM inbox_checkpoint"));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM seen_event WHERE event_id = 'e-2'"));

        // The loop reads the message again from the saved position.
        var again = await processor.ProcessMessagesAsync([change], CancellationToken.None);
        Assert.Equal(DecisionOutcome.Accepted, again.Results["e-2"].Outcome);
        var saved = await SavedAsync();
        Assert.Equal((2L, "B"), (saved.Node("b1")!.Version, saved.Node("b1")!.Properties[Name].Value));
        AssertNothingHeldInMemory();
    }

    [Fact]
    public async Task ADecisionWhoseSaveFails_LeavesTheConflictOpen()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await processor.ProcessMessagesAsync(
        [
            Message(Upsert("b1", values: Values((Hoehe, "12")))),
            Message(Upsert("b1", values: Values((Hoehe, "14"))), Instance, basedOn: 1),
            Message(Upsert("b1", values: Values((Hoehe, "13")))),
        ], CancellationToken.None);
        var id = Assert.Single((await SavedAsync()).Conflicts).Id;

        await using (await Break("conflict"))
            await Assert.ThrowsAnyAsync<PostgresException>(() => processor.ResolveAsync(id, "other", null, "sub-admin", null, CancellationToken.None));

        Assert.Empty(await processor.ResolveAsync(id, "other", null, "sub-admin", null, CancellationToken.None));
        Assert.Equal("13", (await SavedAsync()).Node("b1")!.Properties[Hoehe].Value);
        Assert.Equal(ConflictStatus.Resolved, await Scalar<string>("SELECT status FROM conflict"));
        AssertNothingHeldInMemory();
    }

    [Fact]
    public async Task ACompleteBatch_WaitsStagedWhileTheRulesCannotBeRead()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await processor.ProcessMessagesAsync([Message(Upsert("b1"), batchId: "wait"), Message(Completed("wait"))], CancellationToken.None);

        Rules.Ready = false;
        Assert.Empty(await processor.ProcessReadyBatchesAsync(CancellationToken.None));
        Assert.Equal(RouterPhase.WaitingForProjections, Activity.Phase);
        Assert.Contains("rebuilding", Activity.PhaseDetail);
        Assert.Equal(BatchStatus.Staging, await Scalar<string>("SELECT status FROM batch WHERE batch_id = 'wait'"));

        Rules.Ready = true;
        Assert.Equal(DecisionOutcome.Accepted, Assert.Single(await processor.ProcessReadyBatchesAsync(CancellationToken.None)).Outcome);
    }
}
