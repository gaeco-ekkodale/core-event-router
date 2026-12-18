// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Text.Json;
using Gaeco.EventRouter.Api.Batches;
using Gaeco.EventRouter.Api.Data;
using Gaeco.EventRouter.Api.Graph;
using Gaeco.EventRouter.Api.Routing;
using Gaeco.Graph.Contracts;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Gaeco.EventRouter.Api.Tests;

using static Gaeco.EventRouter.Api.Tests.TestGraph;

/// <summary>
/// Batches, single changes and the outbox through the database: staging until <c>BatchCompleted</c>,
/// snapshot and change batches, saving in one transaction, loading the graph again, resolving conflicts.
/// </summary>
public sealed class RouterProcessorTests : PostgresTest
{
    private readonly GraphStore _graph = new();

    private async Task<(string Status, long Staged, string? Mode)> BatchRow(string batchId)
    {
        await using var command = Database.CreateCommand($"SELECT status, staged, mode FROM batch WHERE batch_id = '{batchId}'");
        await using var reader = await command.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync(), $"No row for batch {batchId}.");
        return (reader.GetString(0), reader.GetInt64(1), reader.IsDBNull(2) ? null : reader.GetString(2));
    }

    [Fact]
    public async Task ABatch_BeginsWithItsFirstEvent_WaitsForItsBatchCompleted_ThenIsSentInOneTransaction()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);

        await processor.ProcessMessagesAsync(
        [
            Message(Upsert("b1", values: Values((Name, "RIVERSIDE"))), batchId: "r1", actor: "sub-alice"),
            Message(Relation("b1", "s1"), batchId: "r1"),
        ], CancellationToken.None);

        Assert.Empty(await processor.ProcessReadyBatchesAsync(CancellationToken.None));
        Assert.Equal((BatchStatus.Staging, 2L, (string?)null), await BatchRow("r1"));
        Assert.Equal("sub-alice", await Scalar<string>("SELECT actor FROM batch WHERE batch_id = 'r1'"));
        Assert.Equal(Excel, await Scalar<string>("SELECT source FROM batch WHERE batch_id = 'r1'"));
        Assert.Equal(0, (await SavedAsync()).NodeCount);
        Assert.Empty(Sender.Sent);

        await processor.ProcessMessagesAsync([Message(Upsert("s1", Storey), batchId: "r1"), Message(Completed("r1"))], CancellationToken.None);
        var result = Assert.Single(await processor.ProcessReadyBatchesAsync(CancellationToken.None));

        Assert.Equal(DecisionOutcome.Accepted, result.Outcome);
        Assert.Equal((BatchStatus.Applied, 3L, (string?)BatchMode.Snapshot), await BatchRow("r1"));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM batch_event"));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM outbox"));
        Assert.Equal(2L, await Scalar<long>("SELECT count(*) FROM node"));
        Assert.Equal(2, (await SavedAsync()).NodeCount);

        // One transaction, in this order: node states, relation states, BatchApplied. Nothing else.
        var transaction = Assert.Single(Sender.Transactions);
        Assert.Equal(
            [GraphEventTypes.NodeUpserted, GraphEventTypes.NodeUpserted, GraphEventTypes.RelationUpserted, GraphEventTypes.BatchApplied],
            transaction.Select(m => m.EventType));
        Assert.All(Sender.Sent, m => Assert.Equal(GraphTopics.Current(UseCase), m.Topic));
        Assert.Equal(["node/b1", "node/s1"], Sender.Of(GraphEventTypes.NodeUpserted).Select(m => m.Key).Order());
        Assert.Equal(GraphKeys.Batch("r1"), Assert.Single(Sender.Of(GraphEventTypes.BatchApplied)).Key);
        Assert.Equal(4L, await Scalar<long>($"SELECT next_offset FROM inbox_checkpoint WHERE topic = '{GraphTopics.Inbox(ExcelModule)}'"));
        Assert.Equal("topic-" + ExcelModule, await Scalar<string>("SELECT topic_id FROM inbox_checkpoint"));
    }

    [Fact]
    public async Task TheProgress_FollowsABatch_FromStagingToApplied()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        var key = new BatchKey(ExcelModule, "r1");

        await processor.ProcessMessagesAsync([Message(Upsert("b1"), batchId: "r1"), Message(Upsert("b2"), batchId: "r1")], CancellationToken.None);
        Assert.Equal(new BatchProgress(ExcelModule, "r1", UseCase, BatchStep.Staging, 2, null), Assert.Single(Activity.Progress.Snapshot().Batches));

        await processor.ProcessMessagesAsync([Message(Upsert("b3"), batchId: "r1"), Message(Completed("r1"))], CancellationToken.None);
        Assert.Equal(new BatchProgress(ExcelModule, "r1", UseCase, BatchStep.Staging, 3, null), Assert.Single(Activity.Progress.Snapshot().Batches));

        await processor.ProcessReadyBatchesAsync(CancellationToken.None);
        var batch = Assert.Single(Activity.Progress.Snapshot().Batches);
        // Saved after sending: the count is that of the messages, three states and BatchApplied.
        Assert.Equal((key.BatchId, BatchStep.Applied, 4L, (long?)4), (batch.BatchId, batch.Step, batch.Done, batch.Total));
    }

    [Fact]
    public async Task AnEmptySnapshotBatch_RemovesTheSource_AnEmptyChangeBatchDoesNothing()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await processor.ProcessMessagesAsync([Message(Upsert("b1"), batchId: "r7"), Message(Completed("r7"))], CancellationToken.None);
        await processor.ProcessReadyBatchesAsync(CancellationToken.None);

        await processor.ProcessMessagesAsync([Message(Completed("r8", BatchMode.Changes))], CancellationToken.None);
        Assert.Equal(DecisionOutcome.Ignored, Assert.Single(await processor.ProcessReadyBatchesAsync(CancellationToken.None)).Outcome);
        Assert.Equal(NodeStatus.Active, (await SavedAsync()).Node("b1")!.Status);

        await processor.ProcessMessagesAsync([Message(Completed("r9"))], CancellationToken.None);
        var result = Assert.Single(await processor.ProcessReadyBatchesAsync(CancellationToken.None));

        Assert.Equal(DecisionOutcome.Accepted, result.Outcome);
        Assert.Null((await SavedAsync()).Node("b1"));
        Assert.Equal((BatchStatus.Applied, 0L, (string?)BatchMode.Snapshot), await BatchRow("r9"));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM node WHERE id = 'b1'"));
    }

    [Fact]
    public async Task BatchesCompletedInOneRead_AreAppliedInTheOrderOfTheirBatchCompleted()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await processor.ProcessMessagesAsync([Message(Upsert("b0"), batchId: "r0"), Message(Completed("r0"))], CancellationToken.None);

        // r1 begins first, r2 completes first: two snapshots of one source, the later one counts.
        await processor.ProcessMessagesAsync(
        [
            Message(Upsert("b1"), batchId: "r1"),
            Message(Upsert("b2"), batchId: "r2"),
            Message(Completed("r2")),
            Message(Completed("r1")),
        ], CancellationToken.None);
        var results = await processor.ProcessReadyBatchesAsync(CancellationToken.None);

        Assert.Equal(["r0", "r2", "r1"], results.Select(r => r.Unit.BatchId));
        var saved = await SavedAsync();
        Assert.Equal(NodeStatus.Active, saved.Node("b1")!.Status);
        Assert.Null(saved.Node("b2"));
    }

    [Fact]
    public async Task AnEmptyBatchOfAnUnknownUseCase_IsRejected_AndSendsNothing()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        var unknown = Guid.Parse("0f0e0d0c-0b0a-4908-8706-050403020100");

        await processor.ProcessMessagesAsync([Message(Completed("r-unknown"), useCase: unknown)], CancellationToken.None);
        var result = Assert.Single(await processor.ProcessReadyBatchesAsync(CancellationToken.None));

        Assert.Equal(DecisionOutcome.Rejected, result.Outcome);
        Assert.Equal($"Use case {unknown} does not exist (BatchCompleted of r-unknown).", Assert.Single(result.Reasons));
        Assert.Equal(BatchStatus.Rejected, (await BatchRow("r-unknown")).Status);
        Assert.Empty(Sender.Sent);
    }

    [Fact]
    public async Task AChangeBatch_AppliesItsChanges_WithBasedOnAndStatus_AndWithdrawsNothing()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await processor.ProcessMessagesAsync(
            [Message(Upsert("b1", values: Values((Name, "A"))), batchId: "r1"), Message(Upsert("b2"), batchId: "r1"), Message(Completed("r1"))],
            CancellationToken.None);
        await processor.ProcessReadyBatchesAsync(CancellationToken.None);

        await processor.ProcessMessagesAsync(
        [
            Message(Upsert("b1", values: Values((Hoehe, "12"))), Instance, batchId: "c1", basedOn: 1),
            Message(Upsert("b2", status: NodeStatus.Archived), Instance, batchId: "c1", basedOn: 1),
            Message(Completed("c1", BatchMode.Changes), Instance),
        ], CancellationToken.None);
        var result = Assert.Single(await processor.ProcessReadyBatchesAsync(CancellationToken.None));

        Assert.Equal(DecisionOutcome.Accepted, result.Outcome);
        var saved = await SavedAsync();
        Assert.Equal(("A", "12"), (saved.Node("b1")!.Properties[Name].Value, saved.Node("b1")!.Properties[Hoehe].Value));
        Assert.Equal((Instance, ArchiveCause.Manual), (saved.Node("b2")!.Archived!.By, saved.Node("b2")!.Archived!.Cause));
        Assert.Equal([Excel], saved.Node("b1")!.Existence.Keys);
        Assert.Equal((BatchStatus.Applied, 2L, (string?)BatchMode.Changes), await BatchRow("c1"));
    }

    [Fact]
    public async Task ARejectedBatch_KeepsItsReasons_AndAppliesNothing()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);

        await processor.ProcessMessagesAsync(
        [
            Message(Upsert("b1"), batchId: "r2"),
            Message(Upsert("x1", Secret), batchId: "r2"),
            Message(Completed("r2")),
        ], CancellationToken.None);
        var result = Assert.Single(await processor.ProcessReadyBatchesAsync(CancellationToken.None));

        Assert.Equal(DecisionOutcome.Rejected, result.Outcome);
        Assert.Equal(BatchStatus.Rejected, (await BatchRow("r2")).Status);
        Assert.Contains("may not write", await Scalar<string>("SELECT reasons FROM batch WHERE batch_id = 'r2'"));
        Assert.Equal(0, (await SavedAsync()).NodeCount);
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM node"));
        Assert.Empty(Sender.Sent);
    }

    [Fact]
    public async Task ABatchOfAModuleNotAssignedItsUseCase_IsRejected_AndAppliesNothing()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var refusal = $"App {ModuleOf(Excel)} is not assigned to use case {UseCase} (Test).";
        Assignments.Refused[(ModuleOf(Excel), UseCase)] = refusal;
        var processor = Processor(_graph);

        await processor.ProcessMessagesAsync([Message(Upsert("b1"), batchId: "r3"), Message(Completed("r3"))], CancellationToken.None);
        var result = Assert.Single(await processor.ProcessReadyBatchesAsync(CancellationToken.None));

        Assert.Equal(DecisionOutcome.Rejected, result.Outcome);
        Assert.Equal(refusal, Assert.Single(result.Reasons));
        Assert.Equal(BatchStatus.Rejected, (await BatchRow("r3")).Status);
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM node"));
        Assert.Empty(Sender.Sent);
    }

    [Fact]
    public async Task ASingleChangeOfAModuleNotAssignedItsUseCase_IsRejected_AnotherModuleMayChangeIt()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var refusal = $"App {ModuleOf(Excel)} is not assigned to use case {UseCase} (Test).";
        Assignments.Refused[(ModuleOf(Excel), UseCase)] = refusal;
        var processor = Processor(_graph);
        var refused = Guid.NewGuid().ToString();
        var accepted = Guid.NewGuid().ToString();

        var read = await processor.ProcessMessagesAsync(
            [Message(Upsert("b1"), eventId: refused), Message(Upsert("b2"), Instance, eventId: accepted)], CancellationToken.None);

        Assert.Equal(DecisionOutcome.Rejected, read.Results[refused].Outcome);
        Assert.Equal(refusal, Assert.Single(read.Results[refused].Reasons));
        Assert.Equal(DecisionOutcome.Accepted, read.Results[accepted].Outcome);
        Assert.Equal(["b2"], await Scalar<string[]>("SELECT array_agg(id) FROM node"));
    }

    /// <summary>What the debug API sends: module <see cref="RouterProcessor.DebugModule"/>, without topic.</summary>
    private InboxMessage DebugMessage(InboxEvent body, string? batchId = null, string? eventId = null) =>
        Message(body, RouterProcessor.DebugModule, batchId: batchId, eventId: eventId) with { Topic = null, TopicId = null };

    [Fact]
    public async Task WhatTheDebugApiSends_NeedsNoAssignment_AnotherModuleWithoutOneIsStillRejected()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        // As in Reject mode, where the client app-debug has no ACL.
        Assignments.Refused[(RouterProcessor.DebugModule, UseCase)] = $"App {RouterProcessor.DebugModule} is not assigned to use case {UseCase}.";
        var refusal = $"App {ModuleOf(Excel)} is not assigned to use case {UseCase} (Test).";
        Assignments.Refused[(ModuleOf(Excel), UseCase)] = refusal;
        var processor = Processor(_graph);
        var single = Guid.NewGuid().ToString();
        var refused = Guid.NewGuid().ToString();

        var read = await processor.ProcessMessagesAsync(
            [DebugMessage(Upsert("b1"), eventId: single), Message(Upsert("b9"), eventId: refused)], CancellationToken.None);
        await processor.ProcessMessagesAsync([DebugMessage(Upsert("b2"), batchId: "d1"), DebugMessage(Completed("d1", BatchMode.Changes))], CancellationToken.None);
        var batch = Assert.Single(await processor.ProcessReadyBatchesAsync(CancellationToken.None));

        Assert.Equal(DecisionOutcome.Accepted, read.Results[single].Outcome);
        Assert.Equal(DecisionOutcome.Rejected, read.Results[refused].Outcome);
        Assert.Equal(refusal, Assert.Single(read.Results[refused].Reasons));
        Assert.Equal(DecisionOutcome.Accepted, batch.Outcome);
        Assert.Equal(BatchStatus.Applied, (await BatchRow("d1")).Status);
        Assert.Equal(["b1", "b2"], (await Scalar<string[]>("SELECT array_agg(id) FROM node")).Order());
        Assert.DoesNotContain(Assignments.Asked, a => a.Module == RouterProcessor.DebugModule);
    }

    [Fact]
    public async Task AnInboxNamedLikeTheDebugModule_IsNotRead()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        var eventId = Guid.NewGuid().ToString();

        var read = await processor.ProcessMessagesAsync(
            [Message(Upsert("b1"), RouterProcessor.DebugModule, eventId: eventId), Message(Upsert("b2"), RouterProcessor.DebugModule, batchId: "k1")],
            CancellationToken.None);

        Assert.Empty(read.Results);
        Assert.Equal(0, read.Staged);
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM node"));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM batch"));
        Assert.Equal(2L, await Scalar<long>(
            $"SELECT next_offset FROM inbox_checkpoint WHERE topic = '{GraphTopics.Inbox(RouterProcessor.DebugModule)}'"));
    }

    [Fact]
    public async Task ARejectedBatchPastItsCopyLimit_LoadsTheGraphAgain_AsItWasBeforeTheBatch()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        processor.BatchCopyLimit = 2;
        await processor.ProcessMessagesAsync(
        [
            Message(Upsert("b1", values: Values((Name, "A"))), batchId: "r1"),
            Message(Upsert("b2", values: Values((Name, "B"))), batchId: "r1"),
            Message(Completed("r1")),
        ], CancellationToken.None);
        await processor.ProcessReadyBatchesAsync(CancellationToken.None);
        var before = (await SavedAsync()).Nodes.Select(n => GraphJson.Serialize(RouterMessages.ToState(n, "x"))).Order().ToList();

        // Three nodes changed before the rejected event: past the limit, so nothing to roll back with.
        await processor.ProcessMessagesAsync(
        [
            Message(Upsert("b1", values: Values((Name, "X"))), batchId: "r2"),
            Message(Upsert("b2", values: Values((Name, "Y"))), batchId: "r2"),
            Message(Upsert("b3"), batchId: "r2"),
            Message(Upsert("x1", Secret), batchId: "r2"),
            Message(Completed("r2")),
        ], CancellationToken.None);
        var rejected = Assert.Single(await processor.ProcessReadyBatchesAsync(CancellationToken.None));

        Assert.Equal(DecisionOutcome.Rejected, rejected.Outcome);
        Assert.False(_graph.Stale);
        Assert.Equal(0, _graph.NodeCount);
        var saved = await SavedAsync();
        Assert.Equal(before, saved.Nodes.Select(n => GraphJson.Serialize(RouterMessages.ToState(n, "x"))).Order().ToList());
        Assert.Null(saved.Node("b3"));

        await processor.ProcessMessagesAsync([Message(Upsert("b1", values: Values((Name, "Z"))), batchId: "r3"), Message(Upsert("b2", values: Values((Name, "B"))), batchId: "r3"), Message(Completed("r3"))], CancellationToken.None);
        Assert.Equal(DecisionOutcome.Accepted, Assert.Single(await processor.ProcessReadyBatchesAsync(CancellationToken.None)).Outcome);
        saved = await SavedAsync();
        Assert.Equal((2L, "Z"), (saved.Node("b1")!.Version, saved.Node("b1")!.Properties[Name].Value));
    }

    [Fact]
    public async Task ABatchWithAnEventThatCannotBeRead_IsRejected()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        var broken = Message(Upsert("b2"), batchId: "r6");

        await processor.ProcessMessagesAsync(
        [
            Message(Upsert("b1"), batchId: "r6"),
            broken with { Value = broken.Value.Replace("\"Classification\"", "\"Klasse\"") },
            Message(Completed("r6")),
        ], CancellationToken.None);
        var result = Assert.Single(await processor.ProcessReadyBatchesAsync(CancellationToken.None));

        Assert.Equal(DecisionOutcome.Rejected, result.Outcome);
        Assert.Contains("not valid", Assert.Single(result.Reasons));
        Assert.Equal(0, (await SavedAsync()).NodeCount);
    }

    [Fact]
    public async Task ABatchEventWithoutCeId_RejectsTheBatch()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        var anonymous = Message(Upsert("b2"), batchId: "r6");

        await processor.ProcessMessagesAsync(
        [
            Message(Upsert("b1"), batchId: "r6"),
            anonymous with { Headers = anonymous.Headers.Where(h => h.Key != GraphHeaders.Id).ToDictionary() },
            Message(Completed("r6")),
        ], CancellationToken.None);
        var result = Assert.Single(await processor.ProcessReadyBatchesAsync(CancellationToken.None));

        Assert.Equal(DecisionOutcome.Rejected, result.Outcome);
        Assert.Contains("without a ce_id", Assert.Single(result.Reasons));
    }

    [Fact]
    public async Task ARepeatedEventId_IsStagedOnce_WithinARead_AndAcrossReads()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        var first = Message(Upsert("b1", values: Values((Name, "A"))), batchId: "r4", eventId: "e-1");

        var read = await processor.ProcessMessagesAsync([first, first, Message(Upsert("b2"), batchId: "r4")], CancellationToken.None);
        Assert.Equal(2, read.Staged);
        // The module sends the first event again, with another body, and one new event.
        var again = await processor.ProcessMessagesAsync(
            [Message(Upsert("b1", values: Values((Name, "B"))), batchId: "r4", eventId: "e-1"), Message(Upsert("b3"), batchId: "r4"), Message(Completed("r4"))],
            CancellationToken.None);
        Assert.Equal(1, again.Staged);
        Assert.Equal((BatchStatus.Staging, 3L, (string?)BatchMode.Snapshot), await BatchRow("r4"));

        Assert.Equal(DecisionOutcome.Accepted, Assert.Single(await processor.ProcessReadyBatchesAsync(CancellationToken.None)).Outcome);
        Assert.Equal("A", (await SavedAsync()).Node("b1")!.Properties[Name].Value);
        Assert.Equal(3, (await SavedAsync()).NodeCount);
    }

    [Fact]
    public async Task AnEventAfterTheBatchCompleted_IsIgnored_AndABatchCompletedThatBreaksTheBatch_RejectsIt()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);

        await processor.ProcessMessagesAsync(
        [
            Message(Upsert("b1"), batchId: "r3"),
            Message(Completed("r3")),
            Message(Upsert("b2"), batchId: "r3"),
            Message(Upsert("b3"), batchId: "r4"),
            Message(Completed("r4"), ExcelB),
            Message(Upsert("b4"), batchId: "r5"),
            Message(Completed("r5", "Full")),
        ], CancellationToken.None);
        var results = await processor.ProcessReadyBatchesAsync(CancellationToken.None);

        Assert.Equal(3, results.Count);
        Assert.Equal((BatchStatus.Applied, 1L), ((await BatchRow("r3")).Status, (await BatchRow("r3")).Staged));
        Assert.Contains(Activity.Recent(null, DecisionOutcome.Ignored, null, 10), d => d.Reason!.Contains("completed already"));
        Assert.Contains("but the batch belongs to " + Excel, await Scalar<string>("SELECT reasons FROM batch WHERE batch_id = 'r4'"));
        Assert.Contains("Mode Full is neither", await Scalar<string>("SELECT reasons FROM batch WHERE batch_id = 'r5'"));
        Assert.Equal(["b1"], (await SavedAsync()).Nodes.Select(n => n.Id));
    }

    [Fact]
    public async Task ABatchWithoutItsBatchCompleted_StaysStaging_UntilTheInboxNoLongerHoldsItsEvents()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);

        await processor.ProcessMessagesAsync(
        [
            Message(Upsert("b1"), batchId: "r5"),
            Message(Upsert("b2"), batchId: "r6"),
            Message(Upsert("b3"), batchId: "r7"),
        ], CancellationToken.None);
        Assert.Empty(await processor.ProcessReadyBatchesAsync(CancellationToken.None));
        Assert.Equal((BatchStatus.Staging, 1L, (string?)null), await BatchRow("r5"));
        Assert.Equal(0, (await SavedAsync()).NodeCount);
        Assert.Empty(Sender.Sent);

        // r5's last event left the inbox; r6's is still there; r7 completed in time, its BatchCompleted read late.
        await Scalar<int>($"""
            UPDATE batch SET last_event_at = now() - CASE batch_id WHEN 'r6' THEN interval '6 days' ELSE interval '8 days' END
            WHERE batch_id IN ('r5', 'r6', 'r7') RETURNING 1
            """);
        await processor.ProcessMessagesAsync([Message(Completed("r7"))], CancellationToken.None);
        await Scalar<int>("UPDATE batch SET last_event_at = now() - interval '8 days' WHERE batch_id = 'r7' RETURNING 1");
        await processor.ExpireStagingAsync(CancellationToken.None);

        Assert.Equal((BatchStatus.Rejected, 1L, (string?)null), await BatchRow("r5"));
        Assert.Equal([RouterProcessor.ExpiredReason], JsonSerializer.Deserialize<string[]>(await Scalar<string>("SELECT reasons FROM batch WHERE batch_id = 'r5'")));
        Assert.Equal(["r6", "r7"], await StagedBatchesAsync());
        Assert.Equal((BatchStatus.Staging, 1L, (string?)null), await BatchRow("r6"));
        var decision = Assert.Single(Activity.Recent(null, DecisionOutcome.Rejected, null, 10));
        Assert.Equal(("r5", RouterProcessor.ExpiredReason), (decision.Key, decision.Reason));

        // A late event of r5 is ignored; r7 is applied.
        await processor.ProcessMessagesAsync([Message(Upsert("b1"), batchId: "r5")], CancellationToken.None);
        Assert.Equal(["r6", "r7"], await StagedBatchesAsync());
        Assert.Single(await processor.ProcessReadyBatchesAsync(CancellationToken.None));
        Assert.Equal(BatchStatus.Applied, (await BatchRow("r7")).Status);
    }

    [Fact]
    public async Task TheExpiry_ForgetsOldSeenChangesAndFinishedBatches_ButKeepsBatchesWhoseBatchAppliedIsOnATopic()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await processor.ProcessMessagesAsync(
        [
            Message(Upsert("b1"), eventId: "e-old"),
            Message(Upsert("b2"), eventId: "e-new"),
            Message(Upsert("b3"), batchId: "r-topic"),
            Message(Completed("r-topic")),
            Message(Upsert("b4"), batchId: "r-none"),
            Message(Completed("r-none")),
        ], CancellationToken.None);
        await processor.ProcessReadyBatchesAsync(CancellationToken.None);
        // r-topic's BatchApplied is on the use case's topic; r-none's went nowhere.
        await Scalar<int>($"UPDATE batch SET use_cases = CASE batch_id WHEN 'r-topic' THEN ARRAY['{UseCase}']::uuid[] ELSE '{{}}'::uuid[] END WHERE batch_id LIKE 'r-%' RETURNING 1");

        await Scalar<int>("UPDATE seen_event SET seen_at = now() - interval '9 days' WHERE event_id = 'e-old' RETURNING 1");
        await Scalar<int>("UPDATE seen_event SET seen_at = now() - interval '7 days' WHERE event_id = 'e-new' RETURNING 1");
        await Scalar<int>("UPDATE batch SET closed_at = now() - interval '31 days' WHERE batch_id IN ('e-old', 'r-topic', 'r-none') RETURNING 1");
        await processor.ExpireStagingAsync(CancellationToken.None);

        Assert.Equal(["e-new"], await Scalar<string[]>("SELECT array_agg(event_id) FROM seen_event"));
        Assert.Equal(["e-new", "r-topic"], await Scalar<string[]>("SELECT array_agg(batch_id ORDER BY batch_id) FROM batch"));
    }

    [Fact]
    public async Task TheExpiry_ReadsTheDatabaseAgain_OnlyOnceTheOldestRowReachesItsLimit()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var start = DateTimeOffset.UtcNow;
        var clock = new ManualClock(start - TimeSpan.FromDays(6));
        var processor = new RouterProcessor(Database, _graph, Rules, Rules, Sender, new TestAssignments(), Activity, Due,
            Microsoft.Extensions.Options.Options.Create(Options), clock, NullLogger<RouterProcessor>.Instance);
        await processor.ProcessMessagesAsync([Message(Upsert("b1"), batchId: "r1")], CancellationToken.None);

        // Six days after its last event the batch stays; it can expire in a day.
        clock.Now = start;
        await processor.ExpireStagingAsync(CancellationToken.None);
        Assert.Equal(BatchStatus.Staging, await Scalar<string>("SELECT status FROM batch WHERE batch_id = 'r1'"));

        // Before that day the expiry does not look, even at a batch that has expired meanwhile.
        await Scalar<int>("UPDATE batch SET last_event_at = last_event_at - interval '2 days' WHERE batch_id = 'r1' RETURNING 1");
        clock.Now = start + TimeSpan.FromHours(23);
        await processor.ExpireStagingAsync(CancellationToken.None);
        Assert.Equal(BatchStatus.Staging, await Scalar<string>("SELECT status FROM batch WHERE batch_id = 'r1'"));

        clock.Now = start + TimeSpan.FromDays(1) + TimeSpan.FromSeconds(1);
        await processor.ExpireStagingAsync(CancellationToken.None);
        Assert.Equal(BatchStatus.Rejected, await Scalar<string>("SELECT status FROM batch WHERE batch_id = 'r1'"));
    }

    [Fact]
    public async Task UnderSteadyTraffic_TheExpiry_LooksAtMostOncePerInterval()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var start = DateTimeOffset.UtcNow;
        var clock = new ManualClock(start);
        var processor = new RouterProcessor(Database, _graph, Rules, Rules, Sender, new TestAssignments(), Activity, Due,
            Microsoft.Extensions.Options.Options.Create(Options), clock, NullLogger<RouterProcessor>.Instance);
        // A seen change that reaches its limit in a second.
        await Scalar<int>($"INSERT INTO seen_event (module, event_id, seen_at) VALUES ('m', 'e1', now() - interval '{(RouterProcessor.SeenLimit - TimeSpan.FromSeconds(1)).TotalSeconds} seconds') RETURNING 1");
        await processor.ExpireStagingAsync(CancellationToken.None);

        clock.Now = start - RouterProcessor.StagingLimit - TimeSpan.FromDays(1);
        await processor.ProcessMessagesAsync([Message(Upsert("b1"), batchId: "r1")], CancellationToken.None);
        clock.Now = start + RouterProcessor.ExpiryInterval - TimeSpan.FromSeconds(1);
        await processor.ExpireStagingAsync(CancellationToken.None);
        Assert.Equal(BatchStatus.Staging, await Scalar<string>("SELECT status FROM batch WHERE batch_id = 'r1'"));
        Assert.Equal(1L, await Scalar<long>("SELECT count(*) FROM seen_event"));

        clock.Now = start + RouterProcessor.ExpiryInterval;
        await processor.ExpireStagingAsync(CancellationToken.None);
        Assert.Equal(BatchStatus.Rejected, await Scalar<string>("SELECT status FROM batch WHERE batch_id = 'r1'"));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM seen_event"));
    }

    [Fact]
    public async Task TheNextExpiry_IsTheOldestRowPlusItsLimit_OrNowPlusTheLimitOfAKindWithoutRows()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var now = new DateTimeOffset(2026, 11, 16, 12, 0, 0, TimeSpan.Zero);
        var (staging, seen, finished) = (TimeSpan.FromDays(7), TimeSpan.FromDays(8), TimeSpan.FromDays(30));
        await using var connection = await Database.OpenConnectionAsync(TestContext.Current.CancellationToken);

        Assert.Equal(now + staging, await BatchStore.NextExpiryAsync(connection, now, staging, seen, finished, CancellationToken.None));

        await Scalar<int>("""
            INSERT INTO seen_event (module, event_id, seen_at) VALUES ('excel', 'e1', '2026-11-10T12:00:00Z') RETURNING 1
            """);
        Assert.Equal(new DateTimeOffset(2026, 11, 18, 12, 0, 0, TimeSpan.Zero),
            await BatchStore.NextExpiryAsync(connection, now, staging, seen, finished, CancellationToken.None));
    }

    private sealed class ManualClock(DateTimeOffset now) : TimeProvider
    {
        public DateTimeOffset Now { get; set; } = now;

        public override DateTimeOffset GetUtcNow() => Now;
    }

    private async Task<List<string>> StagedBatchesAsync()
    {
        await using var command = Database.CreateCommand("SELECT DISTINCT batch_id FROM batch_event ORDER BY batch_id");
        await using var reader = await command.ExecuteReaderAsync();
        var batches = new List<string>();
        while (await reader.ReadAsync())
            batches.Add(reader.GetString(0));
        return batches;
    }

    [Fact]
    public async Task ASingleChange_IsAppliedAtOnce_AndARedeliveryOfItsModuleIsDropped()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        var eventId = Guid.NewGuid().ToString();

        var read = await processor.ProcessMessagesAsync([Message(Upsert("b1", values: Values((Name, "RIVERSIDE"))), eventId: eventId)], CancellationToken.None);
        Assert.Equal(DecisionOutcome.Accepted, read.Results[eventId].Outcome);
        Assert.Equal(eventId, GraphJson.Deserialize<NodeState>(Assert.Single(Sender.Sent).Value!)!.CausedBy);
        Assert.Equal(BatchStatus.Applied, (await BatchRow(eventId)).Status);
        Assert.Equal(1L, await Scalar<long>("SELECT version FROM node WHERE id = 'b1'"));

        var again = await processor.ProcessMessagesAsync([Message(Upsert("b1", values: Values((Name, "other"))), eventId: eventId)], CancellationToken.None);
        Assert.Empty(again.Results);
        Assert.Equal("RIVERSIDE", (await SavedAsync()).Node("b1")!.Properties[Name].Value);

        // An event id counts per module: another module may use the same.
        var other = await processor.ProcessMessagesAsync([Message(Upsert("b2"), Instance, eventId: eventId)], CancellationToken.None);
        Assert.Equal(DecisionOutcome.Accepted, other.Results[eventId].Outcome);
    }

    [Fact]
    public async Task TheEndOfAnInbox_IsSavedAsItsPosition_PastTheCommitMarker_AndOnlyWhenItDiffers()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        var inbox = GraphTopics.Inbox(ExcelModule);
        await processor.ProcessMessagesAsync([Message(Upsert("b1"))], CancellationToken.None);
        Assert.Equal(1L, await Scalar<long>("SELECT next_offset FROM inbox_checkpoint"));

        // The commit marker of the transaction lies at offset 1; the end is 2.
        await processor.SaveInboxEndsAsync([new InboxPosition(inbox, 0, 2, "topic-" + ExcelModule)], CancellationToken.None);
        Assert.Equal(2L, await Scalar<long>("SELECT next_offset FROM inbox_checkpoint"));
        var saved = await Scalar<DateTime>("SELECT updated_at FROM inbox_checkpoint");

        await processor.SaveInboxEndsAsync([new InboxPosition(inbox, 0, 2, "topic-" + ExcelModule)], CancellationToken.None);
        Assert.Equal(saved, await Scalar<DateTime>("SELECT updated_at FROM inbox_checkpoint"));

        // An inbox that only holds an aborted batch gets its first position.
        var other = GraphTopics.Inbox("ifc");
        await processor.SaveInboxEndsAsync([new InboxPosition(other, 0, 3, "topic-ifc")], CancellationToken.None);
        Assert.Equal(3L, await Scalar<long>($"SELECT next_offset FROM inbox_checkpoint WHERE topic = '{other}'"));
        Assert.Equal("topic-ifc", await Scalar<string>($"SELECT topic_id FROM inbox_checkpoint WHERE topic = '{other}'"));
    }

    [Fact]
    public async Task UnknownEventTypes_AreSkippedAndCounted()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        var known = Message(Upsert("b1"));

        await processor.ProcessMessagesAsync(
        [
            known with { Headers = Headers("NodeRestored", "e-1") },
            known with { Headers = new Dictionary<string, string>() },
        ], CancellationToken.None);

        Assert.Equal(2, Activity.SkippedUnknown);
        Assert.Equal(0, (await SavedAsync()).NodeCount);
        Assert.Empty(Sender.Sent);
        Assert.Equal(1L, await Scalar<long>("SELECT next_offset FROM inbox_checkpoint"));
    }

    private sealed class WarningLog : ILogger<RouterProcessor>
    {
        public List<string> Warnings { get; } = [];
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel == LogLevel.Warning)
                Warnings.Add(formatter(state, exception));
        }
    }

    [Fact]
    public async Task SkippedMessages_AreLoggedWithTheirPosition_AFewPerRead()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var log = new WarningLog();
        var processor = Processor(_graph, log);
        var known = Message(Upsert("b1"));
        var withoutNode = Message(Upsert("b2"));

        await processor.ProcessMessagesAsync(
        [
            known with { Headers = new Dictionary<string, string>() },
            known with { Offset = 101, Value = "{ not json" },
            withoutNode with { Offset = 102, Value = withoutNode.Value.Replace("\"b2\"", "null") },
        ], CancellationToken.None);

        Assert.Equal(1, Activity.SkippedUnknown);
        Assert.Equal(2, Activity.SkippedUnreadable);
        Assert.Equal(3, log.Warnings.Count);
        Assert.Contains(log.Warnings, w => w.Contains($"{known.Topic} [0] @{known.Offset}") && w.Contains("No ce_type header"));
        Assert.Contains(log.Warnings, w => w.Contains("@101") && w.Contains("not valid"));
        Assert.Contains(log.Warnings, w => w.Contains("@102") && w.Contains("NodeId"));

        log.Warnings.Clear();
        await processor.ProcessMessagesAsync(
            Enumerable.Range(0, 25).Select(i => known with { Offset = 200 + i, Value = "[]" }).ToList(), CancellationToken.None);
        Assert.Equal(11, log.Warnings.Count);
        Assert.Contains("Skipped 15 more inbox messages of this read (25 in all)", log.Warnings[^1]);
    }

    [Fact]
    public async Task ASingleChangeThatCannotBeRead_IsRejected_AndEchoesItsNode()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await processor.ProcessMessagesAsync([Message(Upsert("b1"))], CancellationToken.None);
        Sender.Sent.Clear();
        var message = Message(Upsert("b1"), eventId: "e-broken");

        var read = await processor.ProcessMessagesAsync([message with { Value = message.Value.Replace("\"Classification\"", "\"Klasse\"") }], CancellationToken.None);

        var result = read.Results["e-broken"];
        Assert.Equal(DecisionOutcome.Rejected, result.Outcome);
        Assert.Contains("not valid", Assert.Single(result.Reasons));
        Assert.Equal(BatchStatus.Rejected, (await BatchRow("e-broken")).Status);
        Assert.Equal("e-broken", GraphJson.Deserialize<NodeState>(Assert.Single(Sender.Sent).Value!)!.CausedBy);
    }

    [Fact]
    public async Task IdsTheDatabaseCannotKeep_AreRejected_WithoutStoppingTheRead()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        var tooLong = new string('x', GraphChange.MaxIdBytes + 1);
        var batchEvent = Message(Upsert("b3"), batchId: "r-bad");

        var read = await processor.ProcessMessagesAsync(
        [
            Message(Upsert("b\u0000null"), eventId: "e-null"),
            Message(Upsert(tooLong), eventId: "e-long"),
            Message(Relation("b1", "s\u001e1"), eventId: "e-separator"),
            Message(Upsert("b1"), actor: "sub\u0000", eventId: "e-actor"),
            Message(Upsert("b2"), eventId: "e\u0000id"),
            batchEvent with { Headers = Headers(GraphEventTypes.NodeUpserted, "e\u0000staged") },
            Message(Upsert("b4"), "app-excelimport/a\u001fb", batchId: "r-bad"),
            Message(Completed("r-bad")),
            Message(Upsert("b5"), eventId: "e-good"),
        ], CancellationToken.None);
        var batch = Assert.Single(await processor.ProcessReadyBatchesAsync(CancellationToken.None));

        Assert.Contains("NodeId or Subject of NodeUpserted e-null contains the control character U+0000", Assert.Single(read.Results["e-null"].Reasons));
        Assert.Contains($"longer than {GraphChange.MaxIdBytes} bytes", Assert.Single(read.Results["e-long"].Reasons));
        Assert.Contains("Object of RelationUpserted e-separator contains the control character U+001E", Assert.Single(read.Results["e-separator"].Reasons));
        Assert.Contains("Actor of NodeUpserted e-actor", Assert.Single(read.Results["e-actor"].Reasons));
        Assert.Equal(DecisionOutcome.Accepted, read.Results["e-good"].Outcome);
        Assert.Equal(DecisionOutcome.Rejected, batch.Outcome);
        Assert.Contains(batch.Reasons, r => r.Contains("The ce_id of NodeUpserted contains the control character U+0000"));
        Assert.Contains(batch.Reasons, r => r.Contains("The Source of NodeUpserted") && r.Contains("U+001F"));
        Assert.Equal(["b5"], (await SavedAsync()).Nodes.Select(n => n.Id));
        Assert.Equal(9L, await Scalar<long>($"SELECT next_offset FROM inbox_checkpoint WHERE topic = '{GraphTopics.Inbox(ExcelModule)}'"));
    }

    [Fact]
    public async Task AMessageOverTheSizeLimit_IsRejected_AndItsBodyIsNeverStaged()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        var large = new string('ä', GraphJson.MaxMessageBytes / 2);

        var read = await processor.ProcessMessagesAsync(
        [
            Message(Upsert("b1", values: Values((Name, large))), eventId: "e-large"),
            Message(Upsert("b2", values: Values((Name, large))), batchId: "r-large"),
        ], CancellationToken.None);
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM batch_event WHERE length(body) > 1000"));
        await processor.ProcessMessagesAsync([Message(Completed("r-large"))], CancellationToken.None);
        var batch = Assert.Single(await processor.ProcessReadyBatchesAsync(CancellationToken.None));

        Assert.Contains($"larger than {GraphJson.MaxMessageBytes} bytes", Assert.Single(read.Results["e-large"].Reasons));
        Assert.Equal(DecisionOutcome.Rejected, batch.Outcome);
        Assert.Contains($"larger than {GraphJson.MaxMessageBytes} bytes", Assert.Single(batch.Reasons));
        Assert.Equal(0, (await SavedAsync()).NodeCount);
    }

    [Fact]
    public async Task AUseCaseIdThatIsNoGuid_IsAnUnknownUseCase_ForASingleChangeAndABatch()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        static InboxMessage Foreign(InboxMessage message) => message with { Value = message.Value.Replace(UseCase.ToString(), "uc-1") };

        var read = await processor.ProcessMessagesAsync([Foreign(Message(Upsert("b1"), eventId: "e-foreign"))], CancellationToken.None);
        await processor.ProcessMessagesAsync(
            [Foreign(Message(Upsert("b2"), batchId: "r-foreign")), Foreign(Message(Completed("r-foreign")))], CancellationToken.None);
        var batch = Assert.Single(await processor.ProcessReadyBatchesAsync(CancellationToken.None));

        var single = read.Results["e-foreign"];
        Assert.Equal(DecisionOutcome.Rejected, single.Outcome);
        Assert.StartsWith("Use case uc-1 does not exist", Assert.Single(single.Reasons));
        Assert.Equal(DecisionOutcome.Rejected, batch.Outcome);
        Assert.Contains(batch.Reasons, r => r.Contains("Use case uc-1 does not exist"));
        Assert.Equal(Guid.Empty, await Scalar<Guid>("SELECT use_case_id FROM batch WHERE batch_id = 'r-foreign'"));
        Assert.Equal(0, (await SavedAsync()).NodeCount);
        Assert.Empty(Sender.Sent);
    }

    [Fact]
    public async Task AFailedSend_LeavesTheOutbox_WhichIsSentBeforeAnythingNew()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);

        Sender.FailNext = true;
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            processor.ProcessMessagesAsync([Message(Upsert("b1"))], CancellationToken.None));
        Assert.Equal(1L, await Scalar<long>("SELECT count(*) FROM outbox"));
        Assert.Empty(Sender.Sent);

        await processor.ProcessMessagesAsync([Message(Upsert("b1", values: Values((Name, "A"))))], CancellationToken.None);
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM outbox"));
        var versions = Sender.Of(GraphEventTypes.NodeUpserted).Select(m => GraphJson.Deserialize<NodeState>(m.Value!)!.Version);
        Assert.Equal([1L, 2L], versions);
    }

    [Fact]
    public async Task TheGraph_ReadsBackAsSaved_WithItsOpenConflicts()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        // Applied in memory as the router does, then saved and read back as a step reads it.
        var engine = new ChangeEngine(_graph, Rules, TimeProvider.System);
        foreach (var message in new[]
        {
            Message(Upsert("b1", values: Values((Name, "A"), (Hoehe, "12")))),
            Message(Upsert("s1", Storey, Values((Name, "EG")))),
            Message(Relation("b1", "s1")),
            Message(Upsert("s2", Storey)),
            Message(Relation("b1", "s2")),
            Message(Unrelation("b1", "s2")),
            Message(Upsert("b1", values: Values((Hoehe, "14"), (Baujahr, null))), Instance, basedOn: 3, actor: "sub-bob"),
            // Opens a conflict on Hoehe, which the next change supersedes.
            Message(Upsert("b1", values: Values((Name, "X"), (Hoehe, "13")))),
            Message(Upsert("b1", values: Values((Hoehe, "15"))), Instance, basedOn: 6),
            // A stale change: an open conflict on Name.
            Message(Upsert("b1", values: Values((Name, "Y"))), Instance, basedOn: 5),
            // A stale archive: an open archive conflict.
            Message(Upsert("b1", status: NodeStatus.Archived), Instance, basedOn: 5),
            Message(Delete("s2")),
            // Removed by hand while Excel still asserts it.
            Message(Relation("b1", "s1", NodeStatus.Archived), Instance),
        })
        {
            Assert.True(GraphChange.TryParse(message.Module, message.EventType, message.EventId, message.Value, out var change, out var error), error);
            engine.Process(new UnitInfo(change.Module, null, change.EventId, change.Source, change.UseCase, change.Actor), [change]);
        }
        Assert.Equal(2, _graph.OpenConflictCount);
        Assert.Equal(3, _graph.Conflicts.Count());
        await using (var connection = await Database.OpenConnectionAsync(TestContext.Current.CancellationToken))
        await using (var transaction = await connection.BeginTransactionAsync(TestContext.Current.CancellationToken))
        {
            await GraphPersistence.SaveChangesAsync(connection, transaction, 60, _graph, _graph.TakeChanges(), _ => { }, CancellationToken.None);
            await transaction.CommitAsync(TestContext.Current.CancellationToken);
        }

        var loaded = await SavedAsync();

        Assert.Equal(_graph.NodeCount, loaded.NodeCount);
        foreach (var node in _graph.Nodes)
        {
            Assert.Equal(
                GraphJson.Serialize(RouterMessages.ToState(node, "x")),
                GraphJson.Serialize(RouterMessages.ToState(loaded.Node(node.Id)!, "x")));
            Assert.Equal(node.Existence, loaded.Node(node.Id)!.Existence);
            Assert.Equal(
                GraphJson.Serialize(node.Properties.ToDictionary(p => p.Key, p => p.Value.Contributions)),
                GraphJson.Serialize(loaded.Node(node.Id)!.Properties.ToDictionary(p => p.Key, p => p.Value.Contributions)));
        }
        Assert.Equal(
            _graph.Relations.Select(r => (r.Key.Key, r.Version, string.Join(",", r.Sources), r.Removed)).Order(),
            loaded.Relations.Select(r => (r.Key.Key, r.Version, string.Join(",", r.Sources), r.Removed)).Order());
        Assert.Equal(Instance, loaded.Relation(new RelationKey("b1", HasStorey, "s1"))!.Removed!.By);
        // Only the open conflicts are loaded; the ids go on after the highest one ever given.
        Assert.Equal(
            _graph.Conflicts.Where(c => c.Status == ConflictStatus.Open).Select(ConflictJson.Serialize).Order(),
            loaded.Conflicts.Select(ConflictJson.Serialize).Order());
        Assert.Equal(GraphStore.ConflictPrefix + "4", loaded.NextConflictId());
        Assert.Equal(1L, await Scalar<long>($"SELECT count(*) FROM conflict WHERE kind = '{ConflictKind.Archive}' AND status = 'open'"));
        Assert.Equal(1L, await Scalar<long>($"SELECT count(*) FROM conflict WHERE status = '{ConflictStatus.Superseded}'"));
    }

    [Fact]
    public async Task ARelationRemovedFromTheInstanceInbox_IsTombstoned_AndStaysRemovedAcrossAReimport()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await processor.ProcessMessagesAsync(
        [
            Message(Upsert("b1"), batchId: "r1"),
            Message(Upsert("s1", Storey), batchId: "r1"),
            Message(Relation("b1", "s1"), batchId: "r1"),
            Message(Completed("r1")),
        ], CancellationToken.None);
        await processor.ProcessReadyBatchesAsync(CancellationToken.None);
        Sender.Sent.Clear();

        await processor.ProcessMessagesAsync([Message(Relation("b1", "s1", NodeStatus.Archived), Instance, basedOn: 2, eventId: "e-remove")], CancellationToken.None);

        var key = GraphKeys.Relation("b1", HasStorey, "s1");
        var tombstone = Assert.Single(Sender.Sent, m => m.Key == key);
        Assert.Equal((GraphEventTypes.RelationDeleted, (string?)null), (tombstone.EventType, tombstone.Value));
        Assert.Equal("e-remove", GraphJson.Deserialize<NodeState>(Assert.Single(Sender.Sent, m => m.Key == GraphKeys.Node("b1")).Value!)!.CausedBy);
        Assert.Equal((Instance, Excel), (await Scalar<string>("SELECT removed_by FROM relation"), await Scalar<string>("SELECT array_to_string(sources, ',') FROM relation")));

        // The same import again: the relation stays removed, nothing goes out for it.
        Sender.Sent.Clear();
        await processor.ProcessMessagesAsync(
        [
            Message(Upsert("b1"), batchId: "r2"),
            Message(Upsert("s1", Storey), batchId: "r2"),
            Message(Relation("b1", "s1"), batchId: "r2"),
            Message(Completed("r2")),
        ], CancellationToken.None);
        await processor.ProcessReadyBatchesAsync(CancellationToken.None);
        Assert.DoesNotContain(Sender.Sent, m => m.Key == key);
        Assert.False((await SavedAsync()).Relation(new RelationKey("b1", HasStorey, "s1"))!.Exists);
    }

    [Fact]
    public async Task ANodeDeletedByItsLastSource_LosesItsRowsAndThoseOfItsRelations_AndARedeliveryCreatesItAnew()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await processor.ProcessMessagesAsync(
        [
            Message(Upsert("b1", values: Values((Name, "A"))), batchId: "r1"),
            Message(Upsert("s1", Storey), batchId: "r1"),
            Message(Relation("b1", "s1"), batchId: "r1"),
            Message(Upsert("b2"), batchId: "r1"),
            Message(Relation("b2", "b1"), batchId: "r1"),
            Message(Completed("r1")),
        ], CancellationToken.None);
        await processor.ProcessReadyBatchesAsync(CancellationToken.None);
        Sender.Sent.Clear();

        var read = await processor.ProcessMessagesAsync([Message(Delete("b1"), eventId: "e-delete")], CancellationToken.None);

        Assert.Equal(DecisionOutcome.Accepted, read.Results["e-delete"].Outcome);
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM node WHERE id = 'b1'"));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM relation"));
        Assert.Equal(3L, await Scalar<long>("SELECT version FROM node WHERE id = 'b2'"));
        Assert.Equal(
            [GraphEventTypes.RelationDeleted, GraphEventTypes.RelationDeleted, GraphEventTypes.NodeDeleted, GraphEventTypes.NodeUpserted],
            Sender.Sent.Select(m => m.EventType));
        Assert.Equal(
            [GraphKeys.Relation("b1", HasStorey, "s1"), GraphKeys.Relation("b2", HasStorey, "b1"), GraphKeys.Node("b1"), GraphKeys.Node("b2")],
            Sender.Sent.Select(m => m.Key));
        Assert.All(Sender.Sent.Take(3), m => Assert.Equal(((string?)null, "e-delete"), (m.Value, m.CausedBy)));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM outbox"));

        await processor.ProcessMessagesAsync([Message(Upsert("b1", Storey), ExcelB)], CancellationToken.None);
        Assert.Equal((Storey, 1L), (await Scalar<string>("SELECT classification FROM node WHERE id = 'b1'"), await Scalar<long>("SELECT version FROM node WHERE id = 'b1'")));
        var saved = (await SavedAsync()).Node("b1")!;
        Assert.Equal([ExcelB], saved.Existence.Keys);
        Assert.Empty(saved.Properties);
    }

    [Fact]
    public async Task ASnapshotBatch_DeletesTheNodesItLeavesOutThatNoOtherSourceKnows_WithTheRelationsOfOtherSourcesToThem()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await processor.ProcessMessagesAsync(
        [
            Message(Upsert("b1"), batchId: "r1"),
            Message(Upsert("s1", Storey), batchId: "r1"),
            Message(Relation("b1", "s1"), batchId: "r1"),
            Message(Completed("r1")),
            // Another source relates its own node to s1: the router loads that relation only to delete it.
            Message(Upsert("b3"), ExcelB),
            Message(Relation("b3", "s1"), ExcelB),
        ], CancellationToken.None);
        await processor.ProcessReadyBatchesAsync(CancellationToken.None);
        Sender.Sent.Clear();

        await processor.ProcessMessagesAsync([Message(Upsert("b1"), batchId: "r2"), Message(Completed("r2"))], CancellationToken.None);
        var result = Assert.Single(await processor.ProcessReadyBatchesAsync(CancellationToken.None));

        Assert.Equal((DecisionOutcome.Accepted, 3, 2), (result.Outcome, result.Nodes, result.Relations));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM node WHERE id = 's1'"));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM relation"));
        Assert.Equal((3L, 3L), (await Scalar<long>("SELECT version FROM node WHERE id = 'b1'"), await Scalar<long>("SELECT version FROM node WHERE id = 'b3'")));
        Assert.Equal(
            [GraphKeys.Relation("b1", HasStorey, "s1"), GraphKeys.Relation("b3", HasStorey, "s1")],
            Sender.Sent.Take(2).Select(m => m.Key).Order(StringComparer.Ordinal));
        Assert.All(Sender.Sent.Take(2), m => Assert.Equal(GraphEventTypes.RelationDeleted, m.EventType));
        Assert.Equal((GraphEventTypes.NodeDeleted, GraphKeys.Node("s1")), (Sender.Sent[2].EventType, Sender.Sent[2].Key));
        Assert.Equal(
            [GraphKeys.Batch("r2"), GraphKeys.Node("b1"), GraphKeys.Node("b3")],
            Sender.Sent.Skip(3).Select(m => m.Key).Order(StringComparer.Ordinal));
    }

    [Fact]
    public async Task AConflictDecidedInTheRouterUi_IsAChangeOfTheRouter_PublishedLikeAnyOther()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        const string admin = "sub-admin";
        var processor = Processor(_graph);
        await processor.ProcessMessagesAsync(
        [
            Message(Upsert("b1", values: Values((Name, "A"), (Hoehe, "12")))),
            Message(Upsert("b1", values: Values((Name, "B"), (Hoehe, "14"))), Instance, basedOn: 1),
            Message(Upsert("b1", values: Values((Name, "C"), (Hoehe, "13"))), eventId: "e-import"),
        ], CancellationToken.None);
        var conflicts = (await SavedAsync()).Conflicts.ToList();
        var name = conflicts.Single(c => c.Property == Name).Id;
        var hoehe = conflicts.Single(c => c.Property == Hoehe).Id;
        Assert.Equal(2L, await Scalar<long>("SELECT count(*) FROM conflict WHERE caused_by = 'e-import'"));
        Sender.Sent.Clear();

        // The sender's side: the value changes as the sender's and goes out as a change of the router, by the admin.
        Assert.Empty(await processor.ResolveAsync(hoehe, "other", null, admin, "Ada Admin", CancellationToken.None));
        var resolved = ConflictJson.Deserialize(await Scalar<string>($"SELECT body FROM conflict WHERE id = '{hoehe}'"))!;
        Assert.Equal((ConflictStatus.Resolved, admin, "Ada Admin"), (resolved.Status, resolved.ClosedBy, resolved.ClosedByName));
        var saved = (await SavedAsync()).Node("b1")!;
        Assert.Equal(("13", Excel, admin, 3L),
            (saved.Properties[Hoehe].Value, saved.Properties[Hoehe].SetBy!.Source, saved.Properties[Hoehe].SetBy!.Actor, saved.Version));
        var decision = await Scalar<string>($"SELECT batch_id FROM batch WHERE module = '{RouterProcessor.DecisionModule}' AND actor = '{admin}'");
        var sent = Assert.Single(Sender.Sent);
        var state = GraphJson.Deserialize<NodeState>(sent.Value!)!;
        Assert.Equal((GraphTopics.Current(UseCase), 3L, "13", decision), (sent.Topic, state.Version, state.Values[Hoehe], state.CausedBy));
        Sender.Sent.Clear();

        // What is in effect: nothing changes, the sender's use case gets the node's state again.
        Assert.Empty(await processor.ResolveAsync(name, "current", null, admin, null, CancellationToken.None));
        Assert.Equal(("B", 3L), ((await SavedAsync()).Node("b1")!.Properties[Name].Value, (await SavedAsync()).Node("b1")!.Version));
        var echo = GraphJson.Deserialize<NodeState>(Assert.Single(Sender.Sent).Value!)!;
        Assert.Equal((3L, "B"), (echo.Version, echo.Values[Name]));
        Assert.Equal(admin, ConflictJson.Deserialize(await Scalar<string>($"SELECT body FROM conflict WHERE id = '{name}'"))!.ClosedBy);

        Assert.Contains("not open", Assert.Single(await processor.ResolveAsync(name, "value", "D", admin, null, CancellationToken.None)));
        Assert.Equal(0L, await Scalar<long>($"SELECT count(*) FROM conflict WHERE status = '{ConflictStatus.Open}'"));
    }
}
