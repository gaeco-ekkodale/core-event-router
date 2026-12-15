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
using Microsoft.Extensions.DependencyInjection;
using Gaeco.Graph.Contracts;
using static Gaeco.Graph.Projection.Tests.TestEvents;

namespace Gaeco.Graph.Projection.Tests;

/// <summary>Batches, reading anew, removals and the checkpoint as the reader runs them, on PostgreSQL without Kafka.</summary>
public sealed class GraphProjectorTests(Containers containers) : IAsyncLifetime
{
    private static readonly string Topic = GraphTopics.Current(UseCase1);
    private const int BlockSize = GraphProjector<SampleDbContext>.BlockSize;

    private DbProjection _projection = null!;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private HandlerLog Log => _projection.Log;

    public async ValueTask InitializeAsync() => _projection = await DbProjection.CreateAsync(containers);

    public async ValueTask DisposeAsync()
    {
        if (_projection is not null)
            await _projection.DisposeAsync();
    }

    [Theory]
    [InlineData(QueryTrackingBehavior.TrackAll)]
    [InlineData(QueryTrackingBehavior.NoTracking)]
    public async Task Batch_UpsertsAndTombstones_AreSavedWithThePosition_TheLastMessagePerKeyCounts(QueryTrackingBehavior tracking)
    {
        await _projection.DisposeAsync();
        _projection = await DbProjection.CreateAsync(containers, tracking);
        await ReadingAsync();

        await ApplyBatchAsync(4, Node("a"), Node("b"), Node("c"), Relation("a", "b"));
        await ApplyBatchAsync(17,
            // Not stored before the batch: upserted and deleted again.
            Node("x"), DeleteNode("x"), Relation("b", "a"), DeleteRelation("b", "a"),
            // Stored: deleted and the same state again.
            DeleteNode("a"), Node("a"), DeleteRelation("a", "b"), Relation("a", "b"),
            // Not stored: a tombstone alone.
            DeleteNode("ghost"),
            // Changed twice: one change.
            Node("b", version: 2), Node("b", version: 3),
            // Stored: changed and then deleted.
            Node("c", version: 2), DeleteNode("c"));

        Assert.Equal(17L, await PositionAsync());
        Assert.Equal([("a", 1L), ("b", 3L)], (await NodesAsync()).Select(n => (n.NodeId, n.Version)));
        Assert.Equal(["a>b"], (await RelationsAsync()).Select(r => Key(r)));
        var last = Log.Batches[^1];
        Assert.Equal([new NodeUpsertedChange { NodeId = "b" }], last.UpsertedNodes);
        Assert.Equal([new NodeDeletedChange { NodeId = "c" }], last.DeletedNodes);
        Assert.Empty(last.UpsertedRelations);
        Assert.Empty(last.DeletedRelations);
        Assert.Equal(UseCase1, last.UseCaseId);
        Assert.Equal(6, (await _projection.RowsAsync<HandledEvent>()).Count);
    }

    [Fact]
    public async Task HookLists_AreInMessageOrder_OneCallPerBatch_NoCallWithoutChanges()
    {
        await ReadingAsync();
        await ApplyBatchAsync(4, Node("m"), Node("a"), Relation("m", "a"), Relation("a", "m"));
        Log.Clear();

        await ApplyBatchAsync(12, Node("z"), DeleteNode("m"), Relation("z", "a"), Node("b"), DeleteRelation("a", "m"), Node("a", version: 2),
            Relation("b", "z"), DeleteRelation("m", "a"));

        var changes = Assert.Single(Log.Batches);
        Assert.Equal([("z", true), ("b", true), ("a", false)], changes.UpsertedNodes.Select(c => (c.NodeId, c.IsNew)));
        Assert.Equal(["m"], changes.DeletedNodes.Select(c => c.NodeId));
        Assert.Equal([("z>a", true), ("b>z", true)], changes.UpsertedRelations.Select(c => (Key(c), c.IsNew)));
        Assert.Equal(["a>m", "m>a"], changes.DeletedRelations.Select(c => Key(c)));

        // Nothing changed: no call, but the position moves.
        await ApplyBatchAsync(14, Node("a", version: 2), DeleteNode("ghost"));
        Assert.Single(Log.Batches);
        Assert.Equal(14L, await PositionAsync());
    }

    [Fact]
    public async Task Batch_HandlerQueriesTheProjectionAsTheBatchLeavesIt_AndItsChangesCommitWithIt()
    {
        await ReadingAsync();
        await ApplyBatchAsync(1, Node("a"));
        List<string> seen = [];
        Log.OnCall = async (db, _) => seen = await db.Set<ProjectedNode>().Select(n => n.NodeId).OrderBy(id => id).ToListAsync(Ct);

        await ApplyBatchAsync(3, DeleteNode("a"), Node("b"));

        Assert.Equal(["b"], seen);
        Assert.Equal(["NodeUpserted", "NodeUpserted", "NodeDeleted"], (await _projection.RowsAsync<HandledEvent>()).OrderBy(h => h.Id).Select(h => h.Hook));
    }

    [Fact]
    public async Task Batch_HandlerFails_RollsBackTheBatchAndThePosition()
    {
        await ReadingAsync();
        Log.FailuresLeft = 1;

        await Assert.ThrowsAsync<InvalidOperationException>(() => ApplyBatchAsync(1, Node("a")));

        Assert.Empty(await NodesAsync());
        Assert.Empty(await _projection.RowsAsync<HandledEvent>());
        Assert.Equal(0L, await PositionAsync());
    }

    [Fact]
    public async Task Batch_HookThrowsATransientException_ReachesTheCallerWrapped()
    {
        await ReadingAsync();
        Log.OnCall = (_, _) => throw new TimeoutException("Simulated timeout.");

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => ApplyBatchAsync(1, Node("a")));

        Assert.IsType<TimeoutException>(ex.GetBaseException());
        Assert.Empty(await NodesAsync());
        Assert.Empty(await _projection.RowsAsync<HandledEvent>());
        Assert.Equal(0L, await PositionAsync());
    }

    [Fact]
    public async Task Batch_HookThrowsATransientException_WithRetryOnFailure_TheWholeBatchIsRetried()
    {
        await _projection.DisposeAsync();
        _projection = await DbProjection.CreateAsync(containers, retryOnFailure: true);
        await ReadingAsync();
        var calls = 0;
        Log.OnCall = (_, _) => ++calls == 1 ? throw new TimeoutException("Simulated timeout.") : Task.CompletedTask;

        await ApplyBatchAsync(1, Node("a"));

        Assert.Equal(2, calls);
        Assert.Equal(["a"], (await NodesAsync()).Select(n => n.NodeId));
        Assert.Equal(["a"], (await _projection.RowsAsync<HandledEvent>()).Select(h => h.Key));
        Assert.Equal(1L, await PositionAsync());
    }

    [Fact]
    public async Task Batch_WithoutCheckpoint_FailsAndWritesNothing()
    {
        await Assert.ThrowsAsync<CheckpointConflictException>(() =>
            _projection.ProjectorAsync(p => p.ApplyAsync([Batch(0, 1, Node("a"))], Ct)));

        Assert.Empty(await NodesAsync());
    }

    [Fact]
    public async Task TwoReaders_OnOneDatabase_SecondFailsCleanly_NoDoubleHooks()
    {
        await ReadingAsync();

        // Both readers read the checkpoint at 0 and the same messages.
        await _projection.ProjectorAsync(p => p.ApplyAsync([Batch(0, 2, Node("a"))], Ct));
        await Assert.ThrowsAsync<CheckpointConflictException>(() =>
            _projection.ProjectorAsync(p => p.ApplyAsync([Batch(0, 2, Node("a"), Node("b"))], Ct)));
        await Assert.ThrowsAsync<CheckpointConflictException>(() =>
            _projection.ProjectorAsync(p => p.SavePositionAsync(Topic, 0, 3, Ct)));

        Assert.Equal(["a"], (await NodesAsync()).Select(n => n.NodeId));
        Assert.Equal(["a"], (await _projection.RowsAsync<HandledEvent>()).Select(h => h.Key));
        Assert.Equal(2L, await PositionAsync());
    }

    [Fact]
    public async Task UnchangedRow_IsNotWritten_AndRaisesNoHook()
    {
        await ReadingAsync();
        await ApplyBatchAsync(2, Node("a"), Relation("a", "b"));
        var written = await UpdatedAtAsync();
        var versions = await RowVersionsAsync();
        Log.Clear();

        await ApplyBatchAsync(5, Node("a"), Relation("a", "b"));

        Assert.Empty(Log.Batches);
        Assert.Equal(written, await UpdatedAtAsync());
        Assert.Equal(versions, await RowVersionsAsync());
    }

    [Fact]
    public async Task Rebuild_KeepsTheRows_TellsOnlyTheNetChange_AndAtTheEndDeletesWhatTheTopicNoLongerHolds()
    {
        await ReadingAsync();
        await ApplyBatchAsync(6, Node("b"), Node("a"), Node("c"), Relation("a", "b"), Relation("a", "c"), Applied("b1"));
        Log.Clear();

        await StartRebuildAsync(3);

        Assert.Empty(Log.Batches);
        Assert.Equal(["a", "b", "c"], (await NodesAsync()).Select(n => n.NodeId));
        var checkpoint = Assert.Single(await _projection.RowsAsync<GraphCheckpoint>());
        Assert.Equal((3L, true), (checkpoint.NextOffset, checkpoint.Rebuilding));

        // a and a>b unchanged, b changed, d new; c, a>c and b1 are no longer on the topic.
        await ApplyBatchAsync(9, Node("a"), Node("b", version: 2), Node("d"), Relation("a", "b"), Applied("b2"));

        Assert.Equal([("b", false), ("d", true)], Log.UpsertedNodes);
        Assert.Empty(Log.UpsertedRelations);
        Assert.Empty(Log.DeletedNodes);
        Log.Clear();

        Assert.True(await FinishRebuildAsync(9, topicEmpty: false));

        Assert.Equal(["c"], Log.DeletedNodes);
        Assert.Equal(["a>c"], Log.DeletedRelations);
        Assert.Empty(Log.UpsertedNodes);
        Assert.Equal(["a", "b", "d"], (await NodesAsync()).Select(n => n.NodeId));
        Assert.Equal(["b2"], (await BatchesAsync()).Select(b => b.BatchId));
        checkpoint = Assert.Single(await _projection.RowsAsync<GraphCheckpoint>());
        Assert.Equal((9L, false), (checkpoint.NextOffset, checkpoint.Rebuilding));
    }

    [Fact]
    public async Task Rebuild_ATombstoneInTheHistory_DeletesNothing_TheEndDeletesWhatNoLaterMessageBroughtBack()
    {
        await ReadingAsync();
        await ApplyBatchAsync(2, Node("a"), Node("b"), Relation("a", "b"), Applied("b1"));
        await StartRebuildAsync(0);
        Log.Clear();

        // The uncompacted history: deleted, then a comes back.
        await ApplyBatchAsync(1, DeleteNode("a"), DeleteNode("b"), DeleteRelation("a", "b"), Node("c"), DeleteNode("c"));
        Assert.Empty(Log.Batches);
        Assert.Equal(["a", "b"], (await NodesAsync()).Select(n => n.NodeId));
        await ApplyBatchAsync(2, Node("a"));
        Assert.Empty(Log.Batches);

        Assert.True(await FinishRebuildAsync(2, topicEmpty: false));

        Assert.Equal(["b"], Log.DeletedNodes);
        Assert.Equal(["a>b"], Log.DeletedRelations);
        Assert.Empty(Log.UpsertedNodes);
        Assert.Equal(["a"], (await NodesAsync()).Select(n => n.NodeId));
        Assert.Empty(await BatchesAsync());
    }

    [Fact]
    public async Task Rebuild_WithoutCheckpoint_CreatesItAtTheStart()
    {
        await StartRebuildAsync(5);

        var checkpoint = Assert.Single(await _projection.RowsAsync<GraphCheckpoint>());
        Assert.Equal((5L, true, 1L), (checkpoint.NextOffset, checkpoint.Rebuilding, checkpoint.Generation));
        Assert.Empty(Log.Batches);
    }

    [Fact]
    public async Task Rebuild_OfAnEmptyTopic_KeepsTheRows_UntilTheTopicHoldsMessages()
    {
        await ReadingAsync();
        await ApplyBatchAsync(2, Node("a"), Relation("a", "b"));
        await StartRebuildAsync(5);
        Log.Clear();

        Assert.False(await FinishRebuildAsync(5, topicEmpty: true));

        Assert.Empty(Log.Batches);
        Assert.Equal(["a"], (await NodesAsync()).Select(n => n.NodeId));
        Assert.True(Assert.Single(await _projection.RowsAsync<GraphCheckpoint>()).Rebuilding);

        await ApplyBatchAsync(6, Node("b"));
        Assert.True(await FinishRebuildAsync(6, topicEmpty: false));

        Assert.Equal(["a"], Log.DeletedNodes);
        Assert.Equal(["a>b"], Log.DeletedRelations);
        Assert.Equal(["b"], (await NodesAsync()).Select(n => n.NodeId));
    }

    [Fact]
    public async Task Rebuild_WithoutAMessage_KeepsBatchOnlyRows_AndRowsOfTheNewGenerationCountAsRead()
    {
        await ReadingAsync();
        await ApplyBatchAsync(2, Applied("b1"));
        await StartRebuildAsync(5);

        Assert.False(await FinishRebuildAsync(5, topicEmpty: true));
        Assert.Equal(["b1"], (await _projection.RowsAsync<ProjectedBatch>()).Select(b => b.BatchId));

        // Rows of the new generation, written before a restart, count as a message read.
        await ApplyBatchAsync(6, Applied("b2"));
        Assert.True(await FinishRebuildAsync(6, topicEmpty: true));
        Assert.Equal(["b2"], (await _projection.RowsAsync<ProjectedBatch>()).Select(b => b.BatchId));
    }

    [Fact]
    public async Task FinishRebuild_InBlocks_AHandlerFailingInALaterBlock_TheNextRunDeletesTheRest_WithoutRepeatingAChange()
    {
        var gone = Ids(BlockSize + 2);
        await ReadingAsync();
        await ApplyBatchAsync(5, [.. gone.Select(id => Node(id)), Relation(gone[0], gone[1])]);
        await StartRebuildAsync(5);
        Log.Clear();
        Log.FailWhen = c => c is NodeDeletedChange { NodeId: var id } && id == gone[^1];

        await Assert.ThrowsAsync<InvalidOperationException>(() => FinishRebuildAsync(5, topicEmpty: false));

        // The first block is reported and committed; the rebuild is not finished.
        Assert.Equal([BlockSize], Log.Batches.Select(b => HandlerLog.Changes(b).Count()));
        Assert.True(Assert.Single(await _projection.RowsAsync<GraphCheckpoint>()).Rebuilding);

        Log.FailWhen = null;
        Assert.True(await FinishRebuildAsync(5, topicEmpty: false));

        Assert.Equal(gone, Log.DeletedNodes);
        Assert.Equal([$"{gone[0]}>{gone[1]}"], Log.DeletedRelations);
        Assert.Equal(3, Log.Batches.Count);
        Assert.Empty(await NodesAsync());
        Assert.False(Assert.Single(await _projection.RowsAsync<GraphCheckpoint>()).Rebuilding);
    }

    [Fact]
    public async Task FinishRebuild_And_Remove_InBlocks_EachBlockStartsWithoutTheEntitiesTheHandlersTrackedBefore()
    {
        var gone = Ids(2 * BlockSize + 1);
        await ReadingAsync();
        await ApplyBatchAsync(5, [.. gone.Select(id => Node(id)), Relation(gone[0], gone[1])]);
        Log.Clear();
        // The handler adds one entity per change; what it saved in an earlier block would stay Unchanged.
        var tracked = new List<int>();
        Log.OnCall = (db, _) =>
        {
            tracked.Add(db.ChangeTracker.Entries().Count(e => e.State != EntityState.Added));
            return Task.CompletedTask;
        };
        await StartRebuildAsync(6);
        await ApplyBatchAsync(7, Node("a"));
        await FinishRebuildAsync(7, topicEmpty: false);

        await RemoveAsync();

        // The batch; 3 node blocks and 1 relation block at the end of the rebuild; 1 node block of the removal.
        Assert.Equal(6, tracked.Count);
        Assert.All(tracked, count => Assert.Equal(0, count));
    }

    [Fact]
    public async Task Rebuild_OfOneUseCase_LeavesTheOtherAlone()
    {
        await ReadingAsync();
        await _projection.ApplyAsync(UseCase2, Node("a"), Node("other"), Relation("a", "other"), Applied("other"));
        await ApplyBatchAsync(1, Node("a"), Applied("b1"));
        Log.Clear();

        await StartRebuildAsync(1);
        await FinishRebuildAsync(1, topicEmpty: false);

        Assert.Equal(["a"], Log.DeletedNodes);
        Assert.All(Log.Batches, b => Assert.Equal(UseCase1, b.UseCaseId));
        Assert.Equal(["a", "other"], (await _projection.RowsAsync<ProjectedNode>()).Select(n => n.NodeId).Order(StringComparer.Ordinal));
        Assert.Single(await _projection.RowsAsync<ProjectedRelation>());
        Assert.Equal([(UseCase2, "other")], (await _projection.RowsAsync<ProjectedBatch>()).Select(b => (b.UseCaseId, b.BatchId)));
    }

    [Fact]
    public async Task Remove_DeletesEveryRowOfTheUseCase_WithTheHooks_AndTheCheckpoint()
    {
        await ReadingAsync();
        await _projection.ApplyAsync(UseCase2, Node("a"), Applied("other"));
        await ApplyBatchAsync(4, Node("a"), Node("b"), Node("c"), Relation("a", "b"), Applied("b1"));
        Log.Clear();

        await RemoveAsync();

        Assert.Equal(["a", "b", "c"], Log.DeletedNodes);
        Assert.Equal(["a>b"], Log.DeletedRelations);
        Assert.Empty(Log.UpsertedNodes);
        Assert.Empty(await _projection.RowsAsync<GraphCheckpoint>());
        var rest = Assert.Single(await _projection.RowsAsync<ProjectedNode>());
        Assert.Equal(UseCase2, rest.UseCaseId);
        Assert.Equal([(UseCase2, "other")], (await _projection.RowsAsync<ProjectedBatch>()).Select(b => (b.UseCaseId, b.BatchId)));
    }

    [Fact]
    public async Task Remove_Interrupted_LeavesThePositionOutsideEveryPartition_AndResumes()
    {
        await ReadingAsync();
        await ApplyBatchAsync(2, Node("a"), Node("b"));
        Log.Clear();
        Log.FailWhen = c => c is NodeDeletedChange;

        await Assert.ThrowsAsync<InvalidOperationException>(() => RemoveAsync());

        Assert.Equal(GraphCheckpoints.Clearing, await PositionAsync());
        Assert.Equal(["a", "b"], (await NodesAsync()).Select(n => n.NodeId));

        Log.FailWhen = null;
        await RemoveAsync();

        Assert.Equal(["a", "b"], Log.DeletedNodes);
        Assert.Empty(await NodesAsync());
        Assert.Empty(await _projection.RowsAsync<GraphCheckpoint>());
    }

    [Fact]
    public async Task TestApi_Upserted_StoresTheNodeAndRaisesTheHook()
    {
        await _projection.ApplyAsync(UseCase1, Node("a", version: 3), Relation("a", "b"));

        var row = Assert.Single(await _projection.RowsAsync<ProjectedNode>());
        Assert.Equal((UseCase1, "a", "Room", NodeStatus.Active, 3L), (row.UseCaseId, row.NodeId, row.Classification, row.Status, row.Version));
        Assert.Equal("""{"Area": null, "Name": "Room a"}""", row.Values);
        Assert.Equal("""{"Name": "app-excelimport"}""", row.Sources);
        Assert.Equal([("a", true)], Log.UpsertedNodes);
        Assert.Equal(["a>b"], Log.UpsertedRelations);
        Assert.True(Assert.Single(Log.Of<RelationUpsertedChange>()).IsNew);
    }

    [Fact]
    public async Task TestApi_UpsertedAgain_ReplacesOnlyChangedContent_AndRaisesTheHookOnlyThen()
    {
        await _projection.ApplyAsync(UseCase1, Node("a"), Node("b"), Relation("a", "b"));

        await _projection.ApplyAsync(UseCase1, Node("a", version: 2), Node("b"), Relation("a", "b"), Relation("a", "b", version: 2));

        Assert.Equal([("a", 2L), ("b", 1L)], (await NodesAsync()).Select(n => (n.NodeId, n.Version)));
        Assert.Equal([("a", true), ("b", true), ("a", false)], Log.UpsertedNodes);
        Assert.Equal([true, false], Log.Of<RelationUpsertedChange>().Select(c => c.IsNew));
    }

    [Fact]
    public async Task TestApi_Deleted_RemovesTheRow_AndRaisesTheHookOnlyWhenHeld()
    {
        await _projection.ApplyAsync(UseCase1, Node("a"), Node("b"), Relation("a", "b"));

        await _projection.ApplyAsync(UseCase1, DeleteNode("a"), DeleteNode("ghost"), DeleteRelation("a", "b"), DeleteRelation("x", "y"));

        Assert.Equal(["b"], (await NodesAsync()).Select(n => n.NodeId));
        Assert.Equal(["a"], Log.DeletedNodes);
        Assert.Equal(["a>b"], Log.DeletedRelations);
    }

    [Fact]
    public async Task TestApi_HandlerFails_RollsBackTheProjectionAndTheHandlersWrites()
    {
        Log.FailuresLeft = 1;

        await Assert.ThrowsAsync<InvalidOperationException>(() => _projection.ApplyAsync(UseCase1, Node("a")));

        Assert.Empty(await _projection.RowsAsync<ProjectedNode>());
        Assert.Empty(await _projection.RowsAsync<HandledEvent>());
    }

    [Fact]
    public async Task TestApi_InTheCallersTransaction_KeepsItOpen()
    {
        await using var scope = _projection.Services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<SampleDbContext>();
        var projector = scope.ServiceProvider.GetRequiredService<Testing.IGraphProjector>();
        await using var transaction = await db.Database.BeginTransactionAsync(Ct);

        await projector.ApplyAsync(UseCase1, Node("a"), Ct);
        await projector.ApplyAsync(UseCase1, DeleteNode("a"), Ct);
        await projector.ApplyAsync(UseCase1, Relation("a", "b"), Ct);

        Assert.Same(transaction, db.Database.CurrentTransaction);
        await transaction.RollbackAsync(Ct);
        Assert.Empty(await _projection.RowsAsync<ProjectedNode>());
        Assert.Empty(await _projection.RowsAsync<ProjectedRelation>());
    }

    [Fact]
    public async Task BatchApplied_IsKeptPerBatch_ItsTombstoneDeletesIt_WithoutHooks()
    {
        await ReadingAsync();

        await ApplyBatchAsync(3, Applied("b1", nodes: 2), Applied("b2"), Applied("b1", nodes: 3));

        Assert.Equal([("b1", "app-excelimport", "app-excelimport/s1", 3, 1, 0), ("b2", "app-excelimport", "app-excelimport/s1", 1, 1, 0)],
            (await BatchesAsync()).Select(b => (b.BatchId, b.App, b.Source, b.Nodes, b.Relations, b.Conflicts)));
        Assert.Empty(Log.Batches);

        await ApplyBatchAsync(4, new BatchAppliedDeleted { BatchId = "b1" });

        Assert.Equal(["b2"], (await BatchesAsync()).Select(b => b.BatchId));
        Assert.Empty(Log.Batches);
        await using var scope = _projection.Services.CreateAsyncScope();
        Assert.Equal(["b2"], await scope.ServiceProvider.GetRequiredService<IGraphQueries>().Batches
            .Where(b => b.UseCaseId == UseCase1).Select(b => b.BatchId).ToListAsync(Ct));
    }

    [Fact]
    public async Task Echo_WithAnotherCausedBy_UpdatesTheRow_ButIsNoChange()
    {
        await ReadingAsync();
        await ApplyBatchAsync(1, Node("a"));
        var written = Assert.Single(await NodesAsync()).UpdatedAt;
        Log.Clear();

        // A single change that changed nothing is echoed with its ce_id.
        await ApplyBatchAsync(2, Node("a") with { CausedBy = "event-7" });

        var row = Assert.Single(await NodesAsync());
        Assert.Equal(("event-7", written), (row.CausedBy, row.UpdatedAt));
        Assert.Empty(Log.Batches);

        await ApplyBatchAsync(3, Node("a", version: 2) with { CausedBy = "event-8" });

        Assert.Equal("event-8", Assert.Single(await NodesAsync()).CausedBy);
        Assert.Equal([("a", false)], Log.UpsertedNodes);
    }

    [Fact]
    public async Task Archived_KeepsWhoWhenAndWhy_AndIsAChange()
    {
        var at = new DateTimeOffset(2026, 11, 16, 10, 30, 0, TimeSpan.FromHours(1));
        await ReadingAsync();
        await ApplyBatchAsync(2, Node("a"), Node("b"));
        Log.Clear();

        await ApplyBatchAsync(4,
            Node("a", version: 2, status: NodeStatus.Archived) with { Archived = new ArchiveInfo { By = "core-instance", At = at, Cause = ArchiveCause.Manual } },
            Node("b", version: 2, status: NodeStatus.Archived) with { Archived = new ArchiveInfo { By = "app-excelimport/s1", At = at, Cause = ArchiveCause.Withdrawn } });

        var nodes = await NodesAsync();
        Assert.Equal([("a", "core-instance", at, ArchiveCause.Manual), ("b", "app-excelimport/s1", at, ArchiveCause.Withdrawn)],
            nodes.Select(n => (n.NodeId, n.ArchivedBy, n.ArchivedAt!.Value, n.ArchivedCause)));
        Assert.Equal([("a", false), ("b", false)], Log.UpsertedNodes);
        await using (var scope = _projection.Services.CreateAsyncScope())
        {
            Assert.Equal(["a"], await scope.ServiceProvider.GetRequiredService<IGraphQueries>().Nodes
                .Where(n => n.UseCaseId == UseCase1 && n.ArchivedCause == ArchiveCause.Manual).Select(n => n.NodeId).ToListAsync(Ct));
        }
        Log.Clear();

        // The same state again is no change; restored, the archive is gone.
        await ApplyBatchAsync(5, Node("a", version: 2, status: NodeStatus.Archived) with { Archived = new ArchiveInfo { By = "core-instance", At = at, Cause = ArchiveCause.Manual } });
        Assert.Empty(Log.Batches);
        await ApplyBatchAsync(6, Node("a", version: 3));
        var restored = (await NodesAsync())[0];
        Assert.Equal((NodeStatus.Active, (string?)null, (DateTimeOffset?)null, (string?)null), (restored.Status, restored.ArchivedBy, restored.ArchivedAt, restored.ArchivedCause));
        Assert.Equal([("a", false)], Log.UpsertedNodes);
    }

    public static TheoryData<StateEvent> Skipped => new()
    {
        Node("a") with { NodeId = "" },
        Node("a") with { Classification = null! },
        Node("a") with { Status = "" },
        Relation("a", "b") with { Predicate = "" },
    };

    [Theory]
    [MemberData(nameof(Skipped))]
    public async Task TestApi_EventTheReaderWouldSkip_ThrowsFormatException(StateEvent stateEvent)
    {
        await Assert.ThrowsAsync<FormatException>(() => _projection.ApplyAsync(UseCase1, stateEvent));
    }

    /// <summary>A checkpoint at 0, as after reading an empty topic anew.</summary>
    private async Task ReadingAsync()
    {
        await StartRebuildAsync(0);
        Assert.True(await FinishRebuildAsync(0, topicEmpty: true));
        Log.Clear();
    }

    private Task StartRebuildAsync(long start) => _projection.ProjectorAsync(p => p.StartRebuildAsync(Topic, null, start, Ct));

    private Task<bool> FinishRebuildAsync(long at, bool topicEmpty) =>
        _projection.ProjectorAsync(p => p.FinishRebuildAsync(Topic, at, messagesRead: !topicEmpty, Ct));

    private Task RemoveAsync() => _projection.ProjectorAsync(p => p.RemoveAsync(Topic, Ct));

    /// <summary>Applies a batch from the stored position to <paramref name="next"/>, as the reader does.</summary>
    private Task ApplyBatchAsync(long next, params StateEvent[] events) => _projection.ProjectorAsync(async p =>
    {
        var checkpoint = (await p.ReadCheckpointAsync(Topic, Ct))!;
        await p.ApplyAsync([Batch(checkpoint.NextOffset, next, events)], Ct);
    });

    private static TopicBatch Batch(long from, long next, params StateEvent[] events) =>
        new(Topic, from, next, events.Select(Message).ToList());

    private async Task<long> PositionAsync() => Assert.Single(await _projection.RowsAsync<GraphCheckpoint>()).NextOffset;

    private Task<List<ProjectedNode>> NodesAsync() => _projection.DbAsync(db =>
        db.Set<ProjectedNode>().AsNoTracking().Where(n => n.UseCaseId == UseCase1).OrderBy(n => n.NodeId).ToListAsync(Ct));

    private Task<List<ProjectedBatch>> BatchesAsync() => _projection.DbAsync(db =>
        db.Set<ProjectedBatch>().AsNoTracking().Where(b => b.UseCaseId == UseCase1).OrderBy(b => b.BatchId).ToListAsync(Ct));

    private static BatchApplied Applied(string batchId, int nodes = 1) =>
        new() { BatchId = batchId, App = "app-excelimport", Source = "app-excelimport/s1", Nodes = nodes, Relations = 1 };

    private Task<List<ProjectedRelation>> RelationsAsync() => _projection.DbAsync(db =>
        db.Set<ProjectedRelation>().AsNoTracking().Where(r => r.UseCaseId == UseCase1).OrderBy(r => r.Subject).ThenBy(r => r.Object).ToListAsync(Ct));

    /// <summary>When the node and the relation of the use case last changed their content.</summary>
    private async Task<(DateTimeOffset Node, DateTimeOffset Relation)> UpdatedAtAsync() =>
        (Assert.Single(await NodesAsync()).UpdatedAt, Assert.Single(await RelationsAsync()).UpdatedAt);

    /// <summary>The row version (<c>xmin</c>) of every node and relation: the transaction that last wrote it.</summary>
    private Task<List<string>> RowVersionsAsync() => _projection.DbAsync(db => db.Database.SqlQueryRaw<string>("""
        SELECT node_id || ' ' || xmin::text AS "Value" FROM graph_node
        UNION ALL SELECT subject || ' ' || object || ' ' || xmin::text FROM graph_relation
        ORDER BY 1
        """).ToListAsync(Ct));
}
