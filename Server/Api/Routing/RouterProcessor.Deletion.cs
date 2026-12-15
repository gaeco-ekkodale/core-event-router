// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Diagnostics;
using System.Text.Json;
using Gaeco.EventRouter.Api.Graph;
using Gaeco.EventRouter.Api.Batches;
using Gaeco.Graph.Contracts;
using Npgsql;

namespace Gaeco.EventRouter.Api.Routing;

public sealed partial class RouterProcessor
{
    /// <summary>
    /// Takes the use cases the UseCase projection deleted (<see cref="UseCaseDeletionHandler"/>) out of
    /// the shared graph.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Per use case, recorded step by step in its <c>use_case_deletion</c> row, so a restart goes on
    /// where it stood:
    /// </para>
    /// <list type="number">
    /// <item>Its staging batches are rejected, the open conflicts opened through it superseded, and the
    /// withdrawal gets its time.</item>
    /// <item>Every source that asserted through it is withdrawn there, as if it had sent an empty
    /// snapshot batch: a page of nodes, then of relations, at a time, each sent to the other use cases
    /// that may read them and saved in one transaction that commits once the broker has them, like a
    /// batch. A page that failed is applied again at the same time. A node no other source knows is
    /// deleted for good, with every relation at it, and its keys get their tombstones there, the use
    /// case's topic included; a page of nodes loads what that reads first. Nodes other sources know
    /// lose only the withdrawn contributions; values set without asserting a node stay.</item>
    /// <item>Its state topic gets a tombstone for every key it may hold: the nodes of the
    /// classifications it holds, the relations at them, and the batches whose <c>BatchApplied</c> went there.</item>
    /// <item>With <see cref="Options.RouterOptions.DeleteStateTopics"/> the topic is deleted.</item>
    /// </list>
    /// <para>
    /// A deleted use case something was left of is deleted again (<see cref="ReopenLeftOversAsync"/>):
    /// at the first call, from the provenance in the graph and the batches, and after each deletion from
    /// the sources recorded; the step stays due for those.
    /// </para>
    /// </remarks>
    public async Task ProcessUseCaseDeletionsAsync(CancellationToken cancellationToken)
    {
        await using var connection = await database.OpenConnectionAsync(cancellationToken);
        if (!_leftOversChecked)
        {
            await ReopenLeftOversAsync(connection, everything: true, cancellationToken);
            _leftOversChecked = true;
        }
        var open = await UseCaseDeletions.OpenAsync(connection, cancellationToken);
        if (open.Count == 0)
            return;

        // A batch still sending goes out completely first.
        await SendPendingAsync(cancellationToken);
        try
        {
            foreach (var deletion in open)
                await ProcessUseCaseDeletionAsync(connection, deletion, cancellationToken);
        }
        finally
        {
            activity.Progress.Deleting(null);
        }
        if (await ReopenLeftOversAsync(connection, everything: false, cancellationToken))
            due.Set(RouterSteps.UseCaseDeletions);
    }

    // Whether the graph and the batches were checked for what deleted use cases left, once per start.
    private bool _leftOversChecked;

    /// <summary>
    /// Requests the deletion again of each deleted use case a source still delivers through, e.g. a batch
    /// applied while it was deleted. With <paramref name="everything"/> the provenance of every node and
    /// relation is read for such sources, and a batch whose <c>BatchApplied</c> went to the deleted use
    /// case's topic counts too. Returns whether it requested any.
    /// </summary>
    private async Task<bool> ReopenLeftOversAsync(NpgsqlConnection connection, bool everything, CancellationToken cancellationToken)
    {
        if (everything)
            await UseCaseDeletions.RecordLeftOverSourcesAsync(connection, SaveTimeoutSeconds, cancellationToken);
        var useCases = await UseCaseDeletions.LeftOverAsync(connection, batches: everything, cancellationToken);
        if (useCases.Count == 0)
            return false;
        await UseCaseDeletions.ReopenAsync(connection, useCases, clock.GetUtcNow(), cancellationToken);
        logger.LogWarning("Deleted use cases still had sources in the graph or keys in their topic; deleting them again: {UseCases}.",
            string.Join(", ", useCases));
        return true;
    }

    private async Task ProcessUseCaseDeletionAsync(NpgsqlConnection connection, OpenDeletion deletion, CancellationToken cancellationToken)
    {
        {
            var watch = Stopwatch.StartNew();
            var current = deletion;
            activity.Progress.Deleting(current.UseCase);
            if (current.Status == UseCaseDeletionStatus.Pending)
                current = await StartDeletionAsync(connection, current, cancellationToken);
            if (current.Status == UseCaseDeletionStatus.Withdrawing)
            {
                await WithdrawUseCaseAsync(connection, current, cancellationToken);
                await UseCaseDeletions.MarkClearingAsync(connection, current.Id, cancellationToken);
                current = current with { Status = UseCaseDeletionStatus.Clearing, Cursor = null };
            }
            if (current.Status == UseCaseDeletionStatus.Clearing)
            {
                activity.Progress.Deleting(current.UseCase, "sending");
                await ClearStateTopicAsync(connection, current, cancellationToken);
                await DeletedAsync(connection, current, watch, cancellationToken);
                if (!options.Value.DeleteStateTopics)
                    return;
                current = current with { Status = UseCaseDeletionStatus.Cleared };
            }
            if (current.Status == UseCaseDeletionStatus.Cleared)
                await FinishDeletionAsync(connection, current, cancellationToken);
        }
    }

    private async Task<OpenDeletion> StartDeletionAsync(NpgsqlConnection connection, OpenDeletion deletion, CancellationToken cancellationToken)
    {
        var at = _engine.Now();
        var staging = await BatchStore.StagingOfAsync(connection, deletion.UseCase, cancellationToken);
        var conflicts = await UseCaseDeletions.OpenConflictsAsync(connection, deletion.UseCase, cancellationToken);
        await using (var transaction = await connection.BeginTransactionAsync(cancellationToken))
        {
            await using var write = new NpgsqlBatch(connection, transaction) { Timeout = SaveTimeoutSeconds };
            UseCaseDeletions.AddStart(write, deletion, staging, conflicts, at);
            await write.ExecuteAndReleaseAsync(cancellationToken);
            await transaction.CommitAsync(cancellationToken);
        }
        activity.Record(staging
            .Select(batch => BatchDecision(batch, ChangeEngine.Rejected(UnitOf(batch), [UseCaseDeletions.Reason], batch.Staged)))
            .ToList(), []);
        foreach (var batch in staging)
            activity.Progress.Closed(batch.Key);
        return deletion with { Status = UseCaseDeletionStatus.Withdrawing, DecidedAt = at };
    }

    /// <summary>Withdraws the use case's sources a page of nodes, then of relations, at a time; each page is sent and saved.</summary>
    private async Task WithdrawUseCaseAsync(NpgsqlConnection connection, OpenDeletion deletion, CancellationToken cancellationToken)
    {
        var tokens = await UseCaseDeletions.TokensAsync(connection, deletion.UseCase, cancellationToken);
        if (tokens.Length == 0)
            return;
        // Clearing the state topic tombstones the nodes of these and the relations at them; the rest
        // of what is withdrawn gets its tombstone here.
        var published = (await UseCaseDeletions.PublishedClassificationsAsync(connection, deletion.UseCase, cancellationToken))
            .ToHashSet(StringComparer.Ordinal);
        // Keyset paging: a page starts after the last one, so the rows withdrawn before (and their dead
        // versions, until vacuumed) are not read again.
        string? afterNode = null;
        while (await UseCaseDeletions.DeliveredNodesAsync(connection, tokens, afterNode, FanoutPage, cancellationToken) is { Count: > 0 } nodes)
        {
            await WithdrawPageAsync(connection, deletion, nodes.ToHashSet(StringComparer.Ordinal), new HashSet<RelationKey>(), async (c, ct) =>
            {
                await GraphPersistence.EnsureNodesAsync(c, graph, nodes, ct);
                await GraphPersistence.EnsureDeletionAsync(c, graph, _engine.UseCaseDeletes(deletion.UseCase, nodes), ct);
            },
            () => nodes.Where(id => !IsPublished(id)).Select(GraphKeys.Node),
            cancellationToken);
            afterNode = nodes[^1];
            if (nodes.Count < FanoutPage)
                break;
        }
        RelationKey? afterRelation = null;
        while (await UseCaseDeletions.DeliveredRelationsAsync(connection, tokens, afterRelation, FanoutPage, cancellationToken) is { Count: > 0 } relations)
        {
            await WithdrawPageAsync(connection, deletion, new HashSet<string>(), relations.ToHashSet(), async (c, ct) =>
            {
                await GraphPersistence.EnsureRelationsAsync(c, graph, relations, ct);
                await GraphPersistence.EnsureNodesAsync(c, graph, relations.Select(r => r.Subject), ct);
                await GraphPersistence.EnsureClassificationsAsync(c, graph, relations.Select(r => r.Object), ct);
            },
            () => relations.Where(r => !IsPublished(r.Subject) && !IsPublished(r.Object)).Select(r => r.Key),
            cancellationToken);
            afterRelation = relations[^1];
            if (relations.Count < FanoutPage)
                break;
        }

        bool IsPublished(string node) => graph.ClassificationOf(node) is { } classification && published.Contains(classification);
    }

    /// <summary>
    /// Withdraws the use case's sources from a page of <paramref name="nodes"/> or of
    /// <paramref name="relations"/>, after <paramref name="load"/> loaded what that reads, at the
    /// deletion's time. Then sends the states and the tombstones of what it deleted, and a tombstone to
    /// the use case's topic for each key of <paramref name="tombstoned"/> and each node and relation it
    /// deleted, and saves the graph in one transaction; a page that fails is rolled back. A page of nodes
    /// counts its nodes and the relations deleted with them, one of relations its relations.
    /// </summary>
    private async Task WithdrawPageAsync(
        NpgsqlConnection connection, OpenDeletion deletion, IReadOnlySet<string> nodes, IReadOnlySet<RelationKey> relations,
        Func<NpgsqlConnection, CancellationToken, Task> load, Func<IEnumerable<string>> tombstoned, CancellationToken cancellationToken)
    {
        var nodePage = nodes.Count > 0;
        UnitResult result;
        List<OutgoingMessage> messages;
        int changed;
        using (graph.Write())
        {
            _graphAhead = true;
            await load(connection, cancellationToken);
            await PrepareHeldAsync(cancellationToken);
            var causedBy = $"usecase-deleted:{deletion.Id}";
            var unit = new UnitInfo(UseCaseDeletions.Module, null, causedBy, string.Empty, deletion.UseCase);
            // A node of the page counts once it changed or went; a subject outside the page that a deleted relation changed does not.
            var versions = nodes.Select(graph.Node).OfType<GraphNode>().ToDictionary(n => n.Id, n => n.Version, StringComparer.Ordinal);
            var application = _engine.Begin(unit, deletion.DecidedAt, BatchCopyLimit);
            try
            {
                _engine.WithdrawUseCase(application, deletion.UseCase, nodes, relations);
                result = _engine.Finish(application);
            }
            catch
            {
                if (graph.InUnit)
                    graph.Rollback();
                throw;
            }
            // The states are built once, as they are read.
            messages = [.. result.Messages];
            // Clearing the topic finds only what the database still holds: what the page deleted gets its tombstone now.
            var sent = messages.Where(m => m.Value is null).Select(m => (m.Topic, m.Key)).ToHashSet();
            messages.AddRange(application.DeletedRelations.Select(r => (Key: r.Key.Key, Type: GraphEventTypes.RelationDeleted))
                .Concat(application.DeletedNodes.Select(n => (Key: GraphKeys.Node(n.Id), Type: GraphEventTypes.NodeDeleted)))
                .Concat(tombstoned().Select(key => (Key: key, Type: nodePage ? GraphEventTypes.NodeDeleted : GraphEventTypes.RelationDeleted)))
                .DistinctBy(t => t.Key, StringComparer.Ordinal)
                .Select(t => RouterMessages.Tombstone(deletion.UseCase, t.Key, t.Type, causedBy))
                .Where(m => !sent.Contains((m.Topic, m.Key))));
            changed = versions.Count(v => graph.Node(v.Key) is not { } node || node.Version != v.Value);
        }
        var tombstones = messages.Count - result.Messages.Count;
        await SendAndSaveAsync(connection, messages,
            write => UseCaseDeletions.AddWithdrawn(write, deletion.Id, changed, result.Relations, tombstones),
            cancellationToken);
        activity.Record([], messages);
        Evict();
    }

    /// <summary>A tombstone for every key the use case's state topic may hold, a page of nodes at a time.</summary>
    private async Task ClearStateTopicAsync(NpgsqlConnection connection, OpenDeletion deletion, CancellationToken cancellationToken)
    {
        var useCase = deletion.UseCase;
        var causedBy = $"usecase-deleted:{deletion.Id}";
        var cursor = deletion.Cursor;
        var classifications = (await UseCaseDeletions.PublishedClassificationsAsync(connection, useCase, cancellationToken)).ToHashSet(StringComparer.Ordinal);
        while (true)
        {
            var ids = await UseCaseDeletions.PublishedNodesAsync(connection, useCase, cursor, FanoutPage, cancellationToken);
            var page = new GraphStore();
            await GraphPersistence.LoadRelationsAtAsync(connection, page, ids, cancellationToken);
            var tombstones = ids
                .Select(id => RouterMessages.Tombstone(useCase, GraphKeys.Node(id), GraphEventTypes.NodeDeleted, causedBy))
                .Concat((await OncePerRelationAsync(connection, page, ids, classifications, cancellationToken))
                    .Select(r => RouterMessages.Tombstone(useCase, r.Key.Key, GraphEventTypes.RelationDeleted, causedBy)))
                .ToList();
            await sender.SendAsync(tombstones, cancellationToken);
            activity.Record([], tombstones);
            cursor = ids.Count > 0 ? ids[^1] : cursor;
            await UseCaseDeletions.AdvanceAsync(connection, deletion.Id, cursor, tombstones.Count, cancellationToken);
            if (ids.Count < FanoutPage)
                break;
        }

        var batches = await UseCaseDeletions.PublishedBatchesAsync(connection, useCase, cancellationToken);
        var batchTombstones = batches.Select(batch => RouterMessages.Tombstone(useCase, GraphKeys.Batch(batch), GraphEventTypes.BatchDeleted, causedBy)).ToList();
        await sender.SendAsync(batchTombstones, cancellationToken);
        activity.Record([], batchTombstones);
        await UseCaseDeletions.MarkClearedAsync(connection, deletion.Id, useCase, batches.Count, batchTombstones.Count,
            done: !options.Value.DeleteStateTopics, clock.GetUtcNow(), cancellationToken);
    }

    /// <summary>
    /// The relations at a page of nodes, ordered, each once over all pages: from its subject's page, or
    /// from its object's page when its subject is not among the classifications paged.
    /// </summary>
    private static async Task<List<GraphRelation>> OncePerRelationAsync(
        NpgsqlConnection connection, GraphStore page, IReadOnlyList<string> ids, IReadOnlySet<string> classifications,
        CancellationToken cancellationToken)
    {
        var inPage = ids.ToHashSet(StringComparer.Ordinal);
        await GraphPersistence.EnsureClassificationsAsync(connection, page,
            page.Relations.Where(r => !inPage.Contains(r.Key.Subject)).Select(r => r.Key.Subject), cancellationToken);
        return page.Relations
            .Where(r => inPage.Contains(r.Key.Subject) || page.ClassificationOf(r.Key.Subject) is not { } subject || !classifications.Contains(subject))
            .OrderBy(r => r.Key.Key, StringComparer.Ordinal)
            .ToList();
    }

    private async Task DeletedAsync(NpgsqlConnection connection, OpenDeletion deletion, Stopwatch watch, CancellationToken cancellationToken)
    {
        var counts = await UseCaseDeletions.CountsAsync(connection, deletion.Id, cancellationToken);
        var summary = $"Use case {deletion.UseCase} deleted: {counts.Nodes} nodes, {counts.Relations} relations withdrawn, {counts.Tombstones} tombstones.";
        activity.Record([new Decision(clock.GetUtcNow(), UseCaseDeletions.Module, null, 0, "UseCaseDeleted", null, deletion.UseCase, deletion.UseCase.ToString(),
            DecisionOutcome.Accepted, summary, counts.Tombstones,
            JsonSerializer.Serialize(new
            {
                nodes = counts.Nodes,
                relations = counts.Relations,
                batches = counts.Batches,
                conflicts = counts.Conflicts,
                rejectedBatches = counts.RejectedBatches,
                tombstones = counts.Tombstones,
            }))], []);
        logger.LogInformation("{Summary} {Conflicts} conflicts superseded, {Rejected} staging batches rejected; in {Elapsed} ms.",
            summary, counts.Conflicts, counts.RejectedBatches, watch.ElapsedMilliseconds);
    }

    /// <summary>A deletion whose state topic has its tombstones but was not deleted yet, e.g. because deleting it failed.</summary>
    private async Task FinishDeletionAsync(NpgsqlConnection connection, OpenDeletion deletion, CancellationToken cancellationToken)
    {
        if (options.Value.DeleteStateTopics)
        {
            activity.Progress.Deleting(deletion.UseCase, "deletingTopic");
            await sender.DeleteTopicAsync(GraphTopics.Current(deletion.UseCase), cancellationToken);
            await UseCaseDeletions.MarkDoneAsync(connection, deletion.Id, topicDeleted: true, clock.GetUtcNow(), cancellationToken);
        }
        else
            await UseCaseDeletions.MarkDoneAsync(connection, deletion.Id, topicDeleted: false, clock.GetUtcNow(), cancellationToken);
    }
}
