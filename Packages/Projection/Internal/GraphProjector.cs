// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.ComponentModel.DataAnnotations.Schema;
using System.Text.Json;
using Gaeco.Graph.Projection.Entities;
using Gaeco.Graph.Projection.Testing;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using Npgsql;
using NpgsqlTypes;
using Gaeco.Graph.Contracts;
using static Gaeco.Graph.Projection.Internal.ProjectionDb;

namespace Gaeco.Graph.Projection.Internal;

/// <summary>A node the upsert wrote.</summary>
internal sealed class UpsertedNodeRow
{
    [Column("node_id")]
    public string NodeId { get; set; } = string.Empty;

    [Column("is_new")]
    public bool IsNew { get; set; }
}

/// <summary>A relation key, and whether the upsert created it.</summary>
internal sealed class RelationRow
{
    [Column("subject")]
    public string Subject { get; set; } = string.Empty;

    [Column("predicate")]
    public string Predicate { get; set; } = string.Empty;

    [Column("object")]
    public string Object { get; set; } = string.Empty;

    [Column("is_new")]
    public bool IsNew { get; set; }

    [NotMapped]
    public RelationKey Key => new(Subject, Predicate, Object);
}

/// <summary>
/// Writes the projection: batches with their read positions, the end of reading a topic anew, which
/// deletes the rows not on it, and the removal of a use case.
/// </summary>
/// <remarks>
/// Every message holds the full state of its key, so within a batch only the last message per key
/// counts. Rows are written set-based (<c>unnest</c>, <c>ON CONFLICT</c>, <c>RETURNING</c>); a row whose
/// content is unchanged is no change. A node row also keeps <see cref="NodeState.CausedBy"/>, and every
/// row the generation of the checkpoint (<see cref="GraphCheckpoint.Generation"/>); neither is content, so
/// a state that differs only in them updates the row and is no change. Reading a topic anew therefore
/// tells the handlers only what differs from the rows they know. Then the handlers run once with what
/// changed, and <c>SaveChanges</c> writes what they changed. A <see cref="BatchApplied"/> is kept per
/// batch, without handlers.
/// </remarks>
internal sealed class GraphProjector<TDbContext>(
    TDbContext db,
    IEnumerable<IGraphProjectionHandler> handlers,
    IOptions<GraphProjectionOptions> options) : IGraphProjector
    where TDbContext : DbContext
{
    /// <summary>The most rows deleted and reported in one transaction.</summary>
    internal const int BlockSize = 1000;

    private readonly IGraphProjectionHandler[] _handlers = handlers.ToArray();
    private readonly GraphCheckpoints _checkpoints = new(db, options.Value.ConsumerGroup!);

    /// <summary>The use case of a state topic (<see cref="GraphTopics.TryParseCurrent"/>); null for any other topic.</summary>
    internal static Guid? UseCaseOf(string topic) => GraphTopics.TryParseCurrent(topic, out var useCaseId) ? useCaseId : null;

    public Task<GraphCheckpoint?> ReadCheckpointAsync(string topic, CancellationToken ct) => _checkpoints.ReadAsync(topic, ct);

    public Task<List<GraphCheckpoint>> ReadCheckpointsAsync(CancellationToken ct) => _checkpoints.ReadAllAsync(ct);

    /// <summary>Applies the batches and moves their read positions, in one transaction, with the handlers.</summary>
    /// <exception cref="CheckpointConflictException">Another reader moved a position.</exception>
    public Task ApplyAsync(IReadOnlyList<TopicBatch> batches, CancellationToken ct) =>
        db.InTransactionAsync(async token =>
        {
            foreach (var batch in batches)
            {
                // First: a second reader fails here, before it writes anything.
                var mode = await _checkpoints.MoveAsync(batch.Topic, batch.From, batch.Next, token);
                await NotifyAsync(await WriteAsync(UseCase(batch.Topic), mode, batch.Messages, token), token);
            }
        }, ct);

    /// <summary>Tells the handlers that the reader is at the end of the topic and saves what they changed.</summary>
    public Task CaughtUpAsync(string topic, CancellationToken ct) => _handlers.Length == 0 ? Task.CompletedTask
        : db.InTransactionAsync(async token =>
        {
            foreach (var handler in _handlers)
                await handler.OnCaughtUpAsync(UseCase(topic), token);
            await db.SaveChangesAsync(token);
        }, ct);

    /// <summary>Moves the read position past offsets without data.</summary>
    /// <exception cref="CheckpointConflictException">Another reader moved the position.</exception>
    public Task SavePositionAsync(string topic, long from, long next, CancellationToken ct) =>
        db.InTransactionAsync(token => _checkpoints.MoveAsync(topic, from, next, token), ct);

    /// <summary>
    /// Starts reading the topic <paramref name="topicId"/> anew from <paramref name="start"/> with the next
    /// generation. The rows stay; <see cref="FinishRebuildAsync"/> deletes those the topic no longer holds.
    /// </summary>
    public Task StartRebuildAsync(string topic, string? topicId, long start, CancellationToken ct) =>
        db.InTransactionAsync(token => _checkpoints.StartRebuildAsync(topic, topicId, start, token), ct);

    /// <summary>
    /// Ends reading the topic anew at its end, the read position <paramref name="at"/>: deletes the rows of
    /// an older generation with the handlers; they were not on the topic. An interrupted run leaves
    /// <see cref="GraphCheckpoint.Rebuilding"/> set, so the reader finishes it at the end again. Returns
    /// false, and changes nothing, if the run found no message while the use case has rows of an older
    /// generation: an empty topic is never applied over existing data. The run found a message if the reader
    /// read one (<paramref name="messagesRead"/>) or rows of the new generation exist, written before a
    /// restart. A topic holding only commit markers or aborted messages finds none.
    /// </summary>
    /// <exception cref="CheckpointConflictException">Another reader moved the position.</exception>
    public async Task<bool> FinishRebuildAsync(string topic, long at, bool messagesRead, CancellationToken ct)
    {
        var checkpoint = await _checkpoints.ReadAsync(topic, ct);
        if (checkpoint is not { Rebuilding: true } || checkpoint.NextOffset != at)
            throw new CheckpointConflictException(topic);
        var u = UseCase(topic);
        if (!messagesRead && !await HasRowsAsync(u, "=", checkpoint.Generation, ct) && await HasRowsAsync(u, "<", checkpoint.Generation, ct))
            return false;
        await DeleteRowsAsync(u, checkpoint.Generation, ct);
        await db.InTransactionAsync(token => _checkpoints.FinishRebuildAsync(topic, at, token), ct);
        return true;
    }

    /// <summary>
    /// Whether the use case has nodes, relations or batches whose generation compares to
    /// <paramref name="generation"/> by <paramref name="comparison"/> (<c>=</c> or <c>&lt;</c>).
    /// </summary>
    private async Task<bool> HasRowsAsync(Guid u, string comparison, long generation, CancellationToken ct) =>
        (await db.Database.SqlQueryRaw<bool>($"""
            SELECT EXISTS (SELECT 1 FROM {db.Table<ProjectedNode>()} WHERE use_case_id = @u AND generation {comparison} @g)
                OR EXISTS (SELECT 1 FROM {db.Table<ProjectedRelation>()} WHERE use_case_id = @u AND generation {comparison} @g)
                OR EXISTS (SELECT 1 FROM {db.Table<ProjectedBatch>()} WHERE use_case_id = @u AND generation {comparison} @g) AS "Value"
            """, Parameter("u", u), Parameter("g", generation)).ToListAsync(ct))[0];

    /// <summary>
    /// Removes a deleted use case: deletes every row with the handlers, then the checkpoint. An interrupted
    /// run leaves the position at <see cref="GraphCheckpoints.Clearing"/>: the next start removes the use
    /// case again, or reads it anew if its topic is visible again.
    /// </summary>
    public async Task RemoveAsync(string topic, CancellationToken ct)
    {
        await db.InTransactionAsync(token => _checkpoints.MarkClearingAsync(topic, token), ct);
        await DeleteRowsAsync(UseCase(topic), below: null, ct);
        await db.InTransactionAsync(token => _checkpoints.DeleteAsync(topic, token), ct);
    }

    async Task IGraphProjector.ApplyAsync(Guid useCaseId, StateEvent stateEvent, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(stateEvent);
        var message = GraphMessage.From(stateEvent);
        await db.InTransactionAsync(async ct =>
        {
            var generation = (await _checkpoints.ReadAsync(GraphTopics.Current(useCaseId), ct))?.Generation ?? 0;
            await NotifyAsync(await WriteAsync(useCaseId, new WriteMode(generation, Rebuilding: false), [message], ct), ct);
        }, cancellationToken);
    }

    /// <summary>
    /// Deletes the nodes, relations and batches of the use case, all of them or those of a generation
    /// <paramref name="below"/>, <see cref="BlockSize"/> per transaction, in key order; the handlers are told
    /// of each block of nodes and relations.
    /// </summary>
    private async Task DeleteRowsAsync(Guid u, long? below, CancellationToken ct)
    {
        var nodes = db.Table<ProjectedNode>();
        var relations = db.Table<ProjectedRelation>();
        var batches = db.Table<ProjectedBatch>();
        var older = below is null ? "" : "AND generation < @below";
        object[] Filter() => below is { } g ? [Parameter("u", u), Parameter("below", g)] : [Parameter("u", u)];

        // Keyset paging: each block starts after the last one, so it does not scan the deleted rows again.
        string? afterNode = null;
        do
        {
            var gone = await DeleteBlockAsync(token => db.Database.SqlQueryRaw<string>($"""
                WITH gone AS (
                    DELETE FROM {nodes} AS t WHERE t.use_case_id = @u AND t.node_id IN (
                        SELECT node_id FROM {nodes} WHERE use_case_id = @u {older} {(afterNode is null ? "" : "AND node_id > @after")} ORDER BY node_id LIMIT {BlockSize})
                    RETURNING t.node_id)
                SELECT node_id AS "Value" FROM gone ORDER BY node_id
                """, [.. Filter(), .. After(afterNode)]).ToListAsync(token),
                ids => new GraphChanges { UseCaseId = u, DeletedNodes = [.. ids.Select(id => new NodeDeletedChange { NodeId = id })] }, ct);
            afterNode = gone.Count == BlockSize ? gone[^1] : null;
        }
        while (afterNode is not null);

        RelationKey? afterRelation = null;
        do
        {
            var gone = await DeleteBlockAsync(token => db.Database.SqlQueryRaw<RelationRow>($"""
                WITH gone AS (
                    DELETE FROM {relations} AS t WHERE t.use_case_id = @u AND (t.subject, t.predicate, t.object) IN (
                        SELECT subject, predicate, object FROM {relations}
                        WHERE use_case_id = @u {older} {(afterRelation is null ? "" : "AND (subject, predicate, object) > (@after_s, @after_p, @after_o)")}
                        ORDER BY subject, predicate, object LIMIT {BlockSize})
                    RETURNING t.subject, t.predicate, t.object)
                SELECT subject, predicate, object, false AS is_new FROM gone ORDER BY subject, predicate, object
                """, [.. Filter(), .. After(afterRelation)]).ToListAsync(token),
                rows => new GraphChanges
                {
                    UseCaseId = u,
                    DeletedRelations = [.. rows.Select(r => new RelationDeletedChange { Subject = r.Subject, Predicate = r.Predicate, Object = r.Object })],
                }, ct);
            afterRelation = gone.Count == BlockSize ? gone[^1].Key : null;
        }
        while (afterRelation is not null);

        // Batches are not reported.
        string? afterBatch = null;
        do
        {
            var gone = await DeleteBlockAsync(token => db.Database.SqlQueryRaw<string>($"""
                WITH gone AS (
                    DELETE FROM {batches} AS t WHERE t.use_case_id = @u AND t.batch_id IN (
                        SELECT batch_id FROM {batches} WHERE use_case_id = @u {older} {(afterBatch is null ? "" : "AND batch_id > @after")} ORDER BY batch_id LIMIT {BlockSize})
                    RETURNING t.batch_id)
                SELECT batch_id AS "Value" FROM gone ORDER BY batch_id
                """, [.. Filter(), .. After(afterBatch)]).ToListAsync(token),
                _ => new GraphChanges { UseCaseId = u }, ct);
            afterBatch = gone.Count == BlockSize ? gone[^1] : null;
        }
        while (afterBatch is not null);
    }

    /// <summary>Runs one block of a deletion in a transaction of its own and tells the handlers what it deleted.</summary>
    private async Task<List<T>> DeleteBlockAsync<T>(Func<CancellationToken, Task<List<T>>> delete, Func<List<T>, GraphChanges> changes, CancellationToken ct)
    {
        var rows = await db.InTransactionAsync(async token =>
        {
            var rows = await delete(token);
            await NotifyAsync(changes(rows), token);
            return rows;
        }, ct);
        // The handlers' entities are saved: the next block starts untracked, as a batch does in its own scope.
        db.ChangeTracker.Clear();
        return rows;
    }

    /// <summary>
    /// Writes the last message of each node, relation and batch: an upsert with the generation, or for a
    /// tombstone a delete. While the topic is read anew, a tombstone deletes nothing: it only takes the row
    /// out of the generation, so the end of the rebuild deletes it if no later message brings it back, and
    /// the handlers hear of a delete only then. Returns what changed in nodes and relations, each list in
    /// message order.
    /// </summary>
    private async Task<GraphChanges> WriteAsync(Guid u, WriteMode mode, IReadOnlyList<GraphMessage> messages, CancellationToken ct)
    {
        var generation = mode.Generation;
        var nodeMessages = LastPerKey(messages.OfType<NodeMessage>().ToList(), m => m.NodeId);
        var relationMessages = LastPerKey(messages.OfType<RelationMessage>().ToList(), m => m.Key);
        await WriteBatchesAsync(u, mode, LastPerKey(messages.OfType<BatchMessage>().ToList(), m => m.BatchId), ct);
        if (nodeMessages.Count == 0 && relationMessages.Count == 0)
            return new GraphChanges { UseCaseId = u };
        var nodes = db.Table<ProjectedNode>();
        var relations = db.Table<ProjectedRelation>();

        var deadNodes = nodeMessages.Where(m => m.State is null).Select(m => m.NodeId).ToArray();
        HashSet<string> deletedNodes = [];
        if (deadNodes.Length > 0 && mode.Rebuilding)
        {
            await db.Database.ExecuteSqlRawAsync(
                $"UPDATE {nodes} SET generation = @g - 1 WHERE use_case_id = @u AND generation = @g AND node_id = ANY(@ids)",
                [Parameter("u", u), Parameter("g", generation), Parameter("ids", deadNodes)], ct);
        }
        else if (deadNodes.Length > 0)
        {
            deletedNodes = (await db.Database.SqlQueryRaw<string>(
                $"""DELETE FROM {nodes} WHERE use_case_id = @u AND node_id = ANY(@ids) RETURNING node_id AS "Value" """,
                Parameter("u", u), Parameter("ids", deadNodes)).ToListAsync(ct)).ToHashSet(StringComparer.Ordinal);
        }

        var deadRelations = relationMessages.Where(m => m.State is null).Select(m => m.Key).ToList();
        HashSet<RelationKey> deletedRelations = [];
        if (deadRelations.Count > 0 && mode.Rebuilding)
        {
            await db.Database.ExecuteSqlRawAsync($"""
                UPDATE {relations} r SET generation = @g - 1 FROM unnest(@s, @p, @o) AS x(s, p, o)
                WHERE r.use_case_id = @u AND r.generation = @g AND r.subject = x.s AND r.predicate = x.p AND r.object = x.o
                """, [Parameter("u", u), Parameter("g", generation), .. KeyParameters(deadRelations)], ct);
        }
        else if (deadRelations.Count > 0)
        {
            deletedRelations = (await db.Database.SqlQueryRaw<RelationRow>($"""
                DELETE FROM {relations} r USING unnest(@s, @p, @o) AS x(s, p, o)
                WHERE r.use_case_id = @u AND r.subject = x.s AND r.predicate = x.p AND r.object = x.o
                RETURNING r.subject, r.predicate, r.object, false AS is_new
                """, [Parameter("u", u), .. KeyParameters(deadRelations)]).ToListAsync(ct)).Select(r => r.Key).ToHashSet();
        }

        // A row whose content, CausedBy or generation differs is written; only a changed content is a change.
        var liveNodes = nodeMessages.Where(m => m.State is not null).ToArray();
        var writtenNodes = liveNodes.Length == 0 ? [] : (await db.Database.SqlQueryRaw<UpsertedNodeRow>($"""
            WITH x AS (
                SELECT x.id, x.classification, x.status, x.version, x.vals::jsonb AS vals, x.srcs::jsonb AS srcs,
                    x.archived_by, x.archived_at, x.archived_cause, x.caused_by, t.node_id IS NULL AS is_new,
                    {NodeContent("t")} IS DISTINCT FROM (x.classification, x.status, x.version, x.vals::jsonb, x.srcs::jsonb, x.archived_by, x.archived_at, x.archived_cause) AS changed
                FROM unnest(@ids, @classifications, @statuses, @versions, @values, @sources, @archived_by, @archived_at, @archived_cause, @caused_by)
                    AS x(id, classification, status, version, vals, srcs, archived_by, archived_at, archived_cause, caused_by)
                LEFT JOIN {nodes} t ON t.use_case_id = @u AND t.node_id = x.id),
            written AS (
                INSERT INTO {nodes} AS t (use_case_id, node_id, classification, status, version, property_values, sources,
                    archived_by, archived_at, archived_cause, caused_by, updated_at, generation)
                SELECT @u, x.id, x.classification, x.status, x.version, x.vals, x.srcs, x.archived_by, x.archived_at, x.archived_cause, x.caused_by, now(), @g FROM x
                ON CONFLICT (use_case_id, node_id) DO UPDATE SET classification = excluded.classification, status = excluded.status,
                    version = excluded.version, property_values = excluded.property_values, sources = excluded.sources,
                    archived_by = excluded.archived_by, archived_at = excluded.archived_at, archived_cause = excluded.archived_cause,
                    caused_by = excluded.caused_by, generation = excluded.generation,
                    updated_at = CASE WHEN {NodeContent("t")} IS DISTINCT FROM {NodeContent("excluded")} THEN excluded.updated_at ELSE t.updated_at END
                WHERE ({NodeContent("t")}, t.caused_by, t.generation) IS DISTINCT FROM ({NodeContent("excluded")}, excluded.caused_by, excluded.generation)
                RETURNING t.node_id)
            SELECT x.id AS node_id, x.is_new FROM x JOIN written w ON w.node_id = x.id WHERE x.changed
            """,
            Parameter("u", u),
            Parameter("g", generation),
            Parameter("ids", liveNodes.Select(m => m.NodeId).ToArray()),
            Parameter("classifications", liveNodes.Select(m => m.State!.Classification).ToArray()),
            Parameter("statuses", liveNodes.Select(m => m.State!.Status).ToArray()),
            Parameter("versions", liveNodes.Select(m => m.State!.Version).ToArray()),
            Parameter("values", liveNodes.Select(m => JsonSerializer.Serialize(m.State!.Values, GraphJson.Options)).ToArray()),
            Parameter("sources", liveNodes.Select(m => JsonSerializer.Serialize(m.State!.Sources, GraphJson.Options)).ToArray()),
            TextArray("archived_by", liveNodes.Select(m => m.State!.Archived?.By).ToArray()),
            new NpgsqlParameter("archived_at", NpgsqlDbType.Array | NpgsqlDbType.TimestampTz)
            {
                Value = liveNodes.Select(m => m.State!.Archived is { } archived ? (object)archived.At.ToUniversalTime() : DBNull.Value).ToArray(),
            },
            TextArray("archived_cause", liveNodes.Select(m => m.State!.Archived?.Cause).ToArray()),
            Parameter("caused_by", liveNodes.Select(m => m.State!.CausedBy ?? string.Empty).ToArray()))
            .ToListAsync(ct)).ToDictionary(r => r.NodeId, r => r.IsNew, StringComparer.Ordinal);

        var liveRelations = relationMessages.Where(m => m.State is not null).ToList();
        var writtenRelations = liveRelations.Count == 0 ? [] : (await db.Database.SqlQueryRaw<RelationRow>($"""
            WITH x AS (
                SELECT x.s, x.p, x.o, x.v, t.subject IS NULL AS is_new, t.version IS DISTINCT FROM x.v AS changed
                FROM unnest(@s, @p, @o, @v) AS x(s, p, o, v)
                LEFT JOIN {relations} t ON t.use_case_id = @u AND t.subject = x.s AND t.predicate = x.p AND t.object = x.o),
            written AS (
                INSERT INTO {relations} AS t (use_case_id, subject, predicate, object, version, updated_at, generation)
                SELECT @u, x.s, x.p, x.o, x.v, now(), @g FROM x
                ON CONFLICT (use_case_id, subject, predicate, object) DO UPDATE SET version = excluded.version, generation = excluded.generation,
                    updated_at = CASE WHEN t.version IS DISTINCT FROM excluded.version THEN excluded.updated_at ELSE t.updated_at END
                WHERE (t.version, t.generation) IS DISTINCT FROM (excluded.version, excluded.generation)
                RETURNING t.subject, t.predicate, t.object)
            SELECT x.s AS subject, x.p AS predicate, x.o AS object, x.is_new
            FROM x JOIN written w ON w.subject = x.s AND w.predicate = x.p AND w.object = x.o
            WHERE x.changed
            """,
            [Parameter("u", u), Parameter("g", generation), .. KeyParameters(liveRelations.Select(m => m.Key).ToList()),
                Parameter("v", liveRelations.Select(m => m.State!.Version).ToArray())]).ToListAsync(ct)).ToDictionary(r => r.Key, r => r.IsNew);

        return new GraphChanges
        {
            UseCaseId = u,
            UpsertedNodes = liveNodes.Where(m => writtenNodes.ContainsKey(m.NodeId))
                .Select(m => new NodeUpsertedChange { NodeId = m.NodeId, IsNew = writtenNodes[m.NodeId] })
                .ToList(),
            DeletedNodes = deadNodes.Where(deletedNodes.Contains).Select(id => new NodeDeletedChange { NodeId = id }).ToList(),
            UpsertedRelations = liveRelations.Where(m => writtenRelations.ContainsKey(m.Key))
                .Select(m => new RelationUpsertedChange { Subject = m.Key.Subject, Predicate = m.Key.Predicate, Object = m.Key.Object, IsNew = writtenRelations[m.Key] })
                .ToList(),
            DeletedRelations = deadRelations.Where(deletedRelations.Contains)
                .Select(k => new RelationDeletedChange { Subject = k.Subject, Predicate = k.Predicate, Object = k.Object })
                .ToList(),
        };
    }

    /// <summary>
    /// Upserts the batches with the generation, or for a tombstone deletes them (while read anew: takes them
    /// out of the generation, as <see cref="WriteAsync"/> does); no change reaches the handlers.
    /// </summary>
    private async Task WriteBatchesAsync(Guid u, WriteMode mode, IReadOnlyList<BatchMessage> messages, CancellationToken ct)
    {
        if (messages.Count == 0)
            return;
        var generation = mode.Generation;
        var batches = db.Table<ProjectedBatch>();
        var dead = messages.Where(m => m.State is null).Select(m => m.BatchId).ToArray();
        if (dead.Length > 0 && mode.Rebuilding)
        {
            await db.Database.ExecuteSqlRawAsync(
                $"UPDATE {batches} SET generation = @g - 1 WHERE use_case_id = @u AND generation = @g AND batch_id = ANY(@ids)",
                [Parameter("u", u), Parameter("g", generation), Parameter("ids", dead)], ct);
        }
        else if (dead.Length > 0)
        {
            await db.Database.ExecuteSqlRawAsync($"DELETE FROM {batches} WHERE use_case_id = @u AND batch_id = ANY(@ids)",
                [Parameter("u", u), Parameter("ids", dead)], ct);
        }
        var live = messages.Where(m => m.State is not null).Select(m => m.State!).ToArray();
        if (live.Length == 0)
            return;
        await db.Database.ExecuteSqlRawAsync($"""
            INSERT INTO {batches} AS t (use_case_id, batch_id, app, source, nodes, relations, conflicts, updated_at, generation)
            SELECT @u, x.id, x.app, x.src, x.n, x.r, x.c, now(), @g
            FROM unnest(@ids, @apps, @sources, @nodes, @relations, @conflicts) AS x(id, app, src, n, r, c)
            ON CONFLICT (use_case_id, batch_id) DO UPDATE SET app = excluded.app, source = excluded.source, nodes = excluded.nodes,
                relations = excluded.relations, conflicts = excluded.conflicts, generation = excluded.generation,
                updated_at = CASE WHEN (t.app, t.source, t.nodes, t.relations, t.conflicts)
                    IS DISTINCT FROM (excluded.app, excluded.source, excluded.nodes, excluded.relations, excluded.conflicts)
                    THEN excluded.updated_at ELSE t.updated_at END
            WHERE (t.app, t.source, t.nodes, t.relations, t.conflicts, t.generation)
                IS DISTINCT FROM (excluded.app, excluded.source, excluded.nodes, excluded.relations, excluded.conflicts, excluded.generation)
            """,
            [
                Parameter("u", u),
                Parameter("g", generation),
                Parameter("ids", live.Select(b => b.BatchId).ToArray()),
                Parameter("apps", live.Select(b => b.App ?? string.Empty).ToArray()),
                Parameter("sources", live.Select(b => b.Source ?? string.Empty).ToArray()),
                Parameter("nodes", live.Select(b => b.Nodes).ToArray()),
                Parameter("relations", live.Select(b => b.Relations).ToArray()),
                Parameter("conflicts", live.Select(b => b.Conflicts).ToArray()),
            ], ct);
    }

    /// <summary>The last message of each key, in the order of these last messages.</summary>
    internal static List<T> LastPerKey<T, TKey>(IReadOnlyList<T> messages, Func<T, TKey> key) where TKey : notnull
    {
        var seen = new HashSet<TKey>();
        var last = new List<T>(messages.Count);
        for (var i = messages.Count - 1; i >= 0; i--)
        {
            if (seen.Add(key(messages[i])))
                last.Add(messages[i]);
        }
        last.Reverse();
        return last;
    }

    /// <summary>The use case of a topic the reader reads.</summary>
    private static Guid UseCase(string topic) =>
        UseCaseOf(topic) ?? throw new ArgumentException($"{topic} is no state topic of a use case.", nameof(topic));

    /// <summary>The content of the node row <paramref name="alias"/> as a row value; <c>caused_by</c> is no content.</summary>
    private static string NodeContent(string alias) =>
        $"ROW({alias}.classification, {alias}.status, {alias}.version, {alias}.property_values, {alias}.sources, {alias}.archived_by, {alias}.archived_at, {alias}.archived_cause)";

    /// <summary>The parameter <c>@after</c> of a block after <paramref name="after"/>; none for the first block.</summary>
    private static object[] After(string? after) => after is null ? [] : [Parameter("after", after)];

    /// <summary>The parameters <c>@after_s</c>, <c>@after_p</c>, <c>@after_o</c> of a block after <paramref name="after"/>; none for the first block.</summary>
    private static object[] After(RelationKey? after) => after is not { } key ? []
        : [Parameter("after_s", key.Subject), Parameter("after_p", key.Predicate), Parameter("after_o", key.Object)];

    /// <summary>A text array parameter whose entries may be null.</summary>
    private static NpgsqlParameter TextArray(string name, string?[] values) =>
        new(name, NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = values };

    /// <summary>The relation keys as the arrays <c>@s</c>, <c>@p</c> and <c>@o</c>.</summary>
    private static object[] KeyParameters(IReadOnlyList<RelationKey> keys) =>
    [
        Parameter("s", keys.Select(k => k.Subject).ToArray()),
        Parameter("p", keys.Select(k => k.Predicate).ToArray()),
        Parameter("o", keys.Select(k => k.Object).ToArray()),
    ];

    /// <summary>Runs the handlers, in registration order, on what a batch changed and saves what they changed.</summary>
    private async Task NotifyAsync(GraphChanges changes, CancellationToken ct)
    {
        if (_handlers.Length == 0 || changes.IsEmpty)
            return;
        foreach (var handler in _handlers)
            await handler.OnBatchAppliedAsync(changes, ct);
        // What the handlers changed through the shared DbContext.
        await db.SaveChangesAsync(ct);
    }
}
