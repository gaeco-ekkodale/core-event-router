// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Gaeco.EventRouter.Api.Routing;
using Gaeco.Graph.Contracts;
using Npgsql;

namespace Gaeco.EventRouter.Api.Graph;

/// <summary>Where the router stands in an inbox partition after a batch.</summary>
public readonly record struct InboxPosition(string Topic, int Partition, long NextOffset, string? TopicId);

/// <summary>A message of the outbox, with its row id; null for a state the graph does not hold or its use case may not read.</summary>
public sealed record OutboxEntry(long Id, OutgoingMessage? Message);

/// <summary>A row of the outbox as saved; a state keeps only its key.</summary>
public sealed record OutboxRow(long Id, string Topic, string Key, string? Value, bool IsState, string EventType, Guid UseCase, string CausedBy, string Origin);

/// <summary>
/// Saves and loads the graph of <see cref="GraphStore"/> and the outbox in the router's database, in
/// bulk: what a transaction writes goes into one <see cref="NpgsqlBatch"/>, one round trip.
/// </summary>
public static class GraphPersistence
{
    // Separates the sources of a relation, or the provenance tokens of a row, in one text value;
    // unnest cannot take an array of arrays. A token holds the unit separator itself.
    private const char SourceSeparator = '\u001e';

    /// <summary>The columns <see cref="ReadNode"/> reads, in its order.</summary>
    public const string NodeColumns = "id, classification, version, state, updated_at, provenance";

    /// <summary>The columns <see cref="ReadRelation"/> reads, in its order.</summary>
    public const string RelationColumns = "subject_id, predicate, object_id, sources, version, updated_at, provenance, removed_by, removed_at";

    /// <summary>Rows per statement: a large batch is saved in several statements, so none of them runs long.</summary>
    public const int RowsPerStatement = 5000;

    /// <summary>
    /// Adds the saving of what changed to the batch: nodes, relations and conflicts as they are now, and
    /// the deleting of the rows of those the store no longer holds.
    /// </summary>
    public static void AddChanges(NpgsqlBatch batch, GraphStore graph, GraphChanges changes)
    {
        foreach (var statement in ChangeStatements(graph, changes))
            statement(batch);
    }

    /// <summary>
    /// Saves what changed in the transaction, one statement of up to <see cref="RowsPerStatement"/> rows
    /// at a time, then the statements of <paramref name="last"/>. A large batch's documents are built a
    /// statement ahead of the one the database runs, not all at once.
    /// </summary>
    public static async Task SaveChangesAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int timeoutSeconds, GraphStore graph, GraphChanges changes,
        Action<NpgsqlBatch> last, CancellationToken cancellationToken)
    {
        NpgsqlBatch? running = null;
        Task? execution = null;
        try
        {
            foreach (var statement in ChangeStatements(graph, changes).Append(last))
            {
                var batch = new NpgsqlBatch(connection, transaction) { Timeout = timeoutSeconds };
                statement(batch);
                if (execution is not null)
                {
                    await execution;
                    await running!.DisposeAsync();
                }
                (running, execution) = (batch, batch.ExecuteAndReleaseAsync(cancellationToken));
            }
            if (execution is not null)
                await execution;
        }
        finally
        {
            if (running is not null)
                await running.DisposeAsync();
        }
    }

    /// <summary>The statements that save what changed, each built when it is reached; the deletes first.</summary>
    private static IEnumerable<Action<NpgsqlBatch>> ChangeStatements(GraphStore graph, GraphChanges changes)
    {
        foreach (var deleted in changes.Relations.Where(k => graph.Relation(k) is null).Chunk(RowsPerStatement))
        {
            yield return batch => Add(batch, """
                DELETE FROM relation r
                USING unnest($1::text[], $2::text[], $3::text[]) AS x(s, p, o)
                WHERE r.subject_id = x.s AND r.predicate = x.p AND r.object_id = x.o
                """,
                deleted.Select(k => k.Subject).ToArray(),
                deleted.Select(k => k.Predicate).ToArray(),
                deleted.Select(k => k.Object).ToArray());
        }

        foreach (var deleted in changes.Nodes.Where(id => graph.Node(id) is null).Chunk(RowsPerStatement))
            yield return batch => Add(batch, "DELETE FROM node WHERE id = ANY($1)", (object)deleted);

        // A node deleted and created anew in one step keeps its row, which then takes the new classification.
        foreach (var nodes in changes.Nodes.Select(graph.Node).OfType<GraphNode>().Chunk(RowsPerStatement))
        {
            yield return batch => Add(batch, """
                INSERT INTO node (id, classification, version, status, state, updated_at, provenance)
                SELECT i, c, v, st, d, t, string_to_array(pr, $8)
                FROM unnest($1::text[], $2::text[], $3::bigint[], $4::text[], $5::text[], $6::timestamptz[], $7::text[])
                    AS x(i, c, v, st, d, t, pr)
                ON CONFLICT (id) DO UPDATE SET
                    classification = excluded.classification,
                    version = excluded.version,
                    status = excluded.status,
                    state = excluded.state,
                    updated_at = excluded.updated_at,
                    provenance = excluded.provenance
                """,
                nodes.Select(n => n.Id).ToArray(),
                nodes.Select(n => n.Classification).ToArray(),
                nodes.Select(n => n.Version).ToArray(),
                nodes.Select(n => n.Status).ToArray(),
                Documents(nodes),
                nodes.Select(n => n.UpdatedAt.ToUniversalTime()).ToArray(),
                nodes.Select(n => string.Join(SourceSeparator, ProvenanceTokens.Of(n.Provenance))).ToArray(),
                SourceSeparator.ToString());
        }

        foreach (var relations in changes.Relations.Select(graph.Relation).OfType<GraphRelation>().Chunk(RowsPerStatement))
        {
            yield return batch => Add(batch, """
                INSERT INTO relation (subject_id, predicate, object_id, provenance, sources, version, updated_at, removed_by, removed_at)
                SELECT s, p, o, string_to_array(pr, $8), string_to_array(src, $8), v, t, rb, ra
                FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::bigint[], $7::timestamptz[], $9::text[], $10::timestamptz[])
                    AS x(s, p, o, pr, src, v, t, rb, ra)
                ON CONFLICT (subject_id, predicate, object_id) DO UPDATE SET
                    sources = excluded.sources,
                    provenance = excluded.provenance,
                    version = excluded.version,
                    updated_at = excluded.updated_at,
                    removed_by = excluded.removed_by,
                    removed_at = excluded.removed_at
                """,
                relations.Select(r => r.Key.Subject).ToArray(),
                relations.Select(r => r.Key.Predicate).ToArray(),
                relations.Select(r => r.Key.Object).ToArray(),
                relations.Select(r => string.Join(SourceSeparator, ProvenanceTokens.Of(r.Provenance))).ToArray(),
                relations.Select(r => string.Join(SourceSeparator, r.Sources)).ToArray(),
                relations.Select(r => r.Version).ToArray(),
                relations.Select(r => r.UpdatedAt.ToUniversalTime()).ToArray(),
                SourceSeparator.ToString(),
                relations.Select(r => r.Removed?.By).ToArray(),
                relations.Select(r => r.Removed?.At.ToUniversalTime()).ToArray());
        }

        foreach (var conflicts in changes.Conflicts.Select(graph.Conflict).OfType<Conflict>().Chunk(RowsPerStatement))
        {
            yield return batch => Add(batch, """
                INSERT INTO conflict (id, seq, use_case_id, node_id, status, body, created_at, kind, caused_by)
                SELECT * FROM unnest($1::text[], $2::bigint[], $3::uuid[], $4::text[], $5::text[], $6::text[], $7::timestamptz[], $8::text[], $9::text[])
                ON CONFLICT (id) DO UPDATE SET status = excluded.status, body = excluded.body
                """,
                conflicts.Select(c => c.Id).ToArray(),
                conflicts.Select(c => GraphStore.SeqOf(c.Id)).ToArray(),
                conflicts.Select(c => c.UseCase).ToArray(),
                conflicts.Select(c => c.Node).ToArray(),
                conflicts.Select(c => c.Status).ToArray(),
                conflicts.Select(ConflictJson.Serialize).ToArray(),
                conflicts.Select(c => c.CreatedAt.ToUniversalTime()).ToArray(),
                conflicts.Select(c => c.Kind).ToArray(),
                conflicts.Select(c => c.CausedBy).ToArray());
        }
    }

    /// <summary>The documents of the nodes, in their order; written in parallel, as they only read.</summary>
    private static string[] Documents(GraphNode[] nodes)
    {
        var documents = new string[nodes.Length];
        Parallel.For(0, nodes.Length, i => documents[i] = NodeDocument.Write(nodes[i]));
        return documents;
    }

    /// <summary>Adds messages to the outbox under <paramref name="batchId"/>, in order; a state only by its key.</summary>
    public static void AddOutbox(NpgsqlBatch batch, Guid batchId, IReadOnlyList<OutgoingMessage> messages)
    {
        foreach (var chunk in messages.Chunk(RowsPerStatement))
            AddOutboxChunk(batch, batchId, chunk);
    }

    private static void AddOutboxChunk(NpgsqlBatch batch, Guid batchId, OutgoingMessage[] messages)
    {
        Add(batch, """
            INSERT INTO outbox (batch, topic, key, value, is_state, event_type, use_case_id, caused_by, origin)
            SELECT $1, t, k, v, s, et, u, c, o
            FROM unnest($2::text[], $3::text[], $4::text[], $5::boolean[], $6::text[], $7::uuid[], $8::text[], $9::text[])
                WITH ORDINALITY AS x(t, k, v, s, et, u, c, o, n)
            ORDER BY n
            """,
            batchId,
            messages.Select(m => m.Topic).ToArray(),
            messages.Select(m => m.Key).ToArray(),
            messages.Select(m => m.IsState ? null : m.Value).ToArray(),
            messages.Select(m => m.IsState).ToArray(),
            messages.Select(m => m.EventType).ToArray(),
            messages.Select(m => m.UseCase).ToArray(),
            messages.Select(m => m.CausedBy).ToArray(),
            messages.Select(m => m.Origin).ToArray());
    }

    public static void AddCheckpoints(NpgsqlBatch batch, IReadOnlyCollection<InboxPosition> positions, DateTimeOffset now)
    {
        if (positions.Count == 0)
            return;
        Add(batch, """
            INSERT INTO inbox_checkpoint (topic, partition, next_offset, topic_id, updated_at)
            SELECT t, p, n, i, $5 FROM unnest($1::text[], $2::int[], $3::bigint[], $4::text[]) AS x(t, p, n, i)
            ON CONFLICT (topic, partition) DO UPDATE
                SET next_offset = excluded.next_offset, topic_id = excluded.topic_id, updated_at = excluded.updated_at
                WHERE (inbox_checkpoint.next_offset, inbox_checkpoint.topic_id) IS DISTINCT FROM (excluded.next_offset, excluded.topic_id)
            """,
            positions.Select(p => p.Topic).ToArray(),
            positions.Select(p => p.Partition).ToArray(),
            positions.Select(p => p.NextOffset).ToArray(),
            positions.Select(p => p.TopicId).ToArray(),
            now.ToUniversalTime());
    }

    /// <summary>Records single changes as processed; an event id counts per module, as each module has its own inbox.</summary>
    public static void AddSeen(NpgsqlBatch batch, IReadOnlyCollection<(string Module, string EventId)> events, DateTimeOffset now)
    {
        if (events.Count == 0)
            return;
        Add(batch, """
            INSERT INTO seen_event (module, event_id, seen_at)
            SELECT m, e, $3 FROM unnest($1::text[], $2::text[]) AS x(m, e) ON CONFLICT DO NOTHING
            """,
            events.Select(e => e.Module).ToArray(), events.Select(e => e.EventId).ToArray(), now.ToUniversalTime());
    }

    /// <summary>Which of the single changes were processed before.</summary>
    public static async Task<HashSet<(string Module, string EventId)>> SeenAsync(
        NpgsqlConnection connection, IReadOnlyCollection<(string Module, string EventId)> events, CancellationToken cancellationToken)
    {
        var seen = new HashSet<(string, string)>();
        if (events.Count == 0)
            return seen;

        await using var command = new NpgsqlCommand("""
            SELECT s.module, s.event_id FROM seen_event s
            JOIN unnest($1::text[], $2::text[]) AS x(m, e) ON s.module = x.m AND s.event_id = x.e
            """, connection);
        command.Parameters.Add(new NpgsqlParameter { Value = events.Select(e => e.Module).ToArray() });
        command.Parameters.Add(new NpgsqlParameter { Value = events.Select(e => e.EventId).ToArray() });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
            seen.Add((reader.GetString(0), reader.GetString(1)));
        return seen;
    }

    /// <summary>
    /// What the outbox still holds, oldest first. Loads into <paramref name="graph"/> what its states
    /// are built from: their nodes and relations, and the classifications of the relations' ends.
    /// </summary>
    public static async Task<List<OutboxRow>> ReadOutboxAsync(
        NpgsqlConnection connection, GraphStore graph, int limit, CancellationToken cancellationToken)
    {
        var rows = new List<OutboxRow>();
        await using (var command = new NpgsqlCommand("""
            SELECT id, topic, key, value, is_state, event_type, use_case_id, caused_by, origin
            FROM outbox ORDER BY id LIMIT $1
            """, connection))
        {
            command.Parameters.Add(new NpgsqlParameter { Value = limit });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                rows.Add(new OutboxRow(reader.GetInt64(0), reader.GetString(1), reader.GetString(2), reader.IsDBNull(3) ? null : reader.GetString(3),
                    reader.GetBoolean(4), reader.GetString(5), reader.GetGuid(6), reader.GetString(7), reader.GetString(8)));
            }
        }

        var nodes = new List<string>();
        var relations = new List<RelationKey>();
        foreach (var row in rows.Where(r => r.IsState))
        {
            if (!GraphKeys.TryParse(row.Key, out var parsed))
                continue;
            if (parsed.Kind == GraphKeys.NodeKind)
                nodes.Add(parsed.Parts[0]);
            else if (parsed.Kind == GraphKeys.RelationKind)
                relations.Add(new RelationKey(parsed.Parts[0], parsed.Parts[1], parsed.Parts[2]));
        }
        await EnsureNodesAsync(connection, graph, nodes, cancellationToken);
        await EnsureRelationsAsync(connection, graph, relations, cancellationToken);
        await EnsureClassificationsAsync(connection, graph, relations.SelectMany(r => new[] { r.Subject, r.Object }), cancellationToken);
        return rows;
    }

    /// <param name="timeoutSeconds">A large batch leaves as many rows as it changed nodes and relations.</param>
    public static async Task DeleteOutboxAsync(NpgsqlConnection connection, Guid batchId, int timeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("DELETE FROM outbox WHERE batch = $1", connection) { CommandTimeout = timeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { Value = batchId });
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    public static async Task DeleteOutboxAsync(NpgsqlConnection connection, IReadOnlyCollection<long> ids, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("DELETE FROM outbox WHERE id = ANY($1)", connection);
        command.Parameters.Add(new NpgsqlParameter { Value = ids.ToArray() });
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>Continues the store's conflict ids after the highest one ever saved.</summary>
    public static async Task ContinueConflictIdsAsync(NpgsqlConnection connection, GraphStore graph, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("SELECT coalesce(max(seq), 0) FROM conflict", connection);
        graph.ContinueConflictIds((long)(await command.ExecuteScalarAsync(cancellationToken))!);
    }

    /// <summary>
    /// Loads the nodes the store does not know yet, with their open conflicts; of the ones the database
    /// does not hold, the store learns they are absent. What the store holds is never replaced: it may
    /// hold changes not saved yet.
    /// </summary>
    public static async Task EnsureNodesAsync(
        NpgsqlConnection connection, GraphStore graph, IEnumerable<string> ids, CancellationToken cancellationToken)
    {
        var missing = ids.Where(id => !string.IsNullOrEmpty(id) && !graph.Knows(id)).Distinct(StringComparer.Ordinal).ToList();
        if (missing.Count == 0)
            return;

        // A batch sets many values with the same setter; one instance each is enough.
        var setters = new Dictionary<ValueSetter, ValueSetter>();
        ValueSetter Share(ValueSetter setter) => setters.TryAdd(setter, setter) ? setter : setters[setter];

        foreach (var chunk in missing.Chunk(RowsPerStatement))
        {
            var found = new List<string>(chunk.Length);
            await using (var command = new NpgsqlCommand(
                $"SELECT {NodeColumns} FROM node WHERE id = ANY($1)", connection))
            {
                command.Parameters.Add(new NpgsqlParameter { Value = chunk });
                await using var reader = await command.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    var node = ReadNode(reader, graph, Share);
                    graph.Load(node);
                    found.Add(node.Id);
                }
            }
            foreach (var id in chunk.Except(found, StringComparer.Ordinal))
                graph.Absent(id);
            if (found.Count == 0)
                continue;

            await using (var command = new NpgsqlCommand(
                $"SELECT body FROM conflict WHERE status = '{ConflictStatus.Open}' AND node_id = ANY($1)", connection))
            {
                command.Parameters.Add(new NpgsqlParameter { Value = found.ToArray() });
                await using var reader = await command.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    if (ConflictJson.Deserialize(reader.GetString(0)) is { } conflict && graph.Conflict(conflict.Id) is null)
                        graph.Load(conflict);
                }
            }
        }
    }

    /// <summary>Loads the relations the store does not know yet; as <see cref="EnsureNodesAsync"/>.</summary>
    public static async Task EnsureRelationsAsync(
        NpgsqlConnection connection, GraphStore graph, IEnumerable<RelationKey> keys, CancellationToken cancellationToken)
    {
        var missing = keys.Where(k => !graph.Knows(k)).Distinct().ToList();
        foreach (var chunk in missing.Chunk(RowsPerStatement))
        {
            var wanted = chunk.ToHashSet();
            // By the subject, the first column of the key's index; a join on all three ends in a hash join over the table.
            await using (var command = new NpgsqlCommand($"SELECT {RelationColumns} FROM relation WHERE subject_id = ANY($1)", connection))
            {
                command.Parameters.Add(new NpgsqlParameter { Value = chunk.Select(k => k.Subject).Distinct(StringComparer.Ordinal).ToArray() });
                await using var reader = await command.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    var key = new RelationKey(reader.GetString(0), reader.GetString(1), reader.GetString(2));
                    if (!wanted.Remove(key))
                        continue;
                    graph.Load(ReadRelation(reader, graph));
                }
            }
            foreach (var key in wanted)
                graph.Absent(key);
        }
    }

    /// <summary>
    /// Loads what deleting the nodes reads: every relation from and to them, withdrawn and removed ones
    /// included, the subjects of those relations, which a relation leaving changes, and the
    /// classifications of their objects, for who gets the tombstones.
    /// </summary>
    public static async Task EnsureDeletionAsync(
        NpgsqlConnection connection, GraphStore graph, IReadOnlyCollection<string> ids, CancellationToken cancellationToken)
    {
        if (ids.Count == 0)
            return;
        await LoadRelationsAtAsync(connection, graph, ids, cancellationToken);
        var keys = ids.SelectMany(graph.RelationsAt).Select(r => r.Key).ToList();
        await EnsureNodesAsync(connection, graph, keys.Select(k => k.Subject), cancellationToken);
        await EnsureClassificationsAsync(connection, graph, keys.Select(k => k.Object), cancellationToken);
    }

    /// <summary>Loads a conflict whatever its status, with its node (and relation); a resolve from the debug UI starts with it.</summary>
    public static async Task EnsureConflictAsync(NpgsqlConnection connection, GraphStore graph, string id, CancellationToken cancellationToken)
    {
        if (graph.Conflict(id) is null)
        {
            await using var command = new NpgsqlCommand("SELECT body FROM conflict WHERE id = $1", connection);
            command.Parameters.Add(new NpgsqlParameter { Value = id });
            if (await command.ExecuteScalarAsync(cancellationToken) is string body && ConflictJson.Deserialize(body) is { } conflict)
                graph.Load(conflict);
        }
        if (graph.Conflict(id) is { } loaded)
        {
            await EnsureNodesAsync(connection, graph, [loaded.Node], cancellationToken);
            if (loaded is { Kind: ConflictKind.Relation, Predicate: { } predicate, Object: { } @object })
                await EnsureRelationsAsync(connection, graph, [new RelationKey(loaded.Node, predicate, @object)], cancellationToken);
        }
    }

    /// <summary>
    /// Loads the classification of the nodes the store cannot tell yet, without loading the nodes: the
    /// other ends of relations, for who may read them.
    /// </summary>
    public static async Task EnsureClassificationsAsync(
        NpgsqlConnection connection, GraphStore graph, IEnumerable<string> ids, CancellationToken cancellationToken)
    {
        var missing = ids.Where(id => !string.IsNullOrEmpty(id) && !graph.KnowsClassification(id)).Distinct(StringComparer.Ordinal).ToList();
        foreach (var chunk in missing.Chunk(RowsPerStatement))
        {
            await using var command = new NpgsqlCommand("SELECT id, classification FROM node WHERE id = ANY($1)", connection);
            command.Parameters.Add(new NpgsqlParameter { Value = chunk });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
                graph.KnowClassification(reader.GetString(0), reader.GetString(1));
        }
    }

    /// <summary>
    /// Loads what a source delivered through a use case: the nodes it asserted there with their open
    /// conflicts, the relations it asserted there with their subjects and the classifications of their
    /// objects. A snapshot batch of the source replaces all of it. One query each, through the provenance index,
    /// read as it streams; what the store knows already stays as it is.
    /// </summary>
    public static async Task EnsureSourceAsync(
        NpgsqlConnection connection, GraphStore graph, Guid useCase, string source, CancellationToken cancellationToken)
    {
        var setters = new Dictionary<ValueSetter, ValueSetter>();
        ValueSetter Share(ValueSetter setter) => setters.TryAdd(setter, setter) ? setter : setters[setter];
        var token = new[] { ProvenanceTokens.Token(useCase, source) };

        await using (var command = new NpgsqlCommand($"SELECT {NodeColumns} FROM node WHERE provenance @> $1", connection))
        {
            command.Parameters.Add(new NpgsqlParameter { Value = token });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                if (!graph.Knows(reader.GetString(0)))
                    graph.Load(ReadNode(reader, graph, Share));
            }
        }
        await using (var command = new NpgsqlCommand($"""
            SELECT c.body FROM conflict c JOIN node n ON n.id = c.node_id
            WHERE c.status = '{ConflictStatus.Open}' AND n.provenance @> $1
            """, connection))
        {
            command.Parameters.Add(new NpgsqlParameter { Value = token });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                if (ConflictJson.Deserialize(reader.GetString(0)) is { } conflict && graph.Conflict(conflict.Id) is null)
                    graph.Load(conflict);
            }
        }

        var subjects = new List<string>();
        var objects = new List<string>();
        await using (var command = new NpgsqlCommand($"SELECT {RelationColumns} FROM relation WHERE provenance @> $1", connection))
        {
            command.Parameters.Add(new NpgsqlParameter { Value = token });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var key = new RelationKey(reader.GetString(0), reader.GetString(1), reader.GetString(2));
                if (graph.Knows(key))
                    continue;
                var relation = ReadRelation(reader, graph);
                graph.Load(relation);
                subjects.Add(relation.Key.Subject);
                objects.Add(relation.Key.Object);
            }
        }
        await EnsureNodesAsync(connection, graph, subjects, cancellationToken);
        await EnsureClassificationsAsync(connection, graph, objects, cancellationToken);
    }

    /// <summary>Reads a node of a query that selects <see cref="NodeColumns"/>.</summary>
    public static GraphNode ReadNode(NpgsqlDataReader reader, GraphStore graph, Func<ValueSetter, ValueSetter> setters)
    {
        var node = new GraphNode
        {
            Id = graph.Pool(reader.GetString(0)),
            Classification = graph.Pool(reader.GetString(1)),
            Version = reader.GetInt64(2),
            UpdatedAt = reader.GetFieldValue<DateTimeOffset>(4),
        };
        NodeDocument.Read(reader.GetString(3), node, graph.Pool, setters);
        ProvenanceTokens.Read(reader.GetFieldValue<string[]>(5), node.Provenance, graph.Pool);
        return node;
    }

    /// <summary>
    /// The nodes most recently changed, delivered through a use case (by its provenance tokens) and of a classification when given,
    /// whose id or a current value contains <paramref name="search"/> ignoring case; at most <paramref name="limit"/>.
    /// For the debug API; the nodes are loaded into <paramref name="graph"/>, a store of its own.
    /// </summary>
    public static async Task<List<GraphNode>> FindNodesAsync(
        NpgsqlConnection connection, GraphStore graph, Guid? useCase, string? classification, string? search, int limit,
        CancellationToken cancellationToken)
    {
        var term = string.IsNullOrWhiteSpace(search) ? null : search;
        // The documents escape non-ASCII characters and a few others, so only a plain term narrows them in the database.
        var plain = term is not null && term.All(c => char.IsAsciiLetterOrDigit(c) || " -_./:,;()@#".Contains(c));
        await using var command = new NpgsqlCommand($"""
            SELECT {NodeColumns} FROM node
            WHERE ($1::text IS NULL OR EXISTS (SELECT 1 FROM unnest(provenance) p WHERE starts_with(p, $1 || chr(31))))
              AND ($2::text IS NULL OR classification = $2)
              AND ($3::text IS NULL OR id ILIKE $3 OR state ILIKE $3)
            ORDER BY updated_at DESC
            """, connection);
        command.Parameters.Add(new NpgsqlParameter { Value = useCase is { } id ? id.ToString("D") : DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });
        command.Parameters.Add(new NpgsqlParameter { Value = string.IsNullOrWhiteSpace(classification) ? DBNull.Value : (object)classification, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });
        command.Parameters.Add(new NpgsqlParameter
        {
            Value = plain ? (object)("%" + term!.Replace(@"\", @"\\").Replace("%", @"\%").Replace("_", @"\_") + "%") : DBNull.Value,
            NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text,
        });

        var found = new List<GraphNode>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (found.Count < limit && await reader.ReadAsync(cancellationToken))
        {
            var node = ReadNode(reader, graph, setter => setter);
            if (term is null
                || node.Id.Contains(term, StringComparison.OrdinalIgnoreCase)
                || node.Properties.Values.Any(p => p.HasValue && (p.Value?.Contains(term, StringComparison.OrdinalIgnoreCase) ?? false)))
            {
                graph.Load(node);
                found.Add(node);
            }
        }
        return found;
    }

    /// <summary>
    /// Loads the relations at the nodes, outgoing and incoming, withdrawn and removed ones included unless
    /// <paramref name="existingOnly"/>; for reading, e.g. by the debug API.
    /// </summary>
    public static async Task LoadRelationsAtAsync(
        NpgsqlConnection connection, GraphStore graph, IReadOnlyCollection<string> ids, CancellationToken cancellationToken, bool existingOnly = false)
    {
        await using var command = new NpgsqlCommand(
            $"SELECT {RelationColumns} FROM relation WHERE (subject_id = ANY($1) OR object_id = ANY($1)){(existingOnly ? " AND cardinality(sources) > 0 AND removed_by IS NULL" : "")}",
            connection);
        command.Parameters.Add(new NpgsqlParameter { Value = ids.ToArray() });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var relation = ReadRelation(reader, graph);
            if (!graph.Knows(relation.Key))
                graph.Load(relation);
        }
    }

    /// <summary>Reads a relation of a query that selects <see cref="RelationColumns"/>.</summary>
    public static GraphRelation ReadRelation(NpgsqlDataReader reader, GraphStore graph)
    {
        var relation = new GraphRelation
        {
            Key = new RelationKey(graph.Pool(reader.GetString(0)), graph.Pool(reader.GetString(1)), graph.Pool(reader.GetString(2))),
            Version = reader.GetInt64(4),
            UpdatedAt = reader.GetFieldValue<DateTimeOffset>(5),
        };
        foreach (var source in reader.GetFieldValue<string[]>(3))
            relation.Sources.Add(graph.Pool(source));
        ProvenanceTokens.Read(reader.GetFieldValue<string[]>(6), relation.Provenance, graph.Pool);
        if (!reader.IsDBNull(7))
            relation.Removed = new RelationRemoval(graph.Pool(reader.GetString(7)), reader.GetFieldValue<DateTimeOffset>(8));
        return relation;
    }

    /// <summary>
    /// Runs the batch, then drops its statements. The pooled connection keeps the reader of the batch
    /// it ran last, and with it every parameter (for a graph batch, the documents of all its nodes), until it
    /// runs the next one.
    /// </summary>
    public static async Task ExecuteAndReleaseAsync(this NpgsqlBatch batch, CancellationToken cancellationToken)
    {
        try
        {
            await batch.ExecuteNonQueryAsync(cancellationToken);
        }
        finally
        {
            batch.BatchCommands.Clear();
        }
    }

    /// <summary>
    /// One statement, one parameter per value. A single array argument has to be passed as
    /// <c>(object)array</c>, or C# spreads a <c>string[]</c> into one parameter per element.
    /// </summary>
    public static void Add(NpgsqlBatch batch, string sql, params object?[] values)
    {
        var command = new NpgsqlBatchCommand(sql);
        foreach (var value in values)
            command.Parameters.Add(new NpgsqlParameter { Value = value ?? DBNull.Value });
        batch.BatchCommands.Add(command);
    }
}
