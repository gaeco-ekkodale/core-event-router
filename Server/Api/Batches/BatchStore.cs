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
using Gaeco.EventRouter.Api.Routing;
using Npgsql;
using NpgsqlTypes;
using static Gaeco.EventRouter.Api.Graph.GraphPersistence;

namespace Gaeco.EventRouter.Api.Batches;

/// <summary>The values of the <c>status</c> of a batch row.</summary>
public static class BatchStatus
{
    /// <summary>Collecting its events, until its <c>BatchCompleted</c> arrives; nothing of it is applied.</summary>
    public const string Staging = "staging";

    /// <summary>
    /// Applied in memory and being sent; its graph is not saved yet. After a crash it is applied again
    /// from its staging, with the same time and conflict ids, and sent again.
    /// </summary>
    public const string Sending = "sending";

    public const string Applied = "applied";

    /// <summary>An event broke a rule, or its use case was deleted; nothing of it was applied.</summary>
    public const string Rejected = "rejected";
}

/// <summary>What <see cref="BatchStore.MarkSendingAsync"/> did.</summary>
public enum MarkResult
{
    /// <summary>The batch is sending.</summary>
    Marked,

    /// <summary>Its use case is deleted or being deleted; the batch stays staging.</summary>
    UseCaseDeleted,

    /// <summary>A projection of the rules moved since the batch was checked; it stays staging, to be checked again.</summary>
    RulesMoved,
}

/// <summary>A batch, by the module whose inbox it came from and the id the module gave it.</summary>
public readonly record struct BatchKey(string Module, string BatchId);

/// <summary>What the loop needs to know of a batch to stage or process it.</summary>
/// <param name="Source">The effective source.</param>
/// <param name="Mode">The <c>Mode</c> of its <c>BatchCompleted</c>; null until that arrived.</param>
/// <param name="Reasons">What its <c>BatchCompleted</c> broke; the batch is rejected with them.</param>
/// <param name="DecidedAt">The time it was applied at, from when it is <see cref="BatchStatus.Sending"/>.</param>
/// <param name="ConflictSeed">The number of the next conflict id when it was applied.</param>
public sealed record BatchRow(
    BatchKey Key, string Status, string Source, Guid UseCase, string? Actor, string? Mode, long Staged,
    IReadOnlyList<string> Reasons, DateTimeOffset? DecidedAt = null, long? ConflictSeed = null);

/// <summary>
/// What the inbox messages read at once do to one batch. A batch begins with its first event: that
/// one's source, use case and actor are the batch's. <see cref="Guid.Empty"/> when it named no use case
/// that is a GUID; applying the batch rejects it then.
/// </summary>
public sealed class BatchUpdate(BatchKey key, string source, Guid useCase, string? actor)
{
    public BatchKey Key { get; } = key;
    public string Source { get; } = source;
    public Guid UseCase { get; } = useCase;
    public string? Actor { get; } = actor;

    /// <summary>The <c>Mode</c> of <c>BatchCompleted</c>, set once it arrived.</summary>
    public string? Mode { get; set; }

    /// <summary>Where its <c>BatchCompleted</c> came among those read at once.</summary>
    public int Completion { get; set; }

    /// <summary>What the <c>BatchCompleted</c> broke, e.g. another use case than the batch's events.</summary>
    public List<string> Reasons { get; } = [];

    public List<(string EventId, string EventType, string Body)> Events { get; } = [];

    /// <summary>How many of <see cref="Events"/> were new and staged; a repeated event id counts once.</summary>
    public int Staged { get; set; }
}

/// <summary>A staged event as read back for processing, with its id and the type it arrived with.</summary>
public sealed record StagedRow(long Seq, string EventId, string EventType, string Body);

/// <summary>
/// The batches and their staging table, in bulk: the staged events go in by binary COPY, the other
/// statements into the caller's <see cref="NpgsqlBatch"/>, so staging costs no round trip per event.
/// </summary>
public static class BatchStore
{
    private const string Columns = "module, batch_id, status, source, use_case_id, actor, mode, staged, reasons, decided_at, conflict_seed";

    /// <summary>A staging batch whose <c>BatchCompleted</c> has not arrived; it expires by its <c>last_event_at</c>.</summary>
    private const string Incomplete = $"status = '{BatchStatus.Staging}' AND mode IS NULL";

    /// <summary>
    /// A finished batch that may be forgotten by its <c>closed_at</c>: an applied batch whose
    /// <c>BatchApplied</c> is on a state topic stays, as deleting its use case tombstones that key.
    /// </summary>
    internal const string Forgettable = $"""
        status IN ('{BatchStatus.Applied}', '{BatchStatus.Rejected}') AND (single OR coalesce(cardinality(use_cases), 0) = 0)
        """;

    /// <summary>The batches among <paramref name="keys"/> that have a row.</summary>
    public static async Task<Dictionary<BatchKey, BatchRow>> LoadAsync(
        NpgsqlConnection connection, IReadOnlyCollection<BatchKey> keys, CancellationToken cancellationToken)
    {
        var rows = new Dictionary<BatchKey, BatchRow>();
        if (keys.Count == 0)
            return rows;
        await using var command = new NpgsqlCommand("""
            SELECT b.module, b.batch_id, b.status, b.source, b.use_case_id, b.actor, b.mode, b.staged, b.reasons, b.decided_at, b.conflict_seed
            FROM batch b JOIN unnest($1::text[], $2::text[]) AS k(m, id) ON b.module = k.m AND b.batch_id = k.id
            """, connection);
        command.Parameters.Add(new NpgsqlParameter { Value = keys.Select(k => k.Module).ToArray() });
        command.Parameters.Add(new NpgsqlParameter { Value = keys.Select(k => k.BatchId).ToArray() });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var row = Read(reader);
            rows[row.Key] = row;
        }
        return rows;
    }

    /// <summary>The staging batches whose <c>BatchCompleted</c> arrived, in the order they completed.</summary>
    public static async Task<List<BatchRow>> ReadyAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand($"""
            SELECT {Columns}
            FROM batch WHERE status = '{BatchStatus.Staging}' AND mode IS NOT NULL
            ORDER BY completed_seq
            """, connection);
        return await ReadAllAsync(command, cancellationToken);
    }

    /// <summary>The staging batches of a use case.</summary>
    public static async Task<List<BatchRow>> StagingOfAsync(NpgsqlConnection connection, Guid useCase, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand($"""
            SELECT {Columns}
            FROM batch WHERE status = '{BatchStatus.Staging}' AND use_case_id = $1
            """, connection);
        command.Parameters.Add(new NpgsqlParameter { Value = useCase });
        return await ReadAllAsync(command, cancellationToken);
    }

    /// <summary>
    /// Rejects the staging batches without <c>BatchCompleted</c> whose last event arrived before
    /// <paramref name="before"/>, with <paramref name="reason"/>, and drops their staged events, in one
    /// statement; returns them.
    /// </summary>
    public static async Task<List<BatchRow>> ExpireAsync(
        NpgsqlConnection connection, DateTimeOffset before, DateTimeOffset now, string reason, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand($"""
            WITH expired AS (
                UPDATE batch SET status = '{BatchStatus.Rejected}', closed_at = $2, reasons = $3
                WHERE {Incomplete} AND last_event_at < $1
                RETURNING {Columns}),
            dropped AS (DELETE FROM batch_event e USING expired x WHERE e.module = x.module AND e.batch_id = x.batch_id)
            SELECT {Columns} FROM expired
            """, connection);
        command.Parameters.Add(new NpgsqlParameter { Value = before.ToUniversalTime() });
        command.Parameters.Add(new NpgsqlParameter { Value = now.ToUniversalTime() });
        command.Parameters.Add(new NpgsqlParameter { Value = JsonSerializer.Serialize(new[] { reason }) });
        return await ReadAllAsync(command, cancellationToken);
    }

    /// <summary>
    /// Deletes the seen single changes from before <paramref name="seenBefore"/> and the finished batch
    /// rows closed before <paramref name="closedBefore"/> (<see cref="Forgettable"/>).
    /// </summary>
    public static async Task PruneAsync(
        NpgsqlConnection connection, DateTimeOffset seenBefore, DateTimeOffset closedBefore, CancellationToken cancellationToken)
    {
        await using var batch = new NpgsqlBatch(connection);
        Add(batch, "DELETE FROM seen_event WHERE seen_at < $1", seenBefore.ToUniversalTime());
        Add(batch, $"DELETE FROM batch WHERE {Forgettable} AND closed_at < $1", closedBefore.ToUniversalTime());
        await batch.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>
    /// When <see cref="ExpireAsync"/> or <see cref="PruneAsync"/> find something next: the oldest row of
    /// each kind plus its limit. A kind without rows counts from <paramref name="now"/>, as a row written
    /// later expires later.
    /// </summary>
    public static async Task<DateTimeOffset> NextExpiryAsync(
        NpgsqlConnection connection, DateTimeOffset now, TimeSpan stagingLimit, TimeSpan seenLimit, TimeSpan finishedLimit,
        CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand($"""
            SELECT least(
                coalesce((SELECT min(last_event_at) FROM batch WHERE {Incomplete}), $1) + $2,
                coalesce((SELECT min(seen_at) FROM seen_event), $1) + $3,
                coalesce((SELECT min(closed_at) FROM batch WHERE {Forgettable}), $1) + $4)
            """, connection);
        command.Parameters.Add(new NpgsqlParameter { Value = now.ToUniversalTime() });
        command.Parameters.Add(new NpgsqlParameter { Value = stagingLimit });
        command.Parameters.Add(new NpgsqlParameter { Value = seenLimit });
        command.Parameters.Add(new NpgsqlParameter { Value = finishedLimit });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        return reader.GetFieldValue<DateTimeOffset>(0);
    }

    /// <summary>The batches that were sending when the router stopped, in the order they were applied.</summary>
    public static async Task<List<BatchRow>> SendingAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand($"""
            SELECT {Columns}
            FROM batch WHERE status = '{BatchStatus.Sending}'
            ORDER BY decided_at
            """, connection);
        return await ReadAllAsync(command, cancellationToken);
    }

    /// <summary>
    /// Marks a batch as sending, with what applying it again needs: its time and the next conflict id.
    /// Nothing is marked if its use case is deleted or being deleted
    /// (<see cref="UseCaseDeletions.DeletedCondition"/>), or if the Guideline, Access or Ontology projection
    /// moved away from <paramref name="rules"/>, the positions the batch was checked at (null: not checked
    /// against the projections). The checks and the mark are one statement, so a deletion or a rule
    /// the projections save later comes after the batch.
    /// </summary>
    public static async Task<MarkResult> MarkSendingAsync(
        NpgsqlConnection connection, BatchKey key, Guid useCase, RulesVersion? rules, DateTimeOffset at, long conflictSeed,
        CancellationToken cancellationToken)
    {
        var moved = rules is null ? "false" : $"({RulesVersion.GuidelinesSql}, {RulesVersion.AccessSql}, {RulesVersion.OntologiesSql}) IS DISTINCT FROM ($6, $7, $8)";
        await using var command = new NpgsqlCommand($"""
            WITH deleted AS (SELECT {UseCaseDeletions.DeletedCondition("$5")} AS yes),
            moved AS (SELECT {moved} AS yes),
            marked AS (
                UPDATE batch SET status = '{BatchStatus.Sending}', decided_at = $3, conflict_seed = $4
                WHERE module = $1 AND batch_id = $2 AND status = '{BatchStatus.Staging}'
                    AND NOT (SELECT yes FROM deleted) AND NOT (SELECT yes FROM moved)
                RETURNING 1)
            SELECT (SELECT yes FROM deleted), (SELECT yes FROM moved), (SELECT count(*) FROM marked)
            """, connection);
        command.Parameters.Add(new NpgsqlParameter { Value = key.Module });
        command.Parameters.Add(new NpgsqlParameter { Value = key.BatchId });
        command.Parameters.Add(new NpgsqlParameter { Value = at.ToUniversalTime() });
        command.Parameters.Add(new NpgsqlParameter { Value = conflictSeed });
        command.Parameters.Add(new NpgsqlParameter { Value = useCase });
        if (rules is not null)
        {
            command.Parameters.Add(new NpgsqlParameter { Value = rules.Guidelines });
            command.Parameters.Add(new NpgsqlParameter { Value = rules.Access });
            command.Parameters.Add(new NpgsqlParameter { Value = rules.Ontologies });
        }
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        if (reader.GetBoolean(0))
            return MarkResult.UseCaseDeleted;
        if (reader.GetBoolean(1))
            return MarkResult.RulesMoved;
        if (reader.GetInt64(2) != 1)
            throw new InvalidOperationException($"Batch {key.Module}/{key.BatchId} is no longer staging.");
        return MarkResult.Marked;
    }

    /// <summary>The next staged events of a batch after <paramref name="afterSeq"/>, in arrival order.</summary>
    public static async Task<List<StagedRow>> ReadStagedAsync(
        NpgsqlConnection connection, BatchKey key, long afterSeq, int limit, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("""
            SELECT seq, event_id, event_type, body FROM batch_event
            WHERE module = $1 AND batch_id = $2 AND seq > $3
            ORDER BY seq LIMIT $4
            """, connection);
        command.Parameters.Add(new NpgsqlParameter { Value = key.Module });
        command.Parameters.Add(new NpgsqlParameter { Value = key.BatchId });
        command.Parameters.Add(new NpgsqlParameter { Value = afterSeq });
        command.Parameters.Add(new NpgsqlParameter { Value = limit });
        var rows = new List<StagedRow>(limit);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
            rows.Add(new StagedRow(reader.GetInt64(0), reader.GetString(1), reader.GetString(2), reader.GetString(3)));
        return rows;
    }

    /// <summary>
    /// Stages the events of the updates in arrival order and sets <see cref="BatchUpdate.Staged"/>. An
    /// event id the batch staged before, or earlier in what was read, is left out.
    /// </summary>
    /// <remarks>
    /// The events go in by binary COPY. A repeated event id is rare (a module that sends again), and
    /// COPY cannot skip it: then the COPY is undone to a savepoint and the events inserted with
    /// <c>ON CONFLICT DO NOTHING</c> instead.
    /// </remarks>
    public static async Task StageAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, IReadOnlyCollection<BatchUpdate> updates, CancellationToken cancellationToken)
    {
        // The first of a repeated event id counts.
        var seen = new HashSet<(BatchKey, string)>();
        var rows = new List<(BatchUpdate Update, string EventId, string EventType, string Body)>();
        foreach (var update in updates)
        {
            update.Staged = 0;
            foreach (var (eventId, eventType, body) in update.Events)
            {
                if (seen.Add((update.Key, eventId)))
                    rows.Add((update, eventId, eventType, body));
            }
        }
        if (rows.Count == 0)
            return;

        await transaction.SaveAsync(StageSavepoint, cancellationToken);
        try
        {
            // Synchronous writes: the import buffers, and an await per value costs more than the copy.
            using (var import = connection.BeginBinaryImport("COPY batch_event (module, batch_id, event_id, event_type, body) FROM STDIN (FORMAT BINARY)"))
            {
                foreach (var (update, eventId, eventType, body) in rows)
                {
                    import.StartRow();
                    import.Write(update.Key.Module, NpgsqlDbType.Text);
                    import.Write(update.Key.BatchId, NpgsqlDbType.Text);
                    import.Write(eventId, NpgsqlDbType.Text);
                    import.Write(eventType, NpgsqlDbType.Text);
                    import.Write(body, NpgsqlDbType.Text);
                }
                import.Complete();
            }
            foreach (var row in rows)
                row.Update.Staged++;
            await transaction.ReleaseAsync(StageSavepoint, cancellationToken);
            return;
        }
        catch (PostgresException exception) when (exception.SqlState == PostgresErrorCodes.UniqueViolation)
        {
            await transaction.RollbackAsync(StageSavepoint, cancellationToken);
        }

        await using var command = new NpgsqlCommand("""
            INSERT INTO batch_event (module, batch_id, event_id, event_type, body)
            SELECT m, b, e, t, x.body
            FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[]) WITH ORDINALITY AS x(m, b, e, t, body, n)
            ORDER BY n
            ON CONFLICT DO NOTHING
            RETURNING module, batch_id
            """, connection, transaction);
        command.Parameters.Add(new NpgsqlParameter { Value = rows.Select(r => r.Update.Key.Module).ToArray() });
        command.Parameters.Add(new NpgsqlParameter { Value = rows.Select(r => r.Update.Key.BatchId).ToArray() });
        command.Parameters.Add(new NpgsqlParameter { Value = rows.Select(r => r.EventId).ToArray() });
        command.Parameters.Add(new NpgsqlParameter { Value = rows.Select(r => r.EventType).ToArray() });
        command.Parameters.Add(new NpgsqlParameter { Value = rows.Select(r => r.Body).ToArray() });
        var byKey = updates.ToDictionary(u => u.Key);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
            byKey[new BatchKey(reader.GetString(0), reader.GetString(1))].Staged++;
    }

    private const string StageSavepoint = "stage";

    /// <summary>
    /// Adds what the inbox messages did to the batches: rows, counts and completions. The events are
    /// staged before (<see cref="StageAsync"/>).
    /// </summary>
    public static void AddUpdates(NpgsqlBatch batch, IReadOnlyCollection<BatchUpdate> updates, DateTimeOffset now)
    {
        if (updates.Count == 0)
            return;
        var at = now.ToUniversalTime();

        Add(batch, $"""
            INSERT INTO batch (module, batch_id, single, source, use_case_id, actor, status, staged, started_at, last_event_at, nodes, relations, conflicts, reasons)
            SELECT m, b, false, s, u, a, '{BatchStatus.Staging}', 0, $6, $6, 0, 0, 0, '[]'
            FROM unnest($1::text[], $2::text[], $3::text[], $4::uuid[], $5::text[]) AS x(m, b, s, u, a)
            ON CONFLICT (module, batch_id) DO NOTHING
            """,
            updates.Select(u => u.Key.Module).ToArray(),
            updates.Select(u => u.Key.BatchId).ToArray(),
            updates.Select(u => u.Source).ToArray(),
            updates.Select(u => u.UseCase).ToArray(),
            updates.Select(u => u.Actor).ToArray(),
            at);

        var staged = updates.Where(u => u.Staged > 0).ToList();
        if (staged.Count > 0)
        {
            Add(batch, """
                UPDATE batch SET staged = batch.staged + x.n, last_event_at = $4
                FROM unnest($1::text[], $2::text[], $3::bigint[]) AS x(m, b, n)
                WHERE batch.module = x.m AND batch.batch_id = x.b
                """,
                staged.Select(u => u.Key.Module).ToArray(),
                staged.Select(u => u.Key.BatchId).ToArray(),
                staged.Select(u => (long)u.Staged).ToArray(),
                at);
        }

        // Numbered after every batch completed before, in the order their BatchCompleted came: the routing
        // loop is the only writer.
        var completed = updates.Where(u => u.Mode is not null).OrderBy(u => u.Completion).ToList();
        if (completed.Count > 0)
        {
            Add(batch, $"""
                UPDATE batch SET mode = x.mode, reasons = x.reasons, last_event_at = $5,
                    completed_seq = (SELECT coalesce(max(completed_seq), 0) FROM batch) + x.n
                FROM unnest($1::text[], $2::text[], $3::text[], $4::text[]) WITH ORDINALITY AS x(m, b, mode, reasons, n)
                WHERE batch.module = x.m AND batch.batch_id = x.b AND batch.status = '{BatchStatus.Staging}' AND batch.mode IS NULL
                """,
                completed.Select(u => u.Key.Module).ToArray(),
                completed.Select(u => u.Key.BatchId).ToArray(),
                completed.Select(u => u.Mode!).ToArray(),
                completed.Select(u => JsonSerializer.Serialize(u.Reasons)).ToArray(),
                at);
        }
    }

    /// <summary>
    /// Records how a processed batch ended, with the state topics its <c>BatchApplied</c> went to and the
    /// use case its source delivered through, and drops its staging.
    /// </summary>
    public static void AddFinished(NpgsqlBatch batch, BatchKey key, UnitResult result, DateTimeOffset now)
    {
        Add(batch, """
            UPDATE batch SET status = $3, closed_at = $4, nodes = $5, relations = $6, conflicts = $7, reasons = $8, use_cases = $9
            WHERE module = $1 AND batch_id = $2
            """,
            key.Module, key.BatchId, result.BatchStatus, now.ToUniversalTime(),
            result.Nodes, result.Relations, result.Conflicts, JsonSerializer.Serialize(result.Reasons), result.BatchAppliedTo.ToArray());
        AddSourceUseCases(batch, [result]);
        AddDropStaging(batch, [key]);
    }

    /// <summary>
    /// Records the use case each applied unit's source delivered through: deleting the use case
    /// withdraws the source there. A unit that asserted nothing records it too; it finds nothing to withdraw.
    /// </summary>
    public static void AddSourceUseCases(NpgsqlBatch batch, IReadOnlyCollection<UnitResult> results)
    {
        var pairs = results
            .Where(r => r.BatchStatus == BatchStatus.Applied && r.Unit.Source.Length > 0 && r.Unit.UseCase != Guid.Empty)
            .Select(r => (r.Unit.UseCase, r.Unit.Source))
            .Distinct()
            .ToList();
        if (pairs.Count == 0)
            return;
        Add(batch, """
            INSERT INTO source_use_case (use_case_id, source)
            SELECT * FROM unnest($1::uuid[], $2::text[])
            ON CONFLICT DO NOTHING
            """,
            pairs.Select(p => p.UseCase).ToArray(), pairs.Select(p => p.Source).ToArray());
    }

    /// <summary>Records single changes as batches of one, keyed by their event id.</summary>
    public static void AddSingles(NpgsqlBatch batch, IReadOnlyCollection<UnitResult> results, DateTimeOffset now)
    {
        if (results.Count == 0)
            return;
        var at = now.ToUniversalTime();
        Add(batch, """
            INSERT INTO batch (module, batch_id, single, source, use_case_id, actor, status, staged, started_at, last_event_at, closed_at, nodes, relations, conflicts, reasons)
            SELECT m, b, true, s, u, a, st, 1, $11, $11, $11, n, rel, c, rs
            FROM unnest($1::text[], $2::text[], $3::text[], $4::uuid[], $5::text[], $6::text[], $7::int[], $8::int[], $9::int[], $10::text[])
                AS x(m, b, s, u, a, st, n, rel, c, rs)
            ON CONFLICT (module, batch_id) DO NOTHING
            """,
            results.Select(r => r.Unit.Module).ToArray(),
            results.Select(r => r.Unit.EventId!).ToArray(),
            results.Select(r => r.Unit.Source).ToArray(),
            results.Select(r => r.Unit.UseCase).ToArray(),
            results.Select(r => r.Unit.Actor).ToArray(),
            results.Select(r => r.BatchStatus).ToArray(),
            results.Select(r => r.Nodes).ToArray(),
            results.Select(r => r.Relations).ToArray(),
            results.Select(r => r.Conflicts).ToArray(),
            results.Select(r => JsonSerializer.Serialize(r.Reasons)).ToArray(),
            at);
    }

    private static void AddDropStaging(NpgsqlBatch batch, IReadOnlyCollection<BatchKey> keys) =>
        Add(batch, """
            DELETE FROM batch_event e USING unnest($1::text[], $2::text[]) AS x(m, b)
            WHERE e.module = x.m AND e.batch_id = x.b
            """,
            keys.Select(k => k.Module).ToArray(),
            keys.Select(k => k.BatchId).ToArray());

    private static async Task<List<BatchRow>> ReadAllAsync(NpgsqlCommand command, CancellationToken cancellationToken)
    {
        var rows = new List<BatchRow>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
            rows.Add(Read(reader));
        return rows;
    }

    private static BatchRow Read(NpgsqlDataReader reader) => new(
        new BatchKey(reader.GetString(0), reader.GetString(1)),
        reader.GetString(2),
        reader.GetString(3),
        reader.GetGuid(4),
        reader.IsDBNull(5) ? null : reader.GetString(5),
        reader.IsDBNull(6) ? null : reader.GetString(6),
        reader.GetInt64(7),
        JsonSerializer.Deserialize<string[]>(reader.GetString(8)) ?? [],
        reader.IsDBNull(9) ? null : reader.GetFieldValue<DateTimeOffset>(9),
        reader.IsDBNull(10) ? null : reader.GetInt64(10));
}
