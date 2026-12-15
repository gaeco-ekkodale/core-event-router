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
using Gaeco.EventRouter.Api.Data;
using Gaeco.EventRouter.Api.Graph;
using Gaeco.EventRouter.Api.Batches;
using Gaeco.Graph.Contracts;
using Gaeco.UseCase.Projection;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using static Gaeco.EventRouter.Api.Graph.GraphPersistence;

namespace Gaeco.EventRouter.Api.Routing;

/// <summary>The values of the <c>status</c> of a <see cref="UseCaseDeletion"/>, in the order they follow.</summary>
public static class UseCaseDeletionStatus
{
    /// <summary>The projection deleted the use case; the routing loop has not taken it up yet.</summary>
    public const string Pending = "pending";

    /// <summary>Its staging batches are rejected; the sources that delivered through it are being withdrawn.</summary>
    public const string Withdrawing = "withdrawing";

    /// <summary>Its sources are withdrawn; its state topic is getting its tombstones.</summary>
    public const string Clearing = "clearing";

    /// <summary>Its state topic has its tombstones and is still to be deleted.</summary>
    public const string Cleared = "cleared";

    public const string Done = "done";
}

/// <summary>
/// Asks the routing loop to take a use case the UseCase projection deleted out of the graph: by a
/// tombstone, or because a rebuild did not find it on the topic. Runs in the projection's transaction
/// (of its batch, or of a block of a rebuild's sweep), so the request is saved with the deletion. Once
/// the projection has caught up, the requests are committed and the loop looks for them.
/// </summary>
public sealed class UseCaseDeletionHandler(RouterDbContext db, TimeProvider clock, DueSteps due) : IUseCaseProjectionHandler
{
    public Task OnCaughtUpAsync(string topic, CancellationToken cancellationToken)
    {
        due.Set(RouterSteps.UseCaseDeletions);
        return Task.CompletedTask;
    }

    public async Task OnBatchAppliedAsync(UseCaseChanges changes, CancellationToken cancellationToken)
    {
        if (changes.DeletedUseCases.Count == 0)
            return;
        var deleted = changes.DeletedUseCases.Select(c => c.UseCaseId).Distinct().ToList();
        // A request the loop has not taken up yet covers a repeated delete.
        var pending = await db.UseCaseDeletions
            .Where(d => deleted.Contains(d.UseCaseId) && d.Status == UseCaseDeletionStatus.Pending)
            .Select(d => d.UseCaseId)
            .ToListAsync(cancellationToken);
        pending.AddRange(db.UseCaseDeletions.Local.Where(d => d.Status == UseCaseDeletionStatus.Pending).Select(d => d.UseCaseId));
        var now = clock.GetUtcNow();
        foreach (var useCase in deleted.Except(pending))
        {
            db.UseCaseDeletions.Add(new UseCaseDeletion
            {
                UseCaseId = useCase,
                Status = UseCaseDeletionStatus.Pending,
                RequestedAt = now,
            });
        }
    }
}

/// <summary>A deletion the routing loop has not finished, with the time its withdrawal is applied at.</summary>
public sealed record OpenDeletion(long Id, Guid UseCase, string Status, DateTimeOffset? DecidedAt, string? Cursor);

/// <summary>The deletions of use cases in the router's database.</summary>
public static class UseCaseDeletions
{
    /// <summary>The module of the decisions about deleted use cases.</summary>
    public const string Module = "core-use-case";

    public const string Reason = "Use case deleted.";

    /// <summary>Who closes the open conflicts opened through a deleted use case.</summary>
    public const string ClosedBy = "usecase-deleted";

    /// <summary>
    /// SQL that is true when the use case in <paramref name="parameter"/> is deleted or being deleted:
    /// a deletion of it is open, or one is done and the UseCase projection does not hold it again. The
    /// projection removes the use case and requests its deletion in one transaction.
    /// </summary>
    public static string DeletedCondition(string parameter) => $"""
        EXISTS (SELECT 1 FROM use_case_deletion d WHERE d.use_case_id = {parameter}
            AND (d.status <> '{UseCaseDeletionStatus.Done}' OR NOT EXISTS (SELECT 1 FROM usecase_use_case u WHERE u.use_case_id = {parameter})))
        """;

    public static async Task<List<OpenDeletion>> OpenAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(
            $"SELECT id, use_case_id, status, decided_at, cursor FROM use_case_deletion WHERE status <> '{UseCaseDeletionStatus.Done}' ORDER BY id", connection);
        var open = new List<OpenDeletion>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            open.Add(new OpenDeletion(reader.GetInt64(0), reader.GetGuid(1), reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetFieldValue<DateTimeOffset>(3), reader.IsDBNull(4) ? null : reader.GetString(4)));
        }
        return open;
    }

    /// <summary>The use cases whose deletion is done and that the UseCase projection does not hold again.</summary>
    private const string DeletedUseCases = $"""
        SELECT DISTINCT d.use_case_id FROM use_case_deletion d
        WHERE d.status = '{UseCaseDeletionStatus.Done}'
            AND NOT EXISTS (SELECT 1 FROM use_case_deletion o WHERE o.use_case_id = d.use_case_id AND o.status <> '{UseCaseDeletionStatus.Done}')
            AND NOT EXISTS (SELECT 1 FROM usecase_use_case u WHERE u.use_case_id = d.use_case_id)
        """;

    /// <summary>
    /// Records the sources that still deliver through a deleted use case in the graph, read from the
    /// provenance of every node and relation, so deleting the use case again finds them. Returns how
    /// many were missing.
    /// </summary>
    /// <remarks>A provenance token is text: its use case part is matched against the use case's text form.</remarks>
    public static async Task<int> RecordLeftOverSourcesAsync(NpgsqlConnection connection, int timeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand($"""
            WITH deleted AS ({DeletedUseCases}),
            tokens AS (SELECT unnest(provenance) AS t FROM node UNION SELECT unnest(provenance) FROM relation)
            INSERT INTO source_use_case (use_case_id, source)
            SELECT d.use_case_id, substr(t, strpos(t, chr({(int)ProvenanceTokens.Separator})) + 1)
            FROM tokens JOIN deleted d ON split_part(t, chr({(int)ProvenanceTokens.Separator}), 1) = d.use_case_id::text
            WHERE strpos(t, chr({(int)ProvenanceTokens.Separator})) > 1
            ON CONFLICT DO NOTHING
            """, connection) { CommandTimeout = timeoutSeconds };
        return await command.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>
    /// The deleted use cases something was left of: a source that delivered through them after their
    /// deletion, and with <paramref name="batches"/> a batch whose <c>BatchApplied</c> went to their topic.
    /// </summary>
    public static Task<List<Guid>> LeftOverAsync(NpgsqlConnection connection, bool batches, CancellationToken cancellationToken) =>
        ListAsync(connection, $"""
            WITH deleted AS ({DeletedUseCases})
            SELECT id FROM (
                SELECT s.use_case_id AS id FROM source_use_case s WHERE s.use_case_id IN (SELECT use_case_id FROM deleted)
                {(batches ? "UNION SELECT u FROM batch, unnest(use_cases) AS u WHERE u IN (SELECT use_case_id FROM deleted)" : string.Empty)}
            ) x GROUP BY id ORDER BY id
            """, [], r => r.GetGuid(0), cancellationToken);

    /// <summary>Requests the use cases' deletion again.</summary>
    public static async Task ReopenAsync(NpgsqlConnection connection, IReadOnlyList<Guid> useCases, DateTimeOffset now, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand($"""
            INSERT INTO use_case_deletion (use_case_id, status, requested_at, nodes, relations, conflicts, batches, rejected_batches, tombstones, topic_deleted)
            SELECT u, '{UseCaseDeletionStatus.Pending}', $2, 0, 0, 0, 0, 0, 0, false FROM unnest($1::uuid[]) AS u
            """, connection);
        command.Parameters.Add(new NpgsqlParameter { Value = useCases.ToArray() });
        command.Parameters.Add(new NpgsqlParameter { Value = now.ToUniversalTime() });
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>The open conflicts opened through the use case, to be closed with it.</summary>
    public static async Task<List<Conflict>> OpenConflictsAsync(NpgsqlConnection connection, Guid useCase, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand($"SELECT body FROM conflict WHERE use_case_id = $1 AND status = '{ConflictStatus.Open}'", connection);
        command.Parameters.Add(new NpgsqlParameter { Value = useCase });
        var conflicts = new List<Conflict>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            if (ConflictJson.Deserialize(reader.GetString(0)) is { } conflict)
                conflicts.Add(conflict);
        }
        return conflicts;
    }

    /// <summary>
    /// Adds the start of a deletion: the use case's staging batches are rejected, so their late events
    /// are ignored, and their staged events dropped; the open conflicts opened through it are
    /// superseded; the withdrawal gets its time.
    /// </summary>
    public static void AddStart(
        NpgsqlBatch batch, OpenDeletion deletion, IReadOnlyList<BatchRow> staging, IReadOnlyList<Conflict> conflicts, DateTimeOffset at)
    {
        var useCase = deletion.UseCase;
        Add(batch, $"DELETE FROM batch_event e USING batch b WHERE b.use_case_id = $1 AND b.status = '{BatchStatus.Staging}' AND e.module = b.module AND e.batch_id = b.batch_id",
            useCase);
        Add(batch, $"UPDATE batch SET status = '{BatchStatus.Rejected}', closed_at = $2, reasons = $3 WHERE use_case_id = $1 AND status = '{BatchStatus.Staging}'",
            useCase, at.ToUniversalTime(), JsonSerializer.Serialize(new[] { Reason }));
        var closed = conflicts
            .Select(c => c with { Status = ConflictStatus.Superseded, ClosedAt = at, ClosedBy = ClosedBy })
            .ToList();
        if (closed.Count > 0)
        {
            Add(batch, "UPDATE conflict c SET status = x.s, body = x.b FROM unnest($1::text[], $2::text[], $3::text[]) AS x(i, s, b) WHERE c.id = x.i",
                closed.Select(c => c.Id).ToArray(), closed.Select(c => c.Status).ToArray(), closed.Select(ConflictJson.Serialize).ToArray());
        }
        Add(batch, $"""
            UPDATE use_case_deletion SET status = '{UseCaseDeletionStatus.Withdrawing}', decided_at = $2, conflicts = $3, rejected_batches = $4
            WHERE id = $1
            """,
            deletion.Id, at.ToUniversalTime(), closed.Count, staging.Count);
    }

    /// <summary>The provenance tokens of the sources that delivered through the use case.</summary>
    public static async Task<string[]> TokensAsync(NpgsqlConnection connection, Guid useCase, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("SELECT source FROM source_use_case WHERE use_case_id = $1 ORDER BY source", connection);
        command.Parameters.Add(new NpgsqlParameter { Value = useCase });
        var tokens = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
            tokens.Add(ProvenanceTokens.Token(useCase, reader.GetString(0)));
        return [.. tokens];
    }

    /// <summary>A page of the nodes a source delivered through the use case, after <paramref name="after"/>.</summary>
    public static Task<List<string>> DeliveredNodesAsync(
        NpgsqlConnection connection, string[] tokens, string? after, int limit, CancellationToken cancellationToken) =>
        ListAsync(connection, "SELECT id FROM node WHERE provenance && $1 AND id > $2 ORDER BY id LIMIT $3",
            [tokens, after ?? string.Empty, limit], r => r.GetString(0), cancellationToken);

    /// <summary>A page of the relations a source asserted through the use case, after <paramref name="after"/>.</summary>
    public static Task<List<RelationKey>> DeliveredRelationsAsync(
        NpgsqlConnection connection, string[] tokens, RelationKey? after, int limit, CancellationToken cancellationToken) =>
        ListAsync(connection, """
            SELECT subject_id, predicate, object_id FROM relation
            WHERE provenance && $1 AND (subject_id, predicate, object_id) > ($2, $3, $4)
            ORDER BY 1, 2, 3 LIMIT $5
            """,
            [tokens, after?.Subject ?? string.Empty, after?.Predicate ?? string.Empty, after?.Object ?? string.Empty, limit],
            r => new RelationKey(r.GetString(0), r.GetString(1), r.GetString(2)), cancellationToken);

    /// <summary>Adds what a page of the withdrawal changed and the tombstones it sent to the deletion's counts.</summary>
    public static void AddWithdrawn(NpgsqlBatch batch, long id, int nodes, int relations, int tombstones) =>
        Add(batch, "UPDATE use_case_deletion SET nodes = nodes + $2, relations = relations + $3, tombstones = tombstones + $4 WHERE id = $1",
            id, nodes, relations, tombstones);

    /// <summary>The use case's sources are withdrawn: its state topic comes next.</summary>
    public static async Task MarkClearingAsync(NpgsqlConnection connection, long id, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand($"UPDATE use_case_deletion SET status = '{UseCaseDeletionStatus.Clearing}', cursor = NULL WHERE id = $1", connection);
        command.Parameters.Add(new NpgsqlParameter { Value = id });
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>A page of the nodes of the classifications the use case's state topic holds, after <paramref name="after"/>.</summary>
    public static Task<List<string>> PublishedNodesAsync(
        NpgsqlConnection connection, Guid useCase, string? after, int limit, CancellationToken cancellationToken) =>
        ListAsync(connection, """
            SELECT n.id FROM node n
            WHERE n.classification IN (SELECT classification FROM published_right WHERE use_case_id = $1) AND n.id > $2
            ORDER BY n.id LIMIT $3
            """, [useCase, after ?? string.Empty, limit], r => r.GetString(0), cancellationToken);

    /// <summary>The classifications the use case's state topic holds.</summary>
    public static Task<List<string>> PublishedClassificationsAsync(NpgsqlConnection connection, Guid useCase, CancellationToken cancellationToken) =>
        ListAsync(connection, "SELECT classification FROM published_right WHERE use_case_id = $1", [useCase], r => r.GetString(0), cancellationToken);

    /// <summary>The ids of the applied batches whose <c>BatchApplied</c> went to the use case's state topic.</summary>
    public static Task<List<string>> PublishedBatchesAsync(NpgsqlConnection connection, Guid useCase, CancellationToken cancellationToken) =>
        ListAsync(connection, $"""
            SELECT DISTINCT batch_id FROM batch WHERE use_cases @> ARRAY[$1] AND status = '{BatchStatus.Applied}' AND NOT single ORDER BY batch_id
            """, [useCase], r => r.GetString(0), cancellationToken);

    /// <summary>Records how far clearing the state topic got.</summary>
    public static async Task AdvanceAsync(NpgsqlConnection connection, long id, string? cursor, int tombstones, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("UPDATE use_case_deletion SET cursor = $2, tombstones = tombstones + $3 WHERE id = $1", connection);
        command.Parameters.Add(new NpgsqlParameter { Value = id });
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)cursor ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });
        command.Parameters.Add(new NpgsqlParameter { Value = tombstones });
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>
    /// The state topic has its tombstones: what the router knew of the use case goes, its batch keys are
    /// counted, and the deletion is cleared, or done when its topic stays.
    /// </summary>
    public static async Task MarkClearedAsync(
        NpgsqlConnection connection, long id, Guid useCase, int batches, int tombstones, bool done, DateTimeOffset now, CancellationToken cancellationToken)
    {
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using var batch = new NpgsqlBatch(connection, transaction);
        Add(batch, "DELETE FROM published_right WHERE use_case_id = $1", useCase);
        Add(batch, "DELETE FROM source_use_case WHERE use_case_id = $1", useCase);
        // Its topic no longer holds their keys.
        Add(batch, "UPDATE batch SET use_cases = array_remove(use_cases, $1) WHERE use_cases @> ARRAY[$1]", useCase);
        Add(batch, """
            UPDATE use_case_deletion SET status = $2, cleared_at = $3, done_at = $4, batches = $5, tombstones = tombstones + $6, cursor = NULL
            WHERE id = $1
            """,
            id, done ? UseCaseDeletionStatus.Done : UseCaseDeletionStatus.Cleared, now.ToUniversalTime(),
            done ? now.ToUniversalTime() : null, batches, tombstones);
        await batch.ExecuteAndReleaseAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);
    }

    public static async Task MarkDoneAsync(NpgsqlConnection connection, long id, bool topicDeleted, DateTimeOffset now, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(
            $"UPDATE use_case_deletion SET status = '{UseCaseDeletionStatus.Done}', done_at = $2, topic_deleted = $3 WHERE id = $1", connection);
        command.Parameters.Add(new NpgsqlParameter { Value = id });
        command.Parameters.Add(new NpgsqlParameter { Value = now.ToUniversalTime() });
        command.Parameters.Add(new NpgsqlParameter { Value = topicDeleted });
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>The counts of a deletion, for its decision.</summary>
    public static async Task<(int Nodes, int Relations, int Conflicts, int Batches, int RejectedBatches, int Tombstones)> CountsAsync(
        NpgsqlConnection connection, long id, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(
            "SELECT nodes, relations, conflicts, batches, rejected_batches, tombstones FROM use_case_deletion WHERE id = $1", connection);
        command.Parameters.Add(new NpgsqlParameter { Value = id });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        return (reader.GetInt32(0), reader.GetInt32(1), reader.GetInt32(2), reader.GetInt32(3), reader.GetInt32(4), reader.GetInt32(5));
    }

    private static async Task<List<T>> ListAsync<T>(
        NpgsqlConnection connection, string sql, object[] parameters, Func<NpgsqlDataReader, T> read, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var parameter in parameters)
            command.Parameters.Add(new NpgsqlParameter { Value = parameter });
        var rows = new List<T>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
            rows.Add(read(reader));
        return rows;
    }
}
