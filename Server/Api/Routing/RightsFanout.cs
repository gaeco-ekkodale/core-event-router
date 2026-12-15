// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Gaeco.EventRouter.Api.Data;
using Gaeco.Access.Contracts;
using Gaeco.Access.Projection;
using Gaeco.UseCase.Projection;
using Npgsql;
using static Gaeco.EventRouter.Api.Graph.GraphPersistence;

namespace Gaeco.EventRouter.Api.Routing;

/// <summary>The stages of a <see cref="FanoutJob"/>: open until its transaction is committed, then done.</summary>
public static class FanoutStage
{
    public const string Open = "open";
    public const string Done = "done";
}

/// <summary>What a <see cref="FanoutTask"/> does to one use case's state topic for one classification.</summary>
public static class FanoutAction
{
    /// <summary>The use case may now read the classification: the states of its nodes and their relations.</summary>
    public const string Send = "send";

    /// <summary>It may read other properties: the states of its nodes again, with what it may read now.</summary>
    public const string Resend = "resend";

    /// <summary>It may no longer read the classification: tombstones for its nodes and their relations.</summary>
    public const string Remove = "remove";
}

/// <summary>
/// Marks a classification whose access rights changed, in the transaction of the Access projection,
/// whose rebuild raises only what differs. The routing loop takes the marks up once the projection has
/// caught up: then they are committed, and every transaction of the AccessService it read is complete
/// (<see cref="RouterProcessor.ProcessRightsChangesAsync"/>).
/// </summary>
public sealed class RightsChangeHandler(RouterDbContext db, TimeProvider clock, DueSteps due) : IAccessProjectionHandler, IUseCaseProjectionHandler
{
    /// <summary>The Access or UseCase projection caught up: the marks it saved are committed.</summary>
    public Task OnCaughtUpAsync(string topic, CancellationToken cancellationToken)
    {
        due.Set(RouterSteps.RightsChanges);
        return Task.CompletedTask;
    }

    public Task OnBatchAppliedAsync(AccessChanges changes, CancellationToken cancellationToken)
    {
        foreach (var change in changes.UpsertedClassificationRights)
            Mark(change.ClassificationIdentifier);
        foreach (var change in changes.DeletedClassificationRights)
            Mark(change.ClassificationIdentifier);
        return Task.CompletedTask;
    }

    /// <summary>A use case the router did not know may already have rights: everything is compared again.</summary>
    public Task OnBatchAppliedAsync(UseCaseChanges changes, CancellationToken cancellationToken)
    {
        if (changes.UpsertedUseCases.Any(c => c.IsNew))
            Mark(RightsFanout.All);
        return Task.CompletedTask;
    }

    private void Mark(string classification)
    {
        if (!db.RightsChanges.Local.Any(c => c.Classification == classification))
            db.RightsChanges.Add(new RightsChange { Classification = classification, CreatedAt = clock.GetUtcNow() });
    }
}

/// <summary>A planned or running <see cref="FanoutJob"/> with its tasks.</summary>
public sealed record OpenFanout(long Id, string Stage, IReadOnlyList<FanoutTask> Tasks);

/// <summary>
/// The rights fan-out in the router's database: the marks of changed rights, what each use case's
/// state topic holds (<see cref="PublishedRight"/>), and the recorded jobs that bring the topics to
/// the rights now.
/// </summary>
public static class RightsFanout
{
    /// <summary>Any classification; also the properties of a classification published in full.</summary>
    public const string All = "*";

    /// <summary>
    /// The marks read, the classifications they mark as changed, and the position the Access
    /// projection saved in the rights topic at the same time (one statement, one snapshot).
    /// </summary>
    public static async Task<(long[] Marks, IReadOnlyList<string> Classifications, long RightsPosition)> MarksAsync(
        NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        long rightsPosition = 0;
        var marks = new List<long>();
        var classifications = new HashSet<string>(StringComparer.Ordinal);
        await using var command = new NpgsqlCommand("""
            SELECT id, classification, (SELECT coalesce(max(next_offset), 0) FROM access_checkpoint WHERE topic = $1)
            FROM rights_change ORDER BY id
            """, connection);
        command.Parameters.Add(new NpgsqlParameter { Value = AccessTopics.ClassificationRights });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            marks.Add(reader.GetInt64(0));
            classifications.Add(reader.GetString(1));
            rightsPosition = reader.GetInt64(2);
        }
        return ([.. marks], [.. classifications.Order(StringComparer.Ordinal)], rightsPosition);
    }

    /// <summary>Every classification that has nodes, rights or a published state: what <see cref="All"/> stands for.</summary>
    public static Task<List<string>> AllClassificationsAsync(NpgsqlConnection connection, CancellationToken cancellationToken) =>
        StringsAsync(connection, """
            SELECT classification FROM (SELECT DISTINCT classification FROM node) n
            UNION SELECT classification FROM published_right
            UNION SELECT DISTINCT classification_identifier FROM access_classification_rights
            ORDER BY 1
            """, null, cancellationToken);

    /// <summary>What the state topics hold of the classifications: per classification, per use case the properties.</summary>
    public static async Task<Dictionary<string, Dictionary<Guid, string[]>>> PublishedAsync(
        NpgsqlConnection connection, IReadOnlyCollection<string> classifications, CancellationToken cancellationToken)
    {
        var published = new Dictionary<string, Dictionary<Guid, string[]>>(StringComparer.Ordinal);
        await using var command = new NpgsqlCommand(
            "SELECT classification, use_case_id, properties FROM published_right WHERE classification = ANY($1)", connection);
        command.Parameters.Add(new NpgsqlParameter { Value = classifications.ToArray() });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            if (!published.TryGetValue(reader.GetString(0), out var byUseCase))
                published[reader.GetString(0)] = byUseCase = [];
            byUseCase[reader.GetGuid(1)] = reader.GetFieldValue<string[]>(2);
        }
        return published;
    }

    /// <summary>
    /// What a use case's state topic needs for a classification: nothing when it holds what the use
    /// case may read now.
    /// </summary>
    public static (string Action, string[]? Properties)? Compare(string[]? published, IReadOnlySet<string>? readable)
    {
        if (readable is null)
            return published is null ? null : (FanoutAction.Remove, null);
        var now = readable.Order(StringComparer.Ordinal).ToArray();
        if (published is null)
            return (FanoutAction.Send, now);
        return published.Order(StringComparer.Ordinal).SequenceEqual(now) ? null : (FanoutAction.Resend, now);
    }

    /// <summary>Starts planning a job, in a transaction that <see cref="EndPlanAsync"/> commits.</summary>
    public static async Task<(NpgsqlTransaction Transaction, long Job)> BeginPlanAsync(
        NpgsqlConnection connection, DateTimeOffset now, CancellationToken cancellationToken)
    {
        var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using var insert = new NpgsqlCommand(
            $"INSERT INTO fanout_job (stage, created_at, tasks, sent) VALUES ('{FanoutStage.Open}', $1, 0, 0) RETURNING id", connection, transaction);
        insert.Parameters.Add(new NpgsqlParameter { Value = now.ToUniversalTime() });
        return (transaction, (long)(await insert.ExecuteScalarAsync(cancellationToken))!);
    }

    /// <summary>Adds planned tasks to the job, numbered from <paramref name="firstSeq"/>.</summary>
    public static async Task AddTasksAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, long job, int firstSeq, IReadOnlyList<FanoutTask> tasks, int timeoutSeconds,
        CancellationToken cancellationToken)
    {
        if (tasks.Count == 0)
            return;
        await using var batch = new NpgsqlBatch(connection, transaction) { Timeout = timeoutSeconds };
        foreach (var chunk in tasks.Select((t, i) => (Task: t, Seq: firstSeq + i)).Chunk(RowsPerStatement))
        {
            Add(batch, """
                INSERT INTO fanout_task (job_id, seq, use_case_id, classification, action, properties)
                SELECT $1, s, u, c, a, CASE WHEN p IS NULL THEN NULL ELSE string_to_array(p, chr(30)) END
                FROM unnest($2::int[], $3::uuid[], $4::text[], $5::text[], $6::text[]) AS x(s, u, c, a, p)
                """,
                job,
                chunk.Select(t => t.Seq).ToArray(),
                chunk.Select(t => t.Task.UseCaseId).ToArray(),
                chunk.Select(t => t.Task.Classification).ToArray(),
                chunk.Select(t => t.Task.Action).ToArray(),
                chunk.Select(t => t.Task.Properties is null ? null : string.Join('\u001e', t.Task.Properties)).ToArray());
        }
        await batch.ExecuteAndReleaseAsync(cancellationToken);
    }

    /// <summary>
    /// Ends the plan: takes the <paramref name="marks"/> it was planned from and commits; without tasks
    /// there is no job. Returns the job.
    /// </summary>
    /// <remarks>
    /// By id, not up to the highest: a mark id comes from a sequence at insert, so a mark with a lower
    /// id can commit after the marks were read. It stays for the next plan.
    /// </remarks>
    public static async Task<long?> EndPlanAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, long job, int tasks, long[] marks, CancellationToken cancellationToken)
    {
        await using (transaction)
        {
            await using var batch = new NpgsqlBatch(connection, transaction);
            Add(batch, tasks == 0 ? "DELETE FROM fanout_job WHERE id = $1" : "UPDATE fanout_job SET tasks = $2 WHERE id = $1", job, tasks);
            Add(batch, "DELETE FROM rights_change WHERE id = ANY($1)", marks);
            await batch.ExecuteAndReleaseAsync(cancellationToken);
            await transaction.CommitAsync(cancellationToken);
        }
        return tasks == 0 ? null : job;
    }

    /// <summary>The job not done yet, with its tasks without their properties; at most one is open at a time.</summary>
    public static async Task<OpenFanout?> OpenAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        long id;
        string stage;
        await using (var command = new NpgsqlCommand($"SELECT id, stage FROM fanout_job WHERE stage <> '{FanoutStage.Done}' ORDER BY id LIMIT 1", connection))
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            if (!await reader.ReadAsync(cancellationToken))
                return null;
            (id, stage) = (reader.GetInt64(0), reader.GetString(1));
        }

        var tasks = new List<FanoutTask>();
        await using (var command = new NpgsqlCommand(
            "SELECT seq, use_case_id, classification, action FROM fanout_task WHERE job_id = $1 ORDER BY seq", connection))
        {
            command.Parameters.Add(new NpgsqlParameter { Value = id });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                tasks.Add(new FanoutTask
                {
                    JobId = id,
                    Seq = reader.GetInt32(0),
                    UseCaseId = reader.GetGuid(1),
                    Classification = reader.GetString(2),
                    Action = reader.GetString(3),
                });
            }
        }
        return new OpenFanout(id, stage, tasks);
    }

    /// <summary>The properties a task's use case may read; read when the task runs, not with the job.</summary>
    public static async Task<IReadOnlySet<string>> PropertiesAsync(NpgsqlConnection connection, FanoutTask task, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("SELECT properties FROM fanout_task WHERE job_id = $1 AND seq = $2", connection);
        command.Parameters.Add(new NpgsqlParameter { Value = task.JobId });
        command.Parameters.Add(new NpgsqlParameter { Value = task.Seq });
        return await command.ExecuteScalarAsync(cancellationToken) is string[] properties
            ? properties.ToHashSet(StringComparer.Ordinal)
            : new HashSet<string>();
    }

    /// <summary>Which of the classifications have nodes.</summary>
    public static async Task<HashSet<string>> WithNodesAsync(
        NpgsqlConnection connection, IReadOnlyList<string> classifications, CancellationToken cancellationToken)
    {
        var found = new HashSet<string>(StringComparer.Ordinal);
        foreach (var chunk in classifications.Chunk(RowsPerStatement))
        {
            // One index probe per classification.
            await using var command = new NpgsqlCommand(
                "SELECT c FROM unnest($1::text[]) AS c WHERE EXISTS (SELECT 1 FROM node WHERE classification = c)", connection);
            command.Parameters.Add(new NpgsqlParameter { Value = chunk });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
                found.Add(reader.GetString(0));
        }
        return found;
    }

    /// <summary>A page of the ids of a classification's nodes after <paramref name="after"/>, in id order.</summary>
    public static Task<List<string>> NodeIdsAsync(NpgsqlConnection connection, string classification, string? after, int limit, CancellationToken cancellationToken) =>
        StringsAsync(connection, "SELECT id FROM node WHERE classification = $1 AND id > $2 ORDER BY id LIMIT $3",
            [classification, after ?? string.Empty, limit], cancellationToken);

    /// <summary>
    /// The job's transaction is committed: in one transaction the state topics' published rights become
    /// what its tasks sent, and the tasks go.
    /// </summary>
    public static async Task FinishAsync(NpgsqlConnection connection, long job, long sent, DateTimeOffset now, int timeoutSeconds, CancellationToken cancellationToken)
    {
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using var batch = new NpgsqlBatch(connection, transaction) { Timeout = timeoutSeconds };
        Add(batch, $"""
            DELETE FROM published_right p USING fanout_task t
            WHERE t.job_id = $1 AND t.action = '{FanoutAction.Remove}' AND p.use_case_id = t.use_case_id AND p.classification = t.classification
            """, job);
        Add(batch, $"""
            INSERT INTO published_right (use_case_id, classification, properties)
            SELECT use_case_id, classification, properties FROM fanout_task WHERE job_id = $1 AND action <> '{FanoutAction.Remove}'
            ON CONFLICT (classification, use_case_id) DO UPDATE SET properties = excluded.properties
            """, job);
        Add(batch, "DELETE FROM fanout_task WHERE job_id = $1", job);
        Add(batch, $"UPDATE fanout_job SET stage = '{FanoutStage.Done}', done_at = $2, sent = $3 WHERE id = $1", job, now.ToUniversalTime(), sent);
        await batch.ExecuteAndReleaseAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);
    }

    private static async Task<List<string>> StringsAsync(
        NpgsqlConnection connection, string sql, object[]? parameters, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var parameter in parameters ?? [])
            command.Parameters.Add(new NpgsqlParameter { Value = parameter });
        var rows = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
            rows.Add(reader.GetString(0));
        return rows;
    }
}
