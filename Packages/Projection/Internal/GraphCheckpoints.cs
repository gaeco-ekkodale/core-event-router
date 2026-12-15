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
using Gaeco.Graph.Projection.Entities;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using static Gaeco.Graph.Projection.Internal.ProjectionDb;

namespace Gaeco.Graph.Projection.Internal;

/// <summary>Another reader wrote the checkpoint since this one read it.</summary>
internal sealed class CheckpointConflictException(string topic)
    : Exception($"Another reader moved the read position of {topic}; one reader per database.");

/// <summary>How a batch is written: with the generation of its topic, and whether the topic is read anew.</summary>
internal readonly record struct WriteMode(long Generation, bool Rebuilding);

/// <summary>The generation and the rebuild mark of a checkpoint the reader moved.</summary>
internal sealed class WriteModeRow
{
    [Column("generation")]
    public long Generation { get; set; }

    [Column("rebuilding")]
    public bool Rebuilding { get; set; }
}

/// <summary>
/// The read positions, one row per topic and partition. A move is conditional on the position the reader
/// last saw, so two readers on one database never both save a batch: the second one fails with
/// <see cref="CheckpointConflictException"/>, rolls back and starts over.
/// </summary>
internal sealed class GraphCheckpoints(DbContext db, string consumerGroup)
{
    /// <summary>
    /// The position while the rows of a use case are deleted: outside every partition, so a reader that
    /// takes the topic up after an interrupted removal reads it anew.
    /// </summary>
    public const long Clearing = -1;

    public Task<GraphCheckpoint?> ReadAsync(string topic, CancellationToken ct) =>
        db.Set<GraphCheckpoint>().AsNoTracking().SingleOrDefaultAsync(c => c.Topic == topic && c.Partition == 0, ct);

    /// <summary>Every stored read position, one per topic the projection holds.</summary>
    public Task<List<GraphCheckpoint>> ReadAllAsync(CancellationToken ct) =>
        db.Set<GraphCheckpoint>().AsNoTracking().Where(c => c.Partition == 0).OrderBy(c => c.Topic).ToListAsync(ct);

    /// <summary>Sets the position to <see cref="Clearing"/>, creating the checkpoint if there is none.</summary>
    public Task MarkClearingAsync(string topic, CancellationToken ct) => SetAsync(topic, Clearing, ct);

    /// <summary>Sets the position to <paramref name="next"/>, creating the checkpoint if there is none.</summary>
    public Task SetAsync(string topic, long next, CancellationToken ct) =>
        db.Database.ExecuteSqlRawAsync($"""
            INSERT INTO {db.Table<GraphCheckpoint>()} (topic, partition, next_offset, generation, rebuilding, consumer_group, updated_at)
            VALUES (@topic, 0, @next, 0, false, @group, now())
            ON CONFLICT (topic, partition) DO UPDATE SET next_offset = excluded.next_offset, consumer_group = excluded.consumer_group, updated_at = excluded.updated_at
            """, [Parameter("topic", topic), Parameter("next", next), Parameter("group", consumerGroup)], ct);

    /// <summary>
    /// Starts reading the topic <paramref name="topicId"/> anew at <paramref name="start"/>: the next
    /// generation, and <see cref="GraphCheckpoint.Rebuilding"/> until <see cref="FinishRebuildAsync"/>.
    /// Creates the checkpoint if there is none.
    /// </summary>
    public Task StartRebuildAsync(string topic, string? topicId, long start, CancellationToken ct) =>
        db.Database.ExecuteSqlRawAsync($"""
            INSERT INTO {db.Table<GraphCheckpoint>()} AS t (topic, partition, topic_id, next_offset, generation, rebuilding, consumer_group, updated_at)
            VALUES (@topic, 0, @topicId, @next, 1, true, @group, now())
            ON CONFLICT (topic, partition) DO UPDATE SET topic_id = excluded.topic_id, next_offset = excluded.next_offset, generation = t.generation + 1,
                rebuilding = true, consumer_group = excluded.consumer_group, updated_at = excluded.updated_at
            """, [Parameter("topic", topic), new NpgsqlParameter<string?>("topicId", topicId), Parameter("next", start), Parameter("group", consumerGroup)], ct);

    /// <summary>Moves the read position from <paramref name="from"/> to <paramref name="next"/>; returns how to write the batch.</summary>
    /// <exception cref="CheckpointConflictException">The checkpoint is no longer at <paramref name="from"/>.</exception>
    public async Task<WriteMode> MoveAsync(string topic, long from, long next, CancellationToken ct)
    {
        var moved = await db.Database.SqlQueryRaw<WriteModeRow>($"""
            UPDATE {db.Table<GraphCheckpoint>()} SET next_offset = @next, consumer_group = @group, updated_at = now()
            WHERE topic = @topic AND partition = 0 AND next_offset = @from
            RETURNING generation, rebuilding
            """, Parameter("topic", topic), Parameter("next", next), Parameter("group", consumerGroup), Parameter("from", from)).ToListAsync(ct);
        return moved.Count == 1 ? new WriteMode(moved[0].Generation, moved[0].Rebuilding) : throw new CheckpointConflictException(topic);
    }

    /// <summary>Ends reading the topic anew, at the read position <paramref name="at"/>.</summary>
    /// <exception cref="CheckpointConflictException">The checkpoint is no longer at <paramref name="at"/>.</exception>
    public async Task FinishRebuildAsync(string topic, long at, CancellationToken ct)
    {
        var finished = await db.Database.ExecuteSqlRawAsync($"""
            UPDATE {db.Table<GraphCheckpoint>()} SET rebuilding = false, consumer_group = @group, updated_at = now()
            WHERE topic = @topic AND partition = 0 AND next_offset = @at
            """, [Parameter("topic", topic), Parameter("group", consumerGroup), Parameter("at", at)], ct);
        if (finished == 0)
            throw new CheckpointConflictException(topic);
    }

    /// <summary>Deletes the read position of a topic whose rows are gone.</summary>
    /// <exception cref="CheckpointConflictException">The checkpoint is no longer at <see cref="Clearing"/>.</exception>
    public async Task DeleteAsync(string topic, CancellationToken ct)
    {
        var deleted = await db.Database.ExecuteSqlRawAsync(
            $"DELETE FROM {db.Table<GraphCheckpoint>()} WHERE topic = @topic AND partition = 0 AND next_offset = @clearing",
            [Parameter("topic", topic), Parameter("clearing", Clearing)], ct);
        if (deleted == 0)
            throw new CheckpointConflictException(topic);
    }
}
