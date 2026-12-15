// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Gaeco.Graph.Projection.Entities;
using Gaeco.UseCase.Projection;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Gaeco.Graph.Contracts;

namespace Gaeco.Graph.Projection.Internal;

/// <summary>The reader's view of the topic of one use case it reads; consumer thread only.</summary>
internal sealed class TopicState(string name)
{
    public string Name { get; } = name;

    /// <summary>The read position saved with the data.</summary>
    public long Next { get; set; }

    /// <summary>Whether the topic is read anew from its start and the rows not on it are not yet deleted.</summary>
    public bool Rebuilding { get; set; }

    /// <summary>Whether the reader read a message of the topic while reading it anew.</summary>
    public bool MessagesRead { get; set; }

    /// <summary>Whether the reader is at the end of the topic and has read nothing since.</summary>
    public bool AtEnd { get; set; }
}

/// <summary>The state topics whose rows the reader keeps hidden, each logged once, across its runs; consumer thread only.</summary>
internal sealed class HiddenUseCases
{
    public HashSet<string> Topics { get; } = new(StringComparer.Ordinal);
}

/// <summary>
/// The topics the consumer group assigns to the reader and revokes from it, for one run of the reader, on
/// the consumer thread: where each topic assigned starts, and the use cases hidden whose topics the reader
/// no longer reads.
/// </summary>
/// <remarks>
/// The start position is set in the rebalance handler, inside the poll; a topic to read anew gets the next
/// generation there, before any of its messages is delivered, and keeps its rows. A state topic revoked
/// (the client no longer sees it, or another member of the group reads it) leaves the progress after the
/// poll; its rows and checkpoint stay, hidden, until the topic is assigned again or the use case no longer
/// exists (<see cref="HiddenGraphUseCases{TDbContext}"/>).
/// </remarks>
internal sealed class TopicAssignments<TDbContext>(
    IServiceScopeFactory scopes,
    GraphProjectionProgressTracker progress,
    ILogger logger,
    KafkaConnectionLog connection,
    IAdminClient admin,
    HiddenUseCases hidden,
    IUseCaseCleanupSignal cleanup,
    TimeSpan requestTimeout,
    Action saved,
    CancellationToken ct) where TDbContext : DbContext
{
    private readonly Dictionary<string, TopicState> _topics = new(StringComparer.Ordinal);

    /// <summary>Partitions assigned that the reader does not read (not partition 0 of a state topic); paused after the poll.</summary>
    private readonly List<TopicPartition> _unread = [];

    /// <summary>Topics assigned at their end, with that end; caught up after the poll unless read on meanwhile.</summary>
    private readonly List<(TopicState Topic, long End)> _assignedAtEnd = [];

    /// <summary>State topics revoked since <see cref="StartBatch"/>.</summary>
    private readonly HashSet<string> _revokedInBatch = new(StringComparer.Ordinal);

    /// <summary>State topics revoked; hidden after the poll.</summary>
    private readonly List<string> _revoked = [];

    /// <summary>The rebalance handler could not set the start positions: the reader starts over.</summary>
    private Exception? _assignFailed;

    /// <summary>
    /// Whether the group has assigned the reader its topics, or the client saw no topic to assign at the
    /// start: the group then calls no handler.
    /// </summary>
    private bool _joined;

    /// <summary>Whether the progress was cut to the topics of this run, once the group has assigned them.</summary>
    private bool _progressCut;

    /// <summary>The topics the reader reads, by name.</summary>
    public IReadOnlyDictionary<string, TopicState> Topics => _topics;

    public bool IsRead(string topic, Partition partition) => partition.Value == 0 && _topics.ContainsKey(topic);

    /// <summary>A batch starts: <see cref="RevokedInBatch"/> counts from here.</summary>
    public void StartBatch() => _revokedInBatch.Clear();

    /// <summary>Whether the state topic was revoked since <see cref="StartBatch"/>: its messages fetched before do not follow the position it got again.</summary>
    public bool RevokedInBatch(string topic) => _revokedInBatch.Contains(topic);

    /// <summary>
    /// At the start: hides each use case with a stored position whose topic the client does not see, e.g.
    /// withdrawn while the service was down. A removal that was interrupted goes on.
    /// </summary>
    public async Task HideInvisibleAsync()
    {
        var visible = VisibleTopics();
        if (visible.Count == 0)
            _joined = true;
        List<GraphCheckpoint> stored;
        await using (var scope = scopes.CreateAsyncScope())
            stored = [.. (await Projector(scope).ReadCheckpointsAsync(ct)).Where(c => GraphProjector<TDbContext>.UseCaseOf(c.Topic) is not null)];
        foreach (var checkpoint in stored.Where(c => !visible.Contains(c.Topic)))
        {
            if (checkpoint.NextOffset == GraphCheckpoints.Clearing)
                await RemoveAsync(checkpoint.Topic, "its removal was interrupted");
            else
                Hide(checkpoint.Topic);
        }
    }

    /// <summary>
    /// The group assigned topics (inside the poll): the start position of each topic the reader reads; the
    /// others start at their end and are paused after the poll. If a position cannot be set, every partition
    /// starts at its end and the reader starts over after the poll.
    /// </summary>
    public IEnumerable<TopicPartitionOffset> OnAssigned(IConsumer<string?, byte[]?> consumer, List<TopicPartition> partitions)
    {
        _joined = true;
        var read = partitions.Where(p => p.Partition.Value == 0 && IsReadable(p.Topic)).ToList();
        var unread = partitions.Except(read).ToList();
        _unread.AddRange(unread);
        foreach (var topic in unread.Where(p => IsReadable(p.Topic)).Select(p => p.Topic).Distinct())
            logger.LogError("{Topic} has more than one partition; the reader reads partition 0 only.", topic);
        Dictionary<TopicPartition, TopicPartitionOffset> positions = [];
        if (read.Count > 0 && _assignFailed is null)
        {
            try
            {
                positions = AssignAsync(consumer, read).GetAwaiter().GetResult();
                connection.Reachable();
            }
            catch (Exception ex)
            {
                _assignFailed = ex;
            }
        }
        return partitions.Select(p => positions.GetValueOrDefault(p) ?? new TopicPartitionOffset(p, Offset.End));
    }

    /// <summary>The group revoked topics (inside the poll); after the poll the reader looks whether they are still visible.</summary>
    public void OnRevoked(IEnumerable<TopicPartition> partitions)
    {
        foreach (var partition in partitions)
        {
            _unread.Remove(partition);
            if (partition.Partition.Value == 0 && _topics.Remove(partition.Topic))
            {
                _revoked.Add(partition.Topic);
                _revokedInBatch.Add(partition.Topic);
            }
        }
    }

    /// <summary>
    /// What the rebalance handlers left for after the poll: restarts if a start position failed, pauses the
    /// partitions the reader does not read, and hides the use cases of the state topics revoked. Returns the
    /// topics assigned at their end, which the reader then takes as caught up.
    /// </summary>
    public async Task<List<TopicState>> AfterRebalanceAsync(IConsumer<string?, byte[]?> consumer)
    {
        if (_assignFailed is { } failed)
            throw new RestartException($"The start positions of the topics assigned could not be set ({failed.Message}).", failed);
        if (_unread.Count > 0)
        {
            var unread = _unread.Where(p => consumer.Assignment.Contains(p)).ToList();
            _unread.Clear();
            if (unread.Count > 0)
                consumer.Pause(unread);
        }
        if (_revoked.Count > 0)
        {
            var revoked = _revoked.ToList();
            _revoked.Clear();
            // A topic revoked and assigned again in the same poll is read on.
            foreach (var topic in revoked.Where(t => !_topics.ContainsKey(t)))
            {
                await using var scope = scopes.CreateAsyncScope();
                // Removed meanwhile: its use case no longer exists.
                if (await Projector(scope).ReadCheckpointAsync(topic, ct) is null)
                    progress.Remove(topic);
                else
                    Hide(topic);
            }
        }
        if (_joined && !_progressCut)
        {
            // The progress kept from the last run: a topic not assigned in this one is not read.
            _progressCut = true;
            progress.RemoveAllExcept(_topics.Keys);
        }
        if (_joined)
            progress.SetListed();
        if (_assignedAtEnd.Count == 0)
            return [];
        var atEnd = _assignedAtEnd.Where(t => _topics.GetValueOrDefault(t.Topic.Name) == t.Topic && t.Topic.Next == t.End).Select(t => t.Topic).ToList();
        _assignedAtEnd.Clear();
        return atEnd;
    }

    /// <summary>
    /// The start position of each topic assigned: the stored position, with a rebuild that was running, or
    /// the start of the topic with the next generation (<see cref="StartPosition.ReadAnewBecause"/>). Fails if
    /// the offsets of a topic cannot be read, e.g. deleted meanwhile; the reader then starts over.
    /// </summary>
    private async Task<Dictionary<TopicPartition, TopicPartitionOffset>> AssignAsync(IConsumer<string?, byte[]?> consumer, List<TopicPartition> partitions)
    {
        await using var scope = scopes.CreateAsyncScope();
        var projector = Projector(scope);
        var assign = new Dictionary<TopicPartition, TopicPartitionOffset>();
        // Taken over only once every position is known: if one fails, every partition starts at its end.
        var assigned = new List<(TopicState Topic, long High)>();
        var topicIds = await TopicIdsAsync(partitions);
        var retainedFrom = RetainedFrom(consumer, partitions);
        foreach (var partition in partitions)
        {
            var topic = new TopicState(partition.Topic);
            if (Watermarks(consumer, partition) is not var (low, high))
                throw new RestartException($"The offsets of {topic.Name} cannot be read.");
            var checkpoint = await projector.ReadCheckpointAsync(topic.Name, ct);
            var topicId = topicIds[topic.Name];
            if (StartPosition.ReadAnewBecause(checkpoint, topicId, low, high, retainedFrom[partition] ?? high) is { } reason)
            {
                logger.Log(checkpoint is null ? LogLevel.Information : LogLevel.Warning, "Reading {Topic} anew from its start: {Reason}.", topic.Name, reason);
                progress.Set(topic.Name, checkpoint?.NextOffset, high - low, rebuilding: true, caughtUp: false);
                await projector.StartRebuildAsync(topic.Name, topicId, low, ct);
                (topic.Next, topic.Rebuilding) = (low, true);
                saved();
            }
            else
            {
                (topic.Next, topic.Rebuilding) = (checkpoint!.NextOffset, checkpoint.Rebuilding);
                // A rebuild that moved past the start of the topic has read messages (or commit markers only).
                topic.MessagesRead = checkpoint.Rebuilding && checkpoint.NextOffset > low;
            }
            assign[partition] = new TopicPartitionOffset(partition, topic.Next);
            assigned.Add((topic, high));
        }
        foreach (var (topic, high) in assigned)
        {
            _topics[topic.Name] = topic;
            hidden.Topics.Remove(topic.Name);
            progress.Set(topic.Name, topic.Next, high - topic.Next, topic.Rebuilding, caughtUp: false);
            if (topic.Next == high)
                _assignedAtEnd.Add((topic, high));
        }
        logger.LogInformation("Graph projection reads {Positions}.", string.Join(", ", assign.Values));
        return assign;
    }

    /// <summary>
    /// The reader does not read the topic: its use case leaves the progress, so the service stops showing
    /// and writing it; its rows and checkpoint stay. The cleanup looks at once whether the use case still exists.
    /// </summary>
    private void Hide(string topic)
    {
        progress.Remove(topic);
        if (hidden.Topics.Add(topic))
        {
            logger.LogInformation("Graph projection does not read {Topic}; it keeps the rows of its use case hidden until the topic is assigned again or the use case is deleted.", topic);
            cleanup.Wake();
        }
    }

    /// <summary>
    /// Deletes the rows of the topic's use case and its checkpoint, with the handlers. The use case leaves
    /// the progress first, so the service stops writing to it at once.
    /// </summary>
    private async Task RemoveAsync(string topic, string reason)
    {
        progress.Remove(topic);
        await using (var scope = scopes.CreateAsyncScope())
        {
            var projector = Projector(scope);
            if (await projector.ReadCheckpointAsync(topic, ct) is not null)
            {
                logger.LogInformation("Removing the use case of {Topic} from the graph projection: {Reason}.", topic, reason);
                await projector.RemoveAsync(topic, ct);
                saved();
            }
        }
        hidden.Topics.Remove(topic);
    }

    /// <summary>Whether the reader reads partition 0 of the topic: a state topic.</summary>
    private static bool IsReadable(string topic) => GraphTopics.TryParseCurrent(topic, out _);

    /// <summary>The state topics the client sees, from the topic list.</summary>
    private HashSet<string> VisibleTopics()
    {
        var visible = admin.GetMetadata(requestTimeout).Topics
            .Where(t => t.Error.Code is not (ErrorCode.UnknownTopicOrPart or ErrorCode.TopicAuthorizationFailed) && GraphTopics.TryParseCurrent(t.Topic, out _))
            .Select(t => t.Topic)
            .ToHashSet(StringComparer.Ordinal);
        connection.Reachable();
        return visible;
    }

    /// <summary>The id of each topic; null for a broker without topic ids. Fails if a topic cannot be described, e.g. deleted meanwhile.</summary>
    private async Task<Dictionary<string, string?>> TopicIdsAsync(List<TopicPartition> partitions)
    {
        if (partitions.Count == 0)
            return [];
        var described = await admin.DescribeTopicsAsync(
            TopicCollection.OfTopicNames(partitions.Select(p => p.Topic)), new DescribeTopicsOptions { RequestTimeout = requestTimeout });
        return described.TopicDescriptions.ToDictionary(
            d => d.Name,
            d => d.TopicId is { } id && (id.MostSignificantBits != 0 || id.LeastSignificantBits != 0) ? id.ToString() : null,
            StringComparer.Ordinal);
    }

    /// <summary>
    /// Per partition the first offset of a message younger than <see cref="StartPosition.DeleteRetention"/>;
    /// null if every message is older.
    /// </summary>
    private Dictionary<TopicPartition, long?> RetainedFrom(IConsumer<string?, byte[]?> consumer, List<TopicPartition> partitions)
    {
        if (partitions.Count == 0)
            return [];
        var since = new Timestamp(DateTimeOffset.UtcNow - StartPosition.DeleteRetention);
        return consumer.OffsetsForTimes(partitions.Select(p => new TopicPartitionTimestamp(p, since)), requestTimeout)
            .ToDictionary(o => o.TopicPartition, o => o.Offset.IsSpecial ? (long?)null : o.Offset.Value);
    }

    /// <summary>
    /// The first and end offset of the partition; null if they cannot be read, e.g. no leader yet, or the
    /// topic deleted meanwhile.
    /// </summary>
    private (long Low, long High)? Watermarks(IConsumer<string?, byte[]?> consumer, TopicPartition partition)
    {
        try
        {
            var offsets = consumer.QueryWatermarkOffsets(partition, requestTimeout);
            return offsets.Low.IsSpecial || offsets.High.IsSpecial ? null : (offsets.Low.Value, offsets.High.Value);
        }
        catch (KafkaException)
        {
            return null;
        }
    }

    private static GraphProjector<TDbContext> Projector(AsyncServiceScope scope) =>
        scope.ServiceProvider.GetRequiredService<GraphProjector<TDbContext>>();
}
