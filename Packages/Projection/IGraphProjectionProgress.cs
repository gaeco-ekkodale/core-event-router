// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Gaeco.Graph.Contracts;

namespace Gaeco.Graph.Projection;

/// <summary>How far the projection is behind the state topics. Singleton.</summary>
public interface IGraphProjectionProgress
{
    /// <summary>The latest state; replaced as a whole, so any thread can read it.</summary>
    GraphProjectionProgress Current { get; }

    /// <summary>
    /// Raised after <see cref="Current"/> changed, on the reader's thread: a handler returns at once,
    /// e.g. it only wakes up whoever sends the progress. A handler that throws is logged; the other
    /// handlers and the reader go on.
    /// </summary>
    event EventHandler? Changed;
}

/// <summary>The state of the reader over all its topics.</summary>
public sealed record GraphProjectionProgress
{
    /// <summary>
    /// The state per state topic the reader reads, by topic name (<see cref="GraphTopics.TryParseCurrent"/>
    /// gives the use case). A topic the reader no longer reads leaves it at once, before anything else
    /// happens to the rows of its use case.
    /// </summary>
    public IReadOnlyDictionary<string, GraphTopicProgress> Topics { get; init; } = new Dictionary<string, GraphTopicProgress>();

    /// <summary>
    /// The use cases assigned to the service's Kafka client, as far as the reader has seen them: the ones
    /// it may read, and the only ones it may write to (the event router refuses others). Complete once
    /// <see cref="Listed"/>; a use case assigned later appears within the topic refresh (30 s by default).
    /// </summary>
    /// <remarks>
    /// The tables may hold rows of other use cases: a use case withdrawn, or whose topic is gone, is hidden
    /// and keeps its rows until it is assigned again (then read on) or deleted (then its rows are deleted,
    /// with the handlers). A service filters what it shows and offers by this list.
    /// </remarks>
    public IReadOnlyCollection<Guid> UseCases =>
        [.. Topics.Keys.Select(t => GraphTopics.TryParseCurrent(t, out var useCase) ? useCase : (Guid?)null).OfType<Guid>()];

    /// <summary>
    /// True when the group has assigned the reader its topics and every
    /// topic is <see cref="GraphTopicProgress.CaughtUp"/>; with no use case, true once it is listed.
    /// </summary>
    public bool CaughtUp => Listed && Topics.Values.All(t => t.CaughtUp);

    /// <summary>True while any topic is read anew from its start.</summary>
    public bool Rebuilding => Topics.Values.Any(t => t.Rebuilding);

    /// <summary>The messages not applied yet, over all topics.</summary>
    public long Pending => Topics.Values.Sum(t => t.Pending);

    /// <summary>The error that last restarted the reader; null again once the reader saves.</summary>
    public string? LastError { get; init; }

    /// <summary>
    /// Whether the group has assigned the reader its topics since it started. A test
    /// sets it to build a progress that is <see cref="CaughtUp"/>.
    /// </summary>
    public bool Listed { get; init; }
}

/// <summary>The state of the reader on the state topic of one use case.</summary>
public sealed record GraphTopicProgress
{
    /// <summary>
    /// The read position saved with the data (the checkpoint's next offset): loaded when the reader
    /// assigns the topic, unchanged until it saves again; 0 while nothing is saved.
    /// </summary>
    public long Position { get; init; }

    /// <summary>
    /// Messages not applied yet: the client's cached end of the partition (high watermark) minus
    /// <see cref="Position"/>; 0 when <see cref="CaughtUp"/>. Commit markers count.
    /// </summary>
    public long Pending { get; init; }

    /// <summary>
    /// True while the topic is read anew from its start, until the reader has reached its end and deleted
    /// the rows not on it: no stored position (a new topic), a position the topic does not hold (e.g.
    /// recreated), or unread messages behind a position saved longer ago than <c>delete.retention.ms</c>
    /// of the state topics. Also while an empty topic keeps the rows of its use case. It stays true across
    /// a restart of the reader.
    /// </summary>
    public bool Rebuilding { get; init; }

    /// <summary>
    /// The catch-up rule: true only while <see cref="Position"/> is the end of the committed data
    /// (partition EOF under <c>read_committed</c>). The router writes each fan-out in one transaction,
    /// so everything seen is then complete.
    /// </summary>
    public bool CaughtUp { get; init; }
}
