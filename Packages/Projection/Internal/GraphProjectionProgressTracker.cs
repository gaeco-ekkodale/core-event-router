// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Microsoft.Extensions.Logging;

namespace Gaeco.Graph.Projection.Internal;

/// <summary>Keeps <see cref="GraphProjectionProgress"/>; written by the reader, read from any thread.</summary>
internal sealed class GraphProjectionProgressTracker(ILogger<GraphProjectionProgressTracker> logger) : IGraphProjectionProgress
{
    private readonly Lock _lock = new();
    private GraphProjectionProgress _current = new();

    public GraphProjectionProgress Current => Volatile.Read(ref _current);

    public event EventHandler? Changed;

    /// <summary>Sets the state of a topic; a null <paramref name="position"/> or <paramref name="pending"/> keeps the last one.</summary>
    public void Set(string topic, long? position, long? pending, bool rebuilding, bool caughtUp)
    {
        lock (_lock)
        {
            var last = _current.Topics.GetValueOrDefault(topic);
            var next = new GraphTopicProgress
            {
                Position = position ?? last?.Position ?? 0,
                Pending = caughtUp ? 0 : Math.Max(0, pending ?? last?.Pending ?? 0),
                Rebuilding = rebuilding,
                CaughtUp = caughtUp,
            };
            if (next == last)
                return;
            var topics = new Dictionary<string, GraphTopicProgress>(_current.Topics, StringComparer.Ordinal) { [topic] = next };
            Volatile.Write(ref _current, _current with { Topics = topics });
        }
        Notify();
    }

    /// <summary>Drops a topic the reader no longer reads: its use case is hidden or deleted.</summary>
    public void Remove(string topic)
    {
        lock (_lock)
        {
            if (!_current.Topics.ContainsKey(topic))
                return;
            var topics = new Dictionary<string, GraphTopicProgress>(_current.Topics, StringComparer.Ordinal);
            topics.Remove(topic);
            Volatile.Write(ref _current, _current with { Topics = topics });
        }
        Notify();
    }

    /// <summary>Drops every topic but <paramref name="topics"/>: those the reader reads in this run.</summary>
    public void RemoveAllExcept(IEnumerable<string> topics)
    {
        var keep = topics.ToHashSet(StringComparer.Ordinal);
        lock (_lock)
        {
            if (_current.Topics.Keys.All(keep.Contains))
                return;
            var kept = _current.Topics.Where(t => keep.Contains(t.Key)).ToDictionary(t => t.Key, t => t.Value, StringComparer.Ordinal);
            Volatile.Write(ref _current, _current with { Topics = kept });
        }
        Notify();
    }

    /// <summary>The reader starts over: not listed, no topic caught up; positions and the last error stay.</summary>
    public void Restart()
    {
        lock (_lock)
        {
            if (!_current.Listed && _current.Topics.Values.All(t => !t.CaughtUp))
                return;
            var topics = _current.Topics.ToDictionary(t => t.Key, t => t.Value with { CaughtUp = false }, StringComparer.Ordinal);
            Volatile.Write(ref _current, _current with { Topics = topics, Listed = false });
        }
        Notify();
    }

    /// <summary>The group has assigned the reader its topics.</summary>
    public void SetListed()
    {
        lock (_lock)
        {
            if (_current.Listed)
                return;
            Volatile.Write(ref _current, _current with { Listed = true });
        }
        Notify();
    }

    /// <summary>Sets or clears the error that last restarted the reader.</summary>
    public void SetError(string? error)
    {
        lock (_lock)
        {
            if (_current.LastError == error)
                return;
            Volatile.Write(ref _current, _current with { LastError = error });
        }
        Notify();
    }

    /// <summary>Tells every subscriber; one that throws is logged and keeps neither the others nor the reader from going on.</summary>
    private void Notify()
    {
        if (Changed is not { } changed)
            return;
        foreach (var subscriber in changed.GetInvocationList().Cast<EventHandler>())
        {
            try
            {
                subscriber(this, EventArgs.Empty);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "A subscriber of the graph projection progress failed.");
            }
        }
    }
}
