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

namespace Gaeco.EventRouter.Api.Routing;

/// <summary>What the router is doing.</summary>
public enum RouterPhase
{
    Starting,
    Bootstrapping,
    WaitingForProjections,
    Routing,
    Retrying,
}

/// <summary>
/// The router's recent decisions and what went where since the start, in memory, for the debug UI.
/// A decision is a batch, a single change or a skipped message; the counts weigh a batch by its events.
/// </summary>
public sealed class RouterActivity(TimeProvider clock)
{
    private const int Capacity = 2000;
    private const int RateWindowSeconds = 30;

    private readonly Lock _lock = new();
    private readonly LinkedList<Decision> _recent = new();
    private readonly Dictionary<(string Module, DecisionOutcome Outcome), long> _outcomes = [];
    private readonly Dictionary<string, Counter> _sources = new(StringComparer.Ordinal);
    private readonly Dictionary<string, Counter> _outputs = new(StringComparer.Ordinal);
    private readonly Dictionary<(string From, string To), Counter> _flows = [];
    private readonly Counter _events = new();
    private long _skippedUnknown;
    private long _skippedUnreadable;

    /// <summary>What the loop works on now, for the progress hub.</summary>
    public RouterProgress Progress { get; } = new(clock);

    public RouterPhase Phase { get; private set; } = RouterPhase.Starting;
    public string? PhaseDetail { get; private set; }
    public DateTimeOffset? LastBatchAt { get; private set; }
    public int LastBatchEvents { get; private set; }
    public long LastBatchMs { get; private set; }
    public string? LastError { get; private set; }

    /// <summary>Inbox messages of an event type the router does not know, since the start.</summary>
    public long SkippedUnknown => Interlocked.Read(ref _skippedUnknown);

    /// <summary>
    /// Inbox messages of a known type that could not be read as a change (invalid JSON, a missing
    /// field), since the start.
    /// </summary>
    public long SkippedUnreadable => Interlocked.Read(ref _skippedUnreadable);

    /// <summary>
    /// Raised after <see cref="Phase"/> changed, on the thread that changed it: a handler returns at
    /// once and does not throw.
    /// </summary>
    public event EventHandler? Changed;

    public void SetPhase(RouterPhase phase, string? detail = null)
    {
        var changed = Phase != phase;
        Phase = phase;
        PhaseDetail = detail;
        if (changed)
            Changed?.Invoke(this, EventArgs.Empty);
    }

    public void Failed(string error)
    {
        LastError = error;
        SetPhase(RouterPhase.Retrying, error);
    }

    public void Skipped(int unknown, int unreadable)
    {
        Interlocked.Add(ref _skippedUnknown, unknown);
        Interlocked.Add(ref _skippedUnreadable, unreadable);
    }

    /// <summary>Records a batch read from the inboxes: how many messages came from which module.</summary>
    public void Received(IEnumerable<(string Module, int Count)> received, int total, long milliseconds)
    {
        var now = clock.GetUtcNow();
        lock (_lock)
        {
            foreach (var (module, count) in received)
                Get(_sources, module).Add(now, count);
            _events.Add(now, total);
            if (total > 0)
            {
                LastBatchAt = now;
                LastBatchEvents = total;
                LastBatchMs = milliseconds;
            }
            LastError = null;
        }
    }

    /// <summary>Records decisions and the messages they sent.</summary>
    public void Record(IReadOnlyList<Decision> decisions, IReadOnlyList<OutgoingMessage> sent)
    {
        var now = clock.GetUtcNow();
        lock (_lock)
        {
            foreach (var decision in decisions)
            {
                _recent.AddFirst(decision);
                if (_recent.Count > Capacity)
                    _recent.RemoveLast();
                _outcomes[(decision.Module, decision.Outcome)] = _outcomes.GetValueOrDefault((decision.Module, decision.Outcome)) + decision.Events;
            }
            // The states of a unit are counted without building them.
            var outputs = sent is StateMessages states
                ? states.Outputs
                : sent.GroupBy(m => (m.Origin, m.Topic)).Select(g => (g.Key.Origin, g.Key.Topic, Count: g.Count())).ToList();
            foreach (var (origin, topic, count) in outputs)
            {
                var output = OutputOf(topic);
                Get(_outputs, output).Add(now, count);
                Get(_flows, (origin, output)).Add(now, count);
            }
        }
    }

    /// <summary>The latest decisions first, filtered.</summary>
    public IReadOnlyList<Decision> Recent(string? module, DecisionOutcome? outcome, string? search, int limit)
    {
        lock (_lock)
        {
            return _recent
                .Where(d => module is null || d.Module == module)
                .Where(d => outcome is null || d.Outcome == outcome)
                .Where(d => string.IsNullOrWhiteSpace(search)
                            || (d.Key?.Contains(search, StringComparison.OrdinalIgnoreCase) ?? false)
                            || (d.Reason?.Contains(search, StringComparison.OrdinalIgnoreCase) ?? false)
                            || (d.EventId?.Contains(search, StringComparison.OrdinalIgnoreCase) ?? false)
                            || d.Body.Contains(search, StringComparison.OrdinalIgnoreCase))
                .Take(limit)
                .ToList();
        }
    }

    /// <summary>How many events of each module ended how, since the start.</summary>
    public IReadOnlyList<(string Module, DecisionOutcome Outcome, long Count)> Counts()
    {
        lock (_lock)
            return _outcomes.Select(c => (c.Key.Module, c.Key.Outcome, c.Value)).OrderBy(c => c.Module).ToList();
    }

    public double EventsPerSecond()
    {
        lock (_lock)
            return _events.PerSecond(clock.GetUtcNow());
    }

    public (long Count, double PerSecond, DateTimeOffset? LastAt) Source(string module)
    {
        lock (_lock)
            return Snapshot(_sources.GetValueOrDefault(module));
    }

    /// <summary>What was sent to each output since the start, by its id (see <see cref="OutputOf"/>).</summary>
    public IReadOnlyDictionary<string, (long Count, double PerSecond, DateTimeOffset? LastAt)> Outputs()
    {
        lock (_lock)
            return _outputs.ToDictionary(o => o.Key, o => Snapshot(o.Value), StringComparer.Ordinal);
    }

    public IReadOnlyList<(string From, string To, long Count, double PerSecond)> Flows()
    {
        lock (_lock)
        {
            var now = clock.GetUtcNow();
            return _flows.Select(f => (f.Key.From, f.Key.To, f.Value.Total, f.Value.PerSecond(now))).ToList();
        }
    }

    /// <summary>The id of an output topic: <c>state:{useCase}</c> for the state topic, or the topic itself.</summary>
    public static string OutputOf(string topic) =>
        GraphTopics.TryParseCurrent(topic, out var useCase) ? $"state:{useCase}" : topic;

    private (long, double, DateTimeOffset?) Snapshot(Counter? counter) =>
        counter is null ? (0, 0, null) : (counter.Total, counter.PerSecond(clock.GetUtcNow()), counter.LastAt);

    private static Counter Get<TKey>(Dictionary<TKey, Counter> counters, TKey key) where TKey : notnull
    {
        if (!counters.TryGetValue(key, out var counter))
            counters[key] = counter = new Counter();
        return counter;
    }

    /// <summary>A total, and per second over the last <see cref="RateWindowSeconds"/> seconds.</summary>
    private sealed class Counter
    {
        private readonly long[] _buckets = new long[RateWindowSeconds];
        private readonly long[] _seconds = new long[RateWindowSeconds];

        public long Total { get; private set; }
        public DateTimeOffset? LastAt { get; private set; }

        public void Add(DateTimeOffset at, long count)
        {
            if (count == 0)
                return;
            var second = at.ToUnixTimeSeconds();
            var slot = (int)(second % RateWindowSeconds);
            if (_seconds[slot] != second)
            {
                _seconds[slot] = second;
                _buckets[slot] = 0;
            }
            _buckets[slot] += count;
            Total += count;
            LastAt = at;
        }

        public double PerSecond(DateTimeOffset now)
        {
            var current = now.ToUnixTimeSeconds();
            long sum = 0;
            for (var i = 0; i < RateWindowSeconds; i++)
            {
                if (current - _seconds[i] < RateWindowSeconds)
                    sum += _buckets[i];
            }
            return (double)sum / RateWindowSeconds;
        }
    }
}
