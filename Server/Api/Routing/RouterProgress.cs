// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Collections;
using Gaeco.EventRouter.Api.Batches;

namespace Gaeco.EventRouter.Api.Routing;

/// <summary>Where a batch is on its way through the router.</summary>
public enum BatchStep
{
    /// <summary>Collecting its events until its <c>BatchCompleted</c>; <see cref="BatchProgress.Done"/> counts the staged ones.</summary>
    Staging,

    /// <summary>Checking its events against the rules and applying them in memory.</summary>
    Checking,

    /// <summary>Applying it again from its staging after a restart or a failed step, without checking.</summary>
    Applying,

    /// <summary>Sending its states and <c>BatchApplied</c> in one transaction, while its graph is written.</summary>
    Sending,

    /// <summary>Sent; waiting for its graph to be saved.</summary>
    Saving,

    /// <summary>Saved and done.</summary>
    Applied,

    /// <summary>Checked and rejected; nothing of it was applied.</summary>
    Rejected,

    /// <summary>A step of it failed; the router tries again.</summary>
    Failed,
}

/// <summary>A batch as the progress hub reports it.</summary>
/// <param name="Done">Events staged or checked, or messages sent, depending on <paramref name="Step"/>.</param>
/// <param name="Total">What <paramref name="Done"/> counts towards, if known.</param>
public sealed record BatchProgress(string Module, string BatchId, Guid UseCase, BatchStep Step, long Done, long? Total);

/// <summary>A deleted use case the router is removing: <c>clearing</c>, <c>sending</c> its tombstones or <c>deletingTopic</c>.</summary>
public sealed record UseCaseDeletionProgress(Guid UseCase, string Step, long Tombstones);

/// <summary>
/// What the routing loop is working on, for the progress hub: the batches being staged, checked, sent
/// and saved, and the use case being deleted. Written by the loop, read from any thread.
/// </summary>
/// <remarks>
/// A finished batch stays for <see cref="FinishedKeptFor"/>, so that a client sees how it ended. A
/// batch that receives no event for <see cref="StagingQuietAfter"/> is left out until it does: its
/// module may have stopped sending, and the debug UI lists it under the batches anyway. A one-shot
/// timer at the earliest of these moments removes the batch and raises <see cref="Changed"/>.
/// </remarks>
public sealed class RouterProgress(TimeProvider clock)
{
    public static readonly TimeSpan FinishedKeptFor = TimeSpan.FromSeconds(10);
    public static readonly TimeSpan StagingQuietAfter = TimeSpan.FromSeconds(30);

    private readonly Lock _lock = new();
    private readonly Dictionary<BatchKey, (BatchProgress Batch, DateTimeOffset At)> _batches = [];
    private UseCaseDeletionProgress? _deletion;
    private BatchKey? _sending;
    private long _sent;

    /// <summary>Removes the batches whose time is up; due at <see cref="_expiresAt"/>.</summary>
    private ITimer? _expiry;
    private DateTimeOffset? _expiresAt;

    /// <summary>
    /// Raised after <see cref="Snapshot"/> changed, on the thread that changed it: a handler returns at
    /// once and does not throw.
    /// </summary>
    public event EventHandler? Changed;

    /// <summary>Events of the batch were staged; <paramref name="staged"/> is its total so far.</summary>
    public void Staged(BatchKey key, Guid useCase, long staged) =>
        Set(key, useCase, BatchStep.Staging, staged, null);

    /// <summary>The batch was closed without being processed: its use case was deleted.</summary>
    public void Closed(BatchKey key)
    {
        bool removed;
        lock (_lock)
            removed = _batches.Remove(key);
        if (removed)
            OnChanged();
    }

    /// <summary>The batch reached <paramref name="step"/>.</summary>
    public void Step(BatchKey key, Guid useCase, BatchStep step, long done, long? total) =>
        Set(key, useCase, step, done, total);

    /// <summary>The batch checked or applied <paramref name="count"/> more events.</summary>
    public void Checked(BatchKey key, long count)
    {
        lock (_lock)
        {
            if (!_batches.TryGetValue(key, out var entry))
                return;
            Put(key, entry.Batch with { Done = entry.Batch.Done + count });
        }
        OnChanged();
    }

    /// <summary>
    /// The batch's messages are being sent: counts each one the producer takes from the returned list.
    /// </summary>
    public IReadOnlyList<OutgoingMessage> Sending(BatchKey key, Guid useCase, IReadOnlyList<OutgoingMessage> messages)
    {
        lock (_lock)
        {
            _sending = key;
            Interlocked.Exchange(ref _sent, 0);
        }
        Set(key, useCase, BatchStep.Sending, 0, messages.Count);
        return new Counted(messages, () =>
        {
            Interlocked.Increment(ref _sent);
            OnChanged();
        });
    }

    /// <summary>All of the batch's messages are with the broker.</summary>
    public void Sent(BatchKey key)
    {
        lock (_lock)
        {
            if (_sending == key)
                _sending = null;
            if (!_batches.TryGetValue(key, out var entry) || entry.Batch.Step != BatchStep.Sending)
                return;
            Put(key, entry.Batch with { Step = BatchStep.Saving, Done = entry.Batch.Total ?? entry.Batch.Done });
        }
        OnChanged();
    }

    /// <summary>The batch ended as <paramref name="step"/> (<see cref="BatchStep.Applied"/>, <see cref="BatchStep.Rejected"/> or <see cref="BatchStep.Failed"/>).</summary>
    public void Finished(BatchKey key, BatchStep step)
    {
        lock (_lock)
        {
            if (_sending == key)
                _sending = null;
            if (!_batches.TryGetValue(key, out var entry))
                return;
            Put(key, entry.Batch with { Step = step });
        }
        OnChanged();
    }

    /// <summary>A deleted use case reached <paramref name="step"/>; <c>null</c> once it is done.</summary>
    public void Deleting(Guid? useCase, string step = "clearing", long tombstones = 0)
    {
        var deletion = useCase is { } id ? new UseCaseDeletionProgress(id, step, tombstones) : null;
        lock (_lock)
        {
            if (deletion == _deletion)
                return;
            _deletion = deletion;
        }
        OnChanged();
    }

    /// <summary>The batches worth showing now, and the use case being deleted.</summary>
    public (IReadOnlyList<BatchProgress> Batches, UseCaseDeletionProgress? Deletion) Snapshot()
    {
        lock (_lock)
        {
            Prune(clock.GetUtcNow());
            var batches = _batches
                .OrderBy(pair => pair.Key.Module, StringComparer.Ordinal)
                .ThenBy(pair => pair.Key.BatchId, StringComparer.Ordinal)
                .Select(pair => _sending == pair.Key && pair.Value.Batch.Step == BatchStep.Sending
                    ? pair.Value.Batch with { Done = Interlocked.Read(ref _sent) }
                    : pair.Value.Batch)
                .ToList();
            return (batches, _deletion);
        }
    }

    private void Set(BatchKey key, Guid useCase, BatchStep step, long done, long? total)
    {
        lock (_lock)
            Put(key, new BatchProgress(key.Module, key.BatchId, useCase, step, done, total));
        OnChanged();
    }

    /// <summary>Writes the batch as of now; sets the timer earlier if the batch's time is up first. Under the lock.</summary>
    private void Put(BatchKey key, BatchProgress batch)
    {
        var now = clock.GetUtcNow();
        _batches[key] = (batch, now);
        if (KeptFor(batch.Step) is not { } kept || _expiresAt <= now + kept)
            return;
        _expiresAt = now + kept;
        _expiry ??= clock.CreateTimer(_ => Expire(), null, Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
        _expiry.Change(kept, Timeout.InfiniteTimeSpan);
    }

    /// <summary>Removes the batches whose time is up and sets the timer to the next one.</summary>
    private void Expire()
    {
        bool removed;
        lock (_lock)
        {
            var now = clock.GetUtcNow();
            removed = Prune(now);
            _expiresAt = _batches.Values.Select(e => e.At + KeptFor(e.Batch.Step)).Min();
            if (_expiresAt is { } next)
                _expiry?.Change(next - now, Timeout.InfiniteTimeSpan);
        }
        if (removed)
            OnChanged();
    }

    /// <summary>Removes the batches whose time is up; under the lock. A quiet staging batch comes back with its next event.</summary>
    private bool Prune(DateTimeOffset now)
    {
        var removed = false;
        foreach (var (key, entry) in _batches.ToList())
        {
            if (now - entry.At >= KeptFor(entry.Batch.Step))
                removed |= _batches.Remove(key);
        }
        return removed;
    }

    /// <summary>How long a batch stays in the step without a change; null for as long as it takes.</summary>
    private static TimeSpan? KeptFor(BatchStep step) => step switch
    {
        BatchStep.Applied or BatchStep.Rejected => FinishedKeptFor,
        BatchStep.Staging => StagingQuietAfter,
        _ => null,
    };

    private void OnChanged() => Changed?.Invoke(this, EventArgs.Empty);

    /// <summary>The messages as they are, counting each one read.</summary>
    private sealed class Counted(IReadOnlyList<OutgoingMessage> inner, Action read) : IReadOnlyList<OutgoingMessage>
    {
        public int Count => inner.Count;

        public OutgoingMessage this[int index]
        {
            get
            {
                read();
                return inner[index];
            }
        }

        public IEnumerator<OutgoingMessage> GetEnumerator()
        {
            foreach (var message in inner)
            {
                read();
                yield return message;
            }
        }

        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
    }
}
