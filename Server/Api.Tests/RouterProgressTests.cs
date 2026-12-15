// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Gaeco.EventRouter.Api.Progress;
using Gaeco.EventRouter.Api.Routing;
using Gaeco.EventRouter.Api.Batches;
using Gaeco.Access.Projection;
using Gaeco.Guideline.Projection;
using Gaeco.Ontology.Projection;
using Gaeco.UseCase.Projection;

namespace Gaeco.EventRouter.Api.Tests;

using static Gaeco.EventRouter.Api.Tests.TestGraph;

/// <summary>What the progress hub reports of the batches, the deletions and the projections.</summary>
public sealed class RouterProgressTests
{
    private readonly ManualClock _clock = new();
    private static readonly BatchKey Key = new("app-excelimport", "r1");

    private RouterProgress Progress() => new(_clock);

    [Fact]
    public void AStagingBatch_ShowsItsEventsSoFar_AndIsLeftOutOnceItIsQuiet()
    {
        var progress = Progress();
        progress.Staged(Key, UseCase, 120);
        progress.Staged(Key, UseCase, 230);

        Assert.Equal(new BatchProgress("app-excelimport", "r1", UseCase, BatchStep.Staging, 230, null), Assert.Single(progress.Snapshot().Batches));

        _clock.Advance(RouterProgress.StagingQuietAfter);
        Assert.Empty(progress.Snapshot().Batches);
    }

    [Fact]
    public void ABatch_IsChecked_Sent_Saved_AndKeptForAWhileOnceApplied()
    {
        var progress = Progress();
        progress.Step(Key, UseCase, BatchStep.Checking, 0, 10);
        progress.Checked(Key, 4);
        Assert.Equal((BatchStep.Checking, 4L, (long?)10), Only(progress));

        var messages = progress.Sending(Key, UseCase, [Message("a"), Message("b"), Message("c")]);
        using (var reading = messages.GetEnumerator())
        {
            reading.MoveNext();
            reading.MoveNext();
            Assert.Equal((BatchStep.Sending, 2L, (long?)3), Only(progress));
        }

        progress.Sent(Key);
        Assert.Equal((BatchStep.Saving, 3L, (long?)3), Only(progress));

        progress.Finished(Key, BatchStep.Applied);
        Assert.Equal((BatchStep.Applied, 3L, (long?)3), Only(progress));
        _clock.Advance(RouterProgress.FinishedKeptFor);
        Assert.Empty(progress.Snapshot().Batches);
    }

    [Fact]
    public void AFailedBatch_StaysUntilItsNextStep()
    {
        var progress = Progress();
        progress.Step(Key, UseCase, BatchStep.Checking, 0, 10);
        progress.Finished(Key, BatchStep.Failed);
        _clock.Advance(TimeSpan.FromMinutes(5));
        Assert.Equal(BatchStep.Failed, Only(progress).Step);

        progress.Step(Key, UseCase, BatchStep.Checking, 0, 10);
        Assert.Equal(BatchStep.Checking, Only(progress).Step);
    }

    [Fact]
    public void AClosedBatch_AndADoneDeletion_AreGone()
    {
        var progress = Progress();
        progress.Staged(Key, UseCase, 5);
        progress.Deleting(UseCase, "sending", 42);
        Assert.Equal(new UseCaseDeletionProgress(UseCase, "sending", 42), progress.Snapshot().Deletion);

        progress.Closed(Key);
        progress.Deleting(null);
        Assert.Empty(progress.Snapshot().Batches);
        Assert.Null(progress.Snapshot().Deletion);
    }

    [Fact]
    public void EveryChangeOfTheBatches_RaisesChanged_AfterIt()
    {
        var progress = Progress();
        var seen = new List<(IReadOnlyList<BatchProgress> Batches, UseCaseDeletionProgress? Deletion)>();
        progress.Changed += (_, _) => seen.Add(progress.Snapshot());

        progress.Staged(Key, UseCase, 5);
        progress.Step(Key, UseCase, BatchStep.Checking, 0, 5);
        progress.Checked(Key, 5);
        foreach (var _ in progress.Sending(Key, UseCase, [Message("a"), Message("b")]))
        {
        }
        progress.Sent(Key);
        progress.Finished(Key, BatchStep.Failed);
        progress.Closed(Key);
        progress.Deleting(UseCase);
        progress.Deleting(UseCase, "sending", 3);
        progress.Deleting(null);

        Assert.Equal(12, seen.Count);
        Assert.Equal(5, seen[2].Batches[0].Done);
        Assert.Equal(2, seen[5].Batches[0].Done);
        Assert.Equal(BatchStep.Saving, seen[6].Batches[0].Step);
        Assert.Empty(seen[8].Batches);
        Assert.Equal(new UseCaseDeletionProgress(UseCase, "sending", 3), seen[10].Deletion);
        Assert.Null(seen[11].Deletion);
    }

    [Fact]
    public void ACallThatChangesNothing_RaisesNothing()
    {
        var progress = Progress();
        var changes = 0;
        progress.Changed += (_, _) => changes++;

        progress.Closed(Key);
        progress.Checked(Key, 3);
        progress.Sent(Key);
        progress.Finished(Key, BatchStep.Applied);
        progress.Deleting(null);

        Assert.Equal(0, changes);
    }

    [Fact]
    public void ABatchWhoseTimeIsUp_IsRemoved_AndRaisesChanged_WithoutAnotherCall()
    {
        var progress = Progress();
        progress.Staged(Key, UseCase, 5);
        progress.Step(new BatchKey("app-excelimport", "r2"), UseCase, BatchStep.Checking, 0, 5);
        progress.Finished(new BatchKey("app-excelimport", "r2"), BatchStep.Applied);
        var changes = 0;
        progress.Changed += (_, _) => changes++;

        _clock.Advance(RouterProgress.FinishedKeptFor);
        Assert.Equal(1, changes);
        Assert.Equal(BatchStep.Staging, Only(progress).Step);

        _clock.Advance(RouterProgress.StagingQuietAfter - RouterProgress.FinishedKeptFor);
        Assert.Equal(2, changes);
        Assert.Empty(progress.Snapshot().Batches);
    }

    [Fact]
    public void ThePhase_RaisesChanged_OnlyWhenItChanges()
    {
        var activity = new RouterActivity(_clock);
        var changes = 0;
        activity.Changed += (_, _) => changes++;

        activity.SetPhase(RouterPhase.Routing);
        activity.SetPhase(RouterPhase.Routing, "again");
        activity.Failed("The broker is gone.");
        activity.Failed("Still gone.");

        Assert.Equal(2, changes);
    }

    [Fact]
    public void TheSnapshot_HasTheProjections_TheBatchesInCamelCase_AndTheRetryingLoop()
    {
        var activity = new RouterActivity(_clock);
        var guidelines = new FixedProgress<GuidelineProjectionProgress>(TestProgress.Guidelines(caughtUp: false, position: 812));
        var access = new FixedProgress<AccessProjectionProgress>(TestProgress.Access(caughtUp: false, rightsPosition: 1, userGroupsPosition: 4, pending: 3));
        var useCases = new FixedProgress<UseCaseProjectionProgress>(TestProgress.UseCases(caughtUp: false, rebuilding: true, position: 9));
        var ontologies = new FixedProgress<OntologyProjectionProgress>(TestProgress.Ontologies(caughtUp: false, position: 3, pending: 2));
        activity.Progress.Step(Key, UseCase, BatchStep.Sending, 0, 7);
        activity.Failed("The broker is gone.");

        var snapshot = new ProgressSnapshot(activity, guidelines, access, useCases, ontologies).Current();

        Assert.Equal(("Retrying", true), (snapshot.Phase, snapshot.Retrying));
        Assert.Equal(
            [
                new ConsumptionProgressDto("guidelines", 0, 812, null, false),
                new ConsumptionProgressDto("accessRights", 3, 5, null, false),
                new ConsumptionProgressDto("useCases", 0, 9, null, false, Rereading: true),
                new ConsumptionProgressDto("ontologies", 2, 3, null, false),
            ],
            snapshot.Streams);
        Assert.Equal(new BatchProgressDto("app-excelimport", "r1", UseCase, "sending", 0, 7), Assert.Single(snapshot.Batches));
    }

    private static (BatchStep Step, long Done, long? Total) Only(RouterProgress progress)
    {
        var batch = Assert.Single(progress.Snapshot().Batches);
        return (batch.Step, batch.Done, batch.Total);
    }

    private static OutgoingMessage Message(string key) => new("topic", key, "{}", "NodeUpserted", UseCase, "r1");

    /// <summary>A clock that moves on <see cref="Advance"/> only, and fires the timers then due.</summary>
    private sealed class ManualClock : TimeProvider
    {
        private readonly List<ManualTimer> _timers = [];
        private DateTimeOffset _now = new(2026, 11, 6, 12, 0, 0, TimeSpan.Zero);

        public override DateTimeOffset GetUtcNow() => _now;

        public void Advance(TimeSpan by)
        {
            _now += by;
            foreach (var timer in _timers.ToList())
                timer.FireIfDue(_now);
        }

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = new ManualTimer(this, callback, state);
            timer.Change(dueTime, period);
            _timers.Add(timer);
            return timer;
        }

        /// <summary>A one-shot timer; the period is not used.</summary>
        private sealed class ManualTimer(ManualClock clock, TimerCallback callback, object? state) : ITimer
        {
            private DateTimeOffset? _due;

            public bool Change(TimeSpan dueTime, TimeSpan period)
            {
                _due = dueTime == Timeout.InfiniteTimeSpan ? null : clock._now + dueTime;
                return true;
            }

            public void FireIfDue(DateTimeOffset now)
            {
                if (_due > now)
                    return;
                if (_due is null)
                    return;
                _due = null;
                callback(state);
            }

            public void Dispose() => _due = null;

            public ValueTask DisposeAsync()
            {
                Dispose();
                return ValueTask.CompletedTask;
            }
        }
    }

    private sealed class FixedProgress<T>(T current) :
        IGuidelineProjectionProgress, IAccessProjectionProgress, IUseCaseProjectionProgress, IOntologyProjectionProgress
    {
        GuidelineProjectionProgress IGuidelineProjectionProgress.Current => (GuidelineProjectionProgress)(object)current!;
        AccessProjectionProgress IAccessProjectionProgress.Current => (AccessProjectionProgress)(object)current!;
        UseCaseProjectionProgress IUseCaseProjectionProgress.Current => (UseCaseProjectionProgress)(object)current!;
        OntologyProjectionProgress IOntologyProjectionProgress.Current => (OntologyProjectionProgress)(object)current!;

        public event EventHandler? Changed { add { } remove { } }
    }
}
