// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Gaeco.Graph.Projection.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;
using Gaeco.Graph.Contracts;

namespace Gaeco.Graph.Projection.Tests;

/// <summary><see cref="IGraphProjectionProgress.Changed"/> is raised on a change of the state only.</summary>
public sealed class GraphProjectionProgressTests
{
    private static readonly string Topic = GraphTopics.Current(Guid.Parse("11111111-1111-1111-1111-111111111111"));

    private readonly GraphProjectionProgressTracker _tracker = new(NullLogger<GraphProjectionProgressTracker>.Instance);
    private int _changes;

    public GraphProjectionProgressTests() => ((IGraphProjectionProgress)_tracker).Changed += (_, _) => _changes++;

    [Fact]
    public void Set_RaisesChanged_AfterCurrentChanged()
    {
        long? seen = null;
        _tracker.Changed += (_, _) => seen = _tracker.Current.Pending;

        _tracker.Set(Topic, 0, 5, rebuilding: false, caughtUp: false);

        Assert.Equal(1, _changes);
        Assert.Equal(5, seen);
    }

    [Fact]
    public void Set_SameState_RaisesNothing()
    {
        _tracker.Set(Topic, 3, 5, rebuilding: false, caughtUp: false);
        _tracker.Set(Topic, 3, 5, rebuilding: false, caughtUp: false);
        _tracker.Set(Topic, null, null, rebuilding: false, caughtUp: false);

        Assert.Equal(1, _changes);
    }

    [Fact]
    public void SetError_RaisesChanged_OnlyWhenTheErrorChanges()
    {
        _tracker.SetError(null);
        _tracker.SetError("broker down");
        _tracker.SetError("broker down");
        _tracker.SetError(null);

        Assert.Equal(2, _changes);
    }

    [Fact]
    public void ListedRestartAndRemove_RaiseChanged_OnlyWhenTheyChangeSomething()
    {
        _tracker.Restart();
        _tracker.Remove(Topic);
        Assert.Equal(0, _changes);

        _tracker.SetListed();
        _tracker.SetListed();
        Assert.Equal(1, _changes);

        _tracker.Set(Topic, 3, 0, rebuilding: false, caughtUp: true);
        _tracker.Restart();
        _tracker.Restart();
        _tracker.Remove(Topic);
        _tracker.Remove(Topic);

        Assert.Equal(4, _changes);
        Assert.Empty(_tracker.Current.Topics);
    }

    [Fact]
    public void RemoveAllExcept_KeepsTheTopicsOfThisRun_AndRaisesChangedOnlyWhenOneIsDropped()
    {
        var other = GraphTopics.Current(Guid.Parse("22222222-2222-2222-2222-222222222222"));
        _tracker.Set(Topic, 3, 0, rebuilding: false, caughtUp: false);
        _tracker.Set(other, 4, 0, rebuilding: false, caughtUp: false);

        _tracker.RemoveAllExcept([Topic]);
        _tracker.RemoveAllExcept([Topic]);

        Assert.Equal(3, _changes);
        Assert.Equal([Topic], _tracker.Current.Topics.Keys);
    }

    [Fact]
    public void Set_ASubscriberThrows_TheOthersAreToldAndTheReaderGoesOn()
    {
        var told = 0;
        _tracker.Changed += (_, _) => throw new InvalidOperationException("broken subscriber");
        _tracker.Changed += (_, _) => told++;

        _tracker.Set(Topic, 0, 5, rebuilding: false, caughtUp: false);
        _tracker.SetError("failed");

        Assert.Equal(2, _changes);
        Assert.Equal(2, told);
    }
}
