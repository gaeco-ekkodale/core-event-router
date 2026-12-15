// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

namespace Gaeco.EventRouter.Api.Routing;

/// <summary>The steps of the routing loop that look for work in the database (<see cref="DueSteps"/>).</summary>
[Flags]
public enum RouterSteps
{
    None = 0,

    /// <summary>Applies or rejects the batches whose <c>BatchCompleted</c> arrived (<see cref="RouterProcessor.ProcessReadyBatchesAsync"/>).</summary>
    ReadyBatches = 1,

    /// <summary>Takes deleted use cases out of the graph (<see cref="RouterProcessor.ProcessUseCaseDeletionsAsync"/>).</summary>
    UseCaseDeletions = 2,

    /// <summary>Fans out changed access rights (<see cref="RouterProcessor.ProcessRightsChangesAsync"/>).</summary>
    RightsChanges = 4,

    All = ReadyBatches | UseCaseDeletions | RightsChanges,
}

/// <summary>
/// The steps of the routing loop that have work in the database, so that an idle loop reads nothing.
/// All are due at the start, to go on with what a crash left, and after a failed step. A step is due
/// again once rows it reads are committed (by the routing loop or a projection's handler), or when it
/// stopped with work left. Any thread may set a step; the loop takes it.
/// </summary>
/// <remarks>
/// The loop takes a step before it runs it: a step set while it runs runs once more, so no write is
/// missed between the step's read and the end of its run.
/// </remarks>
public sealed class DueSteps
{
    private int _due = (int)RouterSteps.All;

    /// <summary>Marks the steps as due.</summary>
    public void Set(RouterSteps steps) => Interlocked.Or(ref _due, (int)steps);

    /// <summary>Whether the step is due; it is no longer afterwards.</summary>
    public bool Take(RouterSteps step) => (Interlocked.And(ref _due, ~(int)step) & (int)step) != 0;

    /// <summary>Whether the step is due, without taking it.</summary>
    public bool IsDue(RouterSteps step) => (Volatile.Read(ref _due) & (int)step) != 0;
}
