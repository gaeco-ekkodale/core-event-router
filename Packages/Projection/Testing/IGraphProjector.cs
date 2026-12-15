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

namespace Gaeco.Graph.Projection.Testing;

/// <summary>
/// Applies state messages without Kafka, to seed the projection in a service's own tests. For tests
/// only; not while the reader runs. Scoped.
/// </summary>
public interface IGraphProjector
{
    /// <summary>
    /// Applies one message of the state topic of <paramref name="useCaseId"/> as the reader would,
    /// handlers included, in one transaction (the DbContext's current one, if it has one). The read
    /// position stays as it is.
    /// </summary>
    /// <param name="useCaseId">The use case whose state topic the message is on.</param>
    /// <param name="stateEvent">
    /// A <see cref="NodeState"/>, <see cref="RelationState"/> or <see cref="BatchApplied"/>, or a
    /// <see cref="NodeStateDeleted"/>, <see cref="RelationStateDeleted"/> or <see cref="BatchAppliedDeleted"/>
    /// for a tombstone.
    /// </param>
    /// <param name="cancellationToken">A cancellation token.</param>
    /// <exception cref="FormatException">The reader would skip the message, e.g. a node without a classification.</exception>
    Task ApplyAsync(Guid useCaseId, StateEvent stateEvent, CancellationToken cancellationToken = default);
}
