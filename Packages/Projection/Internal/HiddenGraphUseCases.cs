// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Gaeco.UseCase.Projection;
using Microsoft.EntityFrameworkCore;
using Gaeco.Graph.Contracts;

namespace Gaeco.Graph.Projection.Internal;

/// <summary>
/// The use cases whose rows the graph projection keeps hidden: the use case cleanup of
/// <c>Gaeco.UseCase.Projection</c> removes them, with the handlers, once the use case no longer exists. A
/// use case whose topic the reader reads is left to its topic: the router empties it there.
/// </summary>
internal sealed class HiddenGraphUseCases<TDbContext>(GraphProjector<TDbContext> projector, GraphProjectionProgressTracker progress)
    : IUseCaseDataOwner where TDbContext : DbContext
{
    /// <summary>The use cases with a stored position whose topic the reader does not read; none before the group has assigned the topics.</summary>
    public async Task<IReadOnlyCollection<Guid>> HeldUseCasesAsync(CancellationToken cancellationToken)
    {
        var current = progress.Current;
        if (!current.Listed)
            return [];
        return [.. (await projector.ReadCheckpointsAsync(cancellationToken))
            .Where(c => !current.Topics.ContainsKey(c.Topic))
            .Select(c => GraphProjector<TDbContext>.UseCaseOf(c.Topic))
            .OfType<Guid>()];
    }

    /// <summary>Deletes the rows and the checkpoint of the use case, unless the reader reads its topic again.</summary>
    public async Task ForgetAsync(Guid useCaseId, CancellationToken cancellationToken)
    {
        var topic = GraphTopics.Current(useCaseId);
        if (progress.Current.Topics.ContainsKey(topic) || await projector.ReadCheckpointAsync(topic, cancellationToken) is null)
            return;
        await projector.RemoveAsync(topic, cancellationToken);
    }
}
