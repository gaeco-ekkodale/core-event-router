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
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Gaeco.Graph.Projection.Testing;

/// <summary>Registers <see cref="IGraphProjector"/> in a service's tests.</summary>
public static class GraphProjectorServiceCollectionExtensions
{
    /// <summary>
    /// Adds <see cref="IGraphProjector"/> (scoped) for the projection in <typeparamref name="TDbContext"/>.
    /// For tests only: a service does not register it.
    /// </summary>
    /// <typeparam name="TDbContext">The DbContext passed to <see cref="GraphProjectionServiceCollectionExtensions.AddGraphProjection{TDbContext}"/>.</typeparam>
    /// <param name="services">The service collection.</param>
    /// <returns>The service collection, for chaining.</returns>
    /// <exception cref="InvalidOperationException">The projection is not registered for <typeparamref name="TDbContext"/>.</exception>
    public static IServiceCollection AddGraphProjector<TDbContext>(this IServiceCollection services)
        where TDbContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(services);
        if (!services.Any(d => d.ServiceType == typeof(GraphProjector<TDbContext>)))
        {
            throw new InvalidOperationException(
                $"Call {nameof(GraphProjectionServiceCollectionExtensions.AddGraphProjection)}<{typeof(TDbContext).Name}> first.");
        }
        services.TryAddScoped<IGraphProjector>(provider => provider.GetRequiredService<GraphProjector<TDbContext>>());
        return services;
    }
}
