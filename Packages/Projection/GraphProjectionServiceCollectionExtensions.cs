// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Confluent.Kafka;
using Gaeco.Graph.Projection.Internal;
using Gaeco.Graph.Projection.Testing;
using Gaeco.UseCase.Projection;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using Gaeco.Graph.Contracts;

namespace Gaeco.Graph.Projection;

/// <summary>Registers the graph projection.</summary>
public static class GraphProjectionServiceCollectionExtensions
{
    /// <summary>
    /// Keeps a projection of the graph state topics (<see cref="GraphTopics.Current(Guid)"/>) of the use
    /// cases assigned to the service's Kafka client in <typeparamref name="TDbContext"/>: the reader as a
    /// hosted service, <see cref="IGraphProjectionProgress"/> (singleton; its use cases are the assigned
    /// ones), and <see cref="IGraphQueries"/> (scoped).
    /// Tests add <see cref="IGraphProjector"/> with
    /// <see cref="GraphProjectorServiceCollectionExtensions.AddGraphProjector{TDbContext}"/>. One
    /// projection per service, and one running reader per database. The rows of a use case the reader does
    /// not read stay hidden until the use case no longer exists; the use case projection tells that, so
    /// the service also calls <c>AddUseCaseProjection</c> (package <c>Gaeco.UseCase.Projection</c>).
    /// </summary>
    /// <typeparam name="TDbContext">The service's DbContext on PostgreSQL; it calls <see cref="GraphProjectionModelBuilderExtensions.ApplyGraphProjection"/>.</typeparam>
    /// <param name="services">The service collection.</param>
    /// <param name="configure">Sets <see cref="GraphProjectionOptions.ConsumerGroup"/> and <see cref="GraphProjectionOptions.BootstrapServers"/>.</param>
    /// <returns>The service collection, for chaining.</returns>
    /// <exception cref="ArgumentException">A required option is missing.</exception>
    /// <exception cref="InvalidOperationException">The projection is registered already.</exception>
    public static IServiceCollection AddGraphProjection<TDbContext>(this IServiceCollection services, Action<GraphProjectionOptions> configure)
        where TDbContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var options = new GraphProjectionOptions();
        configure(options);
        if (string.IsNullOrWhiteSpace(options.ConsumerGroup))
            throw new ArgumentException($"{nameof(GraphProjectionOptions.ConsumerGroup)} is required, e.g. \"app-my-service.graph\".", nameof(configure));
        if (string.IsNullOrWhiteSpace(options.BootstrapServers))
            throw new ArgumentException($"{nameof(GraphProjectionOptions.BootstrapServers)} is required: pass the Kafka address from the service's own Kafka settings.", nameof(configure));
        if (services.Any(d => d.ServiceType == typeof(IOptions<GraphProjectionOptions>)))
            throw new InvalidOperationException($"{nameof(AddGraphProjection)} was already called; a service keeps one graph projection.");

        services.AddSingleton(Options.Create(options));
        services.AddScoped<GraphProjector<TDbContext>>();
        services.AddScoped<IGraphQueries, GraphQueries<TDbContext>>();
        services.AddSingleton<GraphProjectionProgressTracker>();
        services.AddSingleton<IGraphProjectionProgress>(provider => provider.GetRequiredService<GraphProjectionProgressTracker>());
        services.AddHostedService<GraphProjectionConsumer<TDbContext>>();
        services.AddUseCaseDataOwner<HiddenGraphUseCases<TDbContext>>();
        return services;
    }

    /// <summary>
    /// Adds a scoped <see cref="IGraphProjectionHandler"/>, called with what each batch changed inside
    /// its transaction. Handlers run in registration order.
    /// </summary>
    /// <typeparam name="THandler">The handler.</typeparam>
    /// <param name="services">The service collection.</param>
    /// <returns>The service collection, for chaining.</returns>
    public static IServiceCollection AddGraphProjectionHandler<THandler>(this IServiceCollection services)
        where THandler : class, IGraphProjectionHandler
    {
        ArgumentNullException.ThrowIfNull(services);
        services.TryAddEnumerable(ServiceDescriptor.Scoped<IGraphProjectionHandler, THandler>());
        return services;
    }
}

/// <summary>The settings of the graph projection.</summary>
public sealed class GraphProjectionOptions
{
    /// <summary>
    /// The Kafka consumer group and client id, e.g. <c>"app-my-service.graph"</c>. The reader commits
    /// its positions there for monitoring only; the checkpoint stores it as information.
    /// </summary>
    public string? ConsumerGroup { get; set; }

    /// <summary>The Kafka bootstrap servers, from the service's own Kafka settings.</summary>
    public string? BootstrapServers { get; set; }

    /// <summary>
    /// Optional: adds the service's settings to the consumer, e.g. the login; it may tune buffer sizes.
    /// The settings of the reading rules (bootstrap servers, group and client id, isolation level,
    /// offset reset, offset store, auto commit, partition EOF, fetch wait and backoff, assignment strategy) are applied after
    /// it, so it cannot change them.
    /// </summary>
    public Action<ClientConfig>? ConfigureKafka { get; set; }
}
