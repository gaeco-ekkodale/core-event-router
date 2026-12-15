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

namespace Gaeco.EventRouter.Api.Kafka;

/// <summary>
/// Creates the state topic of every use case the UseCase projection sees upserted, so that the readers
/// of the graph, who learn the use cases from the same events, find it before the router first writes
/// to it. Runs in the projection's transaction: a failure rolls the batch back and the projection
/// applies it again; ensuring a topic that exists changes nothing.
/// </summary>
public sealed class StateTopicHandler(RouterProducer producer) : IUseCaseProjectionHandler
{
    public Task OnBatchAppliedAsync(UseCaseChanges changes, CancellationToken cancellationToken) =>
        changes.UpsertedUseCases.Count == 0
            ? Task.CompletedTask
            : producer.EnsureStateTopicsAsync(changes.UpsertedUseCases.Select(c => c.UseCaseId), cancellationToken);
}
