// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Gaeco.EventRouter.Api.Options;
using Microsoft.Extensions.Logging.Abstractions;

namespace Gaeco.EventRouter.Api.Routing;

/// <summary>
/// What a relation the ontologies do not allow comes to (<see cref="RouterOptions.RelationCheck"/>): a
/// refusal, or in warn mode a warning, logged once per module, predicate and reason.
/// </summary>
public sealed class RelationCheck(RelationCheckMode mode, ILogger logger)
{
    /// <summary>Rejects, without logging.</summary>
    public static RelationCheck Rejecting => new(RelationCheckMode.Reject, NullLogger.Instance);

    /// <summary>The warnings logged; bounded by the modules, predicates and classes in use.</summary>
    private readonly HashSet<(string Module, string Predicate, string Reason)> _warned = [];

    /// <summary>The reason when the relation is refused; null when warn mode accepts it.</summary>
    /// <param name="module">The module whose inbox the relation came from.</param>
    /// <param name="predicate">The predicate of the relation.</param>
    /// <param name="reason">Why the ontologies do not allow it (<see cref="OntologyRelations.Refusal"/>).</param>
    public string? Refusal(string module, string predicate, string reason)
    {
        if (mode == RelationCheckMode.Reject)
            return reason;
        if (_warned.Add((module, predicate, reason)))
            logger.LogWarning("Module {Module} sent a relation the ontologies do not allow: {Reason} Accepted, as Router:RelationCheck is Warn.", module, reason);
        return null;
    }
}
