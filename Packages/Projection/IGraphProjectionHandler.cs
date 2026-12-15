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

namespace Gaeco.Graph.Projection;

/// <summary>
/// A service-specific reaction to projection changes, e.g. keeping the service's own data per node.
/// Register implementations with
/// <see cref="GraphProjectionServiceCollectionExtensions.AddGraphProjectionHandler{THandler}"/>.
/// </summary>
/// <remarks>
/// <para>
/// Called once per use case and applied batch with what it changed: of each key only the last message
/// of the batch counts, compared with what was stored before it, so an unchanged state (an echo, also
/// with another <see cref="NodeState.CausedBy"/>) or a tombstone of a key not stored raises nothing,
/// and a batch without changes raises no call. Applied batches (<see cref="IGraphQueries.Batches"/>)
/// raise nothing.
/// </para>
/// <para>
/// A topic read anew from its start keeps its rows: its messages come as in any batch, so only what
/// differs from the stored rows is reported, and a tombstone among them deletes nothing. At the end of
/// the topic, the rows not on it are deleted and reported as deleted: nodes, then relations, up to 1000
/// per call, in key order.
/// </para>
/// <para>
/// A use case whose topic the reader no longer reads (withdrawn from the service, the topic deleted or
/// lost) is hidden: it leaves <see cref="GraphProjectionProgress.UseCases"/>, its rows stay in the tables,
/// and no handler is called. A service shows and offers only the use cases in
/// <see cref="GraphProjectionProgress.UseCases"/>. Assigned again, the topic is read on, and the handlers
/// get only what changed meanwhile. Only when the use case is deleted are its rows reported as deleted,
/// the same way as at the end of a rebuild.
/// </para>
/// <para>
/// Handlers are scoped and run after the batch is saved, in its scope and transaction: queries through
/// the injected DbContext see the projection as the batch leaves it, and what a handler changes
/// through it is saved after the last handler and commits with the batch and its read position, or
/// not at all. A handler that throws rolls the batch back; the reader restarts and applies it again.
/// Side effects outside the database can therefore happen again and have to be idempotent.
/// </para>
/// </remarks>
public interface IGraphProjectionHandler
{
    /// <summary>A batch changed the rows of one use case.</summary>
    /// <param name="changes">What changed, each list in message order.</param>
    /// <param name="cancellationToken">Cancelled on shutdown.</param>
    Task OnBatchAppliedAsync(GraphChanges changes, CancellationToken cancellationToken);

    /// <summary>
    /// The reader is at the end of the topic of a use case: the projection holds every delivery the topic shows
    /// a reader, none of them in part.
    /// </summary>
    /// <remarks>
    /// Called each time the reader reaches the end, also after a start and after a topic is read anew, so
    /// more than once for the same state. Runs after the last batch is saved, in a scope and
    /// transaction of its own; what a handler changes through the DbContext is saved after the last
    /// handler. A handler that throws restarts the reader, which calls again.
    /// </remarks>
    /// <param name="useCaseId">The use case whose topic the reader is at the end of.</param>
    /// <param name="cancellationToken">Cancelled on shutdown.</param>
    Task OnCaughtUpAsync(Guid useCaseId, CancellationToken cancellationToken) => Task.CompletedTask;
}

/// <summary>What one batch changed in the rows of one use case. Passed to <see cref="IGraphProjectionHandler.OnBatchAppliedAsync"/>.</summary>
public sealed record GraphChanges
{
    /// <summary>The use case.</summary>
    public required Guid UseCaseId { get; init; }

    /// <summary>The nodes created or changed. The content is in <see cref="IGraphQueries.Nodes"/>.</summary>
    public IReadOnlyList<NodeUpsertedChange> UpsertedNodes { get; init; } = [];

    /// <summary>The nodes deleted: by a tombstone, at the end of a rebuild (not on the topic), or with every row of a use case deleted.</summary>
    public IReadOnlyList<NodeDeletedChange> DeletedNodes { get; init; } = [];

    /// <summary>The relations created or changed.</summary>
    public IReadOnlyList<RelationUpsertedChange> UpsertedRelations { get; init; } = [];

    /// <summary>The relations deleted.</summary>
    public IReadOnlyList<RelationDeletedChange> DeletedRelations { get; init; } = [];

    internal bool IsEmpty =>
        UpsertedNodes.Count == 0 && DeletedNodes.Count == 0 && UpsertedRelations.Count == 0 && DeletedRelations.Count == 0;
}

/// <summary>A node was created or changed.</summary>
public sealed record NodeUpsertedChange
{
    /// <summary>The node id.</summary>
    public required string NodeId { get; init; }

    /// <summary>True when the projection did not hold the node.</summary>
    public bool IsNew { get; init; }
}

/// <summary>A node was deleted.</summary>
public sealed record NodeDeletedChange
{
    /// <summary>The node id.</summary>
    public required string NodeId { get; init; }
}

/// <summary>A relation was created or changed.</summary>
public sealed record RelationUpsertedChange : IRelation
{
    /// <summary>The id of the node the relation starts at.</summary>
    public required string Subject { get; init; }

    /// <summary>The ontology object property, as its full URI.</summary>
    public required string Predicate { get; init; }

    /// <summary>The id of the node the relation points at.</summary>
    public required string Object { get; init; }

    /// <summary>True when the projection did not hold the relation.</summary>
    public bool IsNew { get; init; }
}

/// <summary>A relation was deleted.</summary>
public sealed record RelationDeletedChange : IRelation
{
    /// <summary>The id of the node the relation started at.</summary>
    public required string Subject { get; init; }

    /// <summary>The ontology object property, as its full URI.</summary>
    public required string Predicate { get; init; }

    /// <summary>The id of the node the relation pointed at.</summary>
    public required string Object { get; init; }
}
