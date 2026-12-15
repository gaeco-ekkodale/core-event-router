// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Gaeco.Graph.Projection.Entities;
using Microsoft.EntityFrameworkCore;
using Gaeco.Graph.Contracts;

namespace Gaeco.Graph.Projection;

/// <summary>The projection tables as untracked queries of the service's DbContext, e.g. for joins. Scoped.</summary>
/// <remarks>
/// The tables also hold the rows of hidden use cases, whose topics the reader no longer reads; filter by
/// <see cref="GraphProjectionProgress.UseCases"/> what the service shows.
/// </remarks>
public interface IGraphQueries
{
    /// <summary>Every node of every use case read or hidden.</summary>
    IQueryable<ProjectedNode> Nodes { get; }

    /// <summary>Every relation, also those whose ends have not arrived.</summary>
    IQueryable<ProjectedRelation> Relations { get; }

    /// <summary>
    /// The relations to show: both ends exist in the same use case and are
    /// <see cref="NodeStatus.Active"/>, as the contract says.
    /// </summary>
    IQueryable<ProjectedRelation> VisibleRelations { get; }

    /// <summary>
    /// The batches applied in every use case read or hidden, from <see cref="BatchApplied"/>: a writer of a batch
    /// finds it here once the batch is visible in the use case.
    /// </summary>
    IQueryable<ProjectedBatch> Batches { get; }
}

internal sealed class GraphQueries<TDbContext>(TDbContext db) : IGraphQueries where TDbContext : DbContext
{
    public IQueryable<ProjectedNode> Nodes => db.Set<ProjectedNode>().AsNoTracking();

    public IQueryable<ProjectedRelation> Relations => db.Set<ProjectedRelation>().AsNoTracking();

    public IQueryable<ProjectedRelation> VisibleRelations => Relations.Where(r =>
        Nodes.Any(n => n.UseCaseId == r.UseCaseId && n.NodeId == r.Subject && n.Status == NodeStatus.Active)
        && Nodes.Any(n => n.UseCaseId == r.UseCaseId && n.NodeId == r.Object && n.Status == NodeStatus.Active));

    public IQueryable<ProjectedBatch> Batches => db.Set<ProjectedBatch>().AsNoTracking();
}
