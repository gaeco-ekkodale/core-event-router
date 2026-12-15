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

namespace Gaeco.Graph.Projection.Entities;

/// <summary>
/// A node as a use case may read it, from its last <see cref="NodeState"/>. Table
/// <c>{tablePrefix}node</c>, key <see cref="UseCaseId"/> and <see cref="NodeId"/>.
/// </summary>
public class ProjectedNode
{
    /// <summary>The use case whose state topic the node came from; <c>uuid</c>.</summary>
    public Guid UseCaseId { get; internal set; }

    /// <summary>The node id; <c>COLLATE "C"</c>.</summary>
    public string NodeId { get; internal set; } = string.Empty;

    /// <summary><c>Identifier</c> of the guideline classification; <c>COLLATE "C"</c>.</summary>
    public string Classification { get; internal set; } = string.Empty;

    /// <summary>One of <see cref="NodeStatus"/>.</summary>
    public string Status { get; internal set; } = string.Empty;

    /// <summary>+1 per applied change of the node.</summary>
    public long Version { get; internal set; }

    /// <summary>
    /// <see cref="NodeState.Values"/> as a JSON object, column <c>property_values</c> (<c>jsonb</c>):
    /// property <c>Identifier</c> → string, or <c>null</c> for explicitly empty. Query it with
    /// <c>EF.Functions.JsonContains</c> and <c>EF.Functions.JsonExists</c>.
    /// </summary>
    public string Values { get; internal set; } = "{}";

    /// <summary><see cref="NodeState.Sources"/> as a JSON object (<c>jsonb</c>): property → effective source.</summary>
    public string Sources { get; internal set; } = "{}";

    /// <summary>
    /// <see cref="ArchiveInfo.By"/>: the effective source that archived the node; null while it is
    /// <see cref="NodeStatus.Active"/>.
    /// </summary>
    public string? ArchivedBy { get; internal set; }

    /// <summary><see cref="ArchiveInfo.At"/>: when the node was archived; null while it is active.</summary>
    public DateTimeOffset? ArchivedAt { get; internal set; }

    /// <summary>
    /// <see cref="ArchiveInfo.Cause"/>: <see cref="ArchiveCause.Manual"/> (archived by hand); null while it is active.
    /// </summary>
    public string? ArchivedCause { get; internal set; }

    /// <summary>
    /// <see cref="NodeState.CausedBy"/>, <c>COLLATE "C"</c>: the batch id, or the <c>ce_id</c> of the single
    /// change, that produced the last state. A writer finds its single change handled here; a state that
    /// differs from the stored one only in it (an echo) is no change for the handlers.
    /// </summary>
    public string CausedBy { get; internal set; } = string.Empty;

    /// <summary>When the projection last changed the content of the node; <see cref="CausedBy"/> is no content.</summary>
    public DateTimeOffset UpdatedAt { get; internal set; }
}

/// <summary>
/// A batch the router applied in a use case, from its last <see cref="BatchApplied"/>. Table
/// <c>{tablePrefix}batch</c>, key <see cref="UseCaseId"/> and <see cref="BatchId"/>. A writer finds its
/// batch here once the batch is visible in the use case; its tombstone deletes the row. The handlers
/// are not told about batches.
/// </summary>
public class ProjectedBatch
{
    /// <summary>The use case whose state topic the batch came from; <c>uuid</c>.</summary>
    public Guid UseCaseId { get; internal set; }

    /// <summary>The batch id; <c>COLLATE "C"</c>.</summary>
    public string BatchId { get; internal set; } = string.Empty;

    /// <summary>The module whose inbox the batch came from; <c>COLLATE "C"</c>.</summary>
    public string App { get; internal set; } = string.Empty;

    /// <summary>The effective source of the batch, <c>{module}/{Source}</c> or <c>{module}</c>; <c>COLLATE "C"</c>.</summary>
    public string Source { get; internal set; } = string.Empty;

    /// <summary>The number of nodes the batch changed.</summary>
    public int Nodes { get; internal set; }

    /// <summary>The number of relations the batch changed.</summary>
    public int Relations { get; internal set; }

    /// <summary>The number of open conflicts the batch created.</summary>
    public int Conflicts { get; internal set; }

    /// <summary>When the projection last changed the row.</summary>
    public DateTimeOffset UpdatedAt { get; internal set; }
}

/// <summary>
/// A relation of a use case, from its last <see cref="RelationState"/>. Table
/// <c>{tablePrefix}relation</c>, key <see cref="UseCaseId"/>, <see cref="Subject"/>,
/// <see cref="Predicate"/> and <see cref="Object"/>. Its ends may be missing; see
/// <see cref="IGraphQueries.VisibleRelations"/>.
/// </summary>
public class ProjectedRelation : IRelation
{
    /// <summary>The use case whose state topic the relation came from; <c>uuid</c>.</summary>
    public Guid UseCaseId { get; internal set; }

    /// <summary>The id of the node the relation starts at; <c>COLLATE "C"</c>.</summary>
    public string Subject { get; internal set; } = string.Empty;

    /// <summary>The ontology object property, as its full URI; <c>COLLATE "C"</c>.</summary>
    public string Predicate { get; internal set; } = string.Empty;

    /// <summary>The id of the node the relation points at; <c>COLLATE "C"</c>.</summary>
    public string Object { get; internal set; } = string.Empty;

    /// <summary>The version of the subject when the relation last changed.</summary>
    public long Version { get; internal set; }

    /// <summary>When the projection last changed the relation.</summary>
    public DateTimeOffset UpdatedAt { get; internal set; }
}

/// <summary>
/// The read position in one partition, written in the same transaction as the data. Table
/// <c>{tablePrefix}checkpoint</c>, key (<see cref="Topic"/>, <see cref="Partition"/>).
/// </summary>
internal sealed class GraphCheckpoint
{
    public string Topic { get; set; } = string.Empty;

    public int Partition { get; set; }

    /// <summary>The Kafka topic id the position belongs to; null for a broker without topic ids.</summary>
    public string? TopicId { get; set; }

    /// <summary>
    /// The offset of the next message to read; <see cref="Internal.GraphCheckpoints.Clearing"/> while the
    /// rows of the use case are deleted.
    /// </summary>
    public long NextOffset { get; set; }

    /// <summary>
    /// Written into every row of the use case the reader writes. Reading the topic anew takes the next one;
    /// at the end of the topic, the rows with a lower one were not on it and are deleted.
    /// </summary>
    public long Generation { get; set; }

    /// <summary>True from the start of reading the topic anew until the rows not on it are deleted.</summary>
    public bool Rebuilding { get; set; }

    /// <summary>The consumer group of the reader that wrote the checkpoint; information only.</summary>
    public string ConsumerGroup { get; set; } = string.Empty;

    /// <summary>When the checkpoint was last saved, by the database's clock.</summary>
    public DateTimeOffset UpdatedAt { get; set; }
}
