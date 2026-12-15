// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

namespace Gaeco.Graph.Contracts;

/// <summary>
/// A message the event router writes on <see cref="GraphTopics.Current"/>: the body <see cref="NodeState"/>,
/// <see cref="RelationState"/> or <see cref="BatchApplied"/>, or the tombstone of a key
/// (<see cref="NodeStateDeleted"/>, <see cref="RelationStateDeleted"/>, <see cref="BatchAppliedDeleted"/>),
/// as <see cref="GraphJson.ReadState(string?, string?, byte[])"/> reads it. A state carries no use case
/// id: the topic is the use case.
/// </summary>
public abstract record StateEvent
{
    /// <summary>Only the event types of this contract derive from it.</summary>
    private protected StateEvent()
    {
    }
}

/// <summary>
/// The full current state of one node as the use case may read it, under <see cref="GraphKeys.Node"/>
/// with the type <see cref="GraphEventTypes.NodeUpserted"/>.
/// </summary>
public sealed record NodeState : StateEvent
{
    /// <summary>The node id.</summary>
    public required string NodeId { get; init; }

    /// <summary><c>Identifier</c> of the guideline classification.</summary>
    public required string Classification { get; init; }

    /// <summary>+1 per applied change of the node. A writer sends the version it saw as <see cref="InboxEvent.BasedOn"/>.</summary>
    public required long Version { get; init; }

    /// <summary>One of <see cref="NodeStatus"/>.</summary>
    public required string Status { get; init; }

    /// <summary>Who archived the node, when and why; null while it is active.</summary>
    public ArchiveInfo? Archived { get; init; }

    /// <summary>
    /// The values in effect that the use case may read, keyed by the guideline property
    /// <c>Identifier</c>: <c>null</c> is explicitly empty; a property no source sets is absent.
    /// </summary>
    public IReadOnlyDictionary<string, string?> Values { get; init; } = new Dictionary<string, string?>();

    /// <summary>The effective source of each value in <see cref="Values"/>, keyed the same.</summary>
    public IReadOnlyDictionary<string, string> Sources { get; init; } = new Dictionary<string, string>();

    /// <summary>
    /// The batch id, or the <see cref="GraphHeaders.Id"/> of the single change, that produced this state.
    /// A single change is echoed with the node's state on its use case's topic, also when nothing
    /// changed or it was rejected.
    /// </summary>
    public required string CausedBy { get; init; }
}

/// <summary>The values of <see cref="NodeState.Status"/> and <see cref="NodeUpserted.Status"/>.</summary>
public static class NodeStatus
{
    /// <summary>The node is in use.</summary>
    public const string Active = "Active";

    /// <summary>The node is archived; it keeps its values.</summary>
    public const string Archived = "Archived";
}

/// <summary>Who archived a node, when and why.</summary>
public sealed record ArchiveInfo
{
    /// <summary>The effective source that archived it.</summary>
    public required string By { get; init; }

    /// <summary>When it was archived.</summary>
    public required DateTimeOffset At { get; init; }

    /// <summary>One of <see cref="ArchiveCause"/>.</summary>
    public required string Cause { get; init; }
}

/// <summary>The values of <see cref="ArchiveInfo.Cause"/>.</summary>
public static class ArchiveCause
{
    /// <summary>No source knew the node. The router does not set it: it deletes such a node.</summary>
    public const string Withdrawn = "Withdrawn";

    /// <summary>Archived by hand (<see cref="NodeUpserted.Status"/>); only the archiver restores it.</summary>
    public const string Manual = "Manual";
}

/// <summary>
/// A relation in effect, under <see cref="GraphKeys.Relation(string, string, string)"/> with the type
/// <see cref="GraphEventTypes.RelationUpserted"/>.
/// </summary>
/// <remarks>Its ends may arrive later: keep it until both exist, show it only while both are active.</remarks>
public sealed record RelationState : StateEvent, IRelation
{
    /// <summary>The id of the node the relation starts at.</summary>
    public required string Subject { get; init; }

    /// <summary>The ontology object property expressing the relation, as its full URI.</summary>
    public required string Predicate { get; init; }

    /// <summary>The id of the node the relation points at.</summary>
    public required string Object { get; init; }

    /// <summary>The version of the subject when the relation last changed.</summary>
    public required long Version { get; init; }

    /// <summary>The batch id, or the <see cref="GraphHeaders.Id"/> of the single change, that produced this state.</summary>
    public required string CausedBy { get; init; }
}

/// <summary>
/// A batch the router applied, under <see cref="GraphKeys.Batch"/> with the type
/// <see cref="GraphEventTypes.BatchApplied"/>. Written in the same transaction as the batch's states:
/// it tells the writer that the batch is visible in this use case. Other readers can skip it.
/// </summary>
public sealed record BatchApplied : StateEvent
{
    /// <summary>The batch.</summary>
    public required string BatchId { get; init; }

    /// <summary>The module whose inbox the batch came from.</summary>
    public required string App { get; init; }

    /// <summary>The effective source of the batch: <c>{module}/{Source}</c>, or <c>{module}</c>.</summary>
    public required string Source { get; init; }

    /// <summary>The number of nodes the batch changed.</summary>
    public int Nodes { get; init; }

    /// <summary>The number of relations the batch changed.</summary>
    public int Relations { get; init; }

    /// <summary>The number of open conflicts the batch created.</summary>
    public int Conflicts { get; init; }
}

/// <summary>
/// The tombstone of a node (<see cref="GraphKeys.Node"/>, a null value): the use case no longer holds it.
/// It has no body; the id comes from the key.
/// </summary>
public sealed record NodeStateDeleted : StateEvent
{
    /// <summary>The node id.</summary>
    public required string NodeId { get; init; }
}

/// <summary>
/// The tombstone of a relation (<see cref="GraphKeys.Relation(string, string, string)"/>, a null value).
/// It has no body; the ends and the predicate come from the key.
/// </summary>
public sealed record RelationStateDeleted : StateEvent, IRelation
{
    /// <summary>The id of the node the relation started at.</summary>
    public required string Subject { get; init; }

    /// <summary>The ontology object property, as its full URI.</summary>
    public required string Predicate { get; init; }

    /// <summary>The id of the node the relation pointed at.</summary>
    public required string Object { get; init; }
}

/// <summary>The tombstone of a <see cref="BatchApplied"/> (<see cref="GraphKeys.Batch"/>, a null value).</summary>
public sealed record BatchAppliedDeleted : StateEvent
{
    /// <summary>The batch.</summary>
    public required string BatchId { get; init; }
}
