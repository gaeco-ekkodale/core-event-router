// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Text.Json.Serialization;

namespace Gaeco.Graph.Contracts;

/// <summary>
/// An event a module writes into its <see cref="GraphTopics.Inbox"/>: what one of its sources or users
/// says about the graph. Its id is the <see cref="GraphHeaders.Id"/> header. The router takes the
/// module from the topic and decides what becomes of the event; nothing is sent back.
/// </summary>
/// <remarks>
/// The same three rules hold for every writer: a snapshot batch is complete; a change contains only
/// what changes; <c>…Deleted</c> withdraws the writer's own statement. <see cref="BasedOn"/> only
/// decides what conflicts are checked against.
/// </remarks>
public abstract record InboxEvent
{
    /// <summary>Only the event types of this contract derive from it.</summary>
    private protected InboxEvent()
    {
    }

    /// <summary>
    /// The UseCaseService id of the use case the change comes through, written lower-case with hyphens.
    /// Its rights decide whether the change is accepted.
    /// </summary>
    [JsonPropertyOrder(-2)]
    public required Guid UseCaseId { get; init; }

    /// <summary>
    /// A sub-source within the module, e.g. an import source id; null for the module itself. The router
    /// builds the effective source <c>{module}/{Source}</c>, or <c>{module}</c> without it. Existence,
    /// values and relations are kept per effective source.
    /// </summary>
    [JsonPropertyOrder(-2)]
    public string? Source { get; init; }

    /// <summary>The Keycloak <c>sub</c> of the user who made the change; null for a machine import. Recorded, not checked.</summary>
    [JsonPropertyOrder(-2)]
    public string? Actor { get; init; }

    /// <summary>The batch the event belongs to; null for a single change, which the router applies at once.</summary>
    [JsonPropertyOrder(-2)]
    public string? BatchId { get; init; }

    /// <summary>
    /// The <see cref="NodeState.Version"/> the writer saw (of the subject for a relation). The router
    /// checks for conflicts against everything changed since; without it, against what the writer said
    /// itself last time. Not allowed in a snapshot batch.
    /// </summary>
    [JsonPropertyOrder(-2)]
    public long? BasedOn { get; init; }
}

/// <summary>An inbox event about one node: <see cref="NodeUpserted"/> or <see cref="NodeDeleted"/>.</summary>
public abstract record NodeEvent : InboxEvent
{
    /// <summary>Only the event types of this contract derive from it.</summary>
    private protected NodeEvent()
    {
    }

    /// <summary>The node id, chosen by the source that brings the node in; usually a GUID, not required to be one.</summary>
    [JsonPropertyOrder(-1)]
    public required string NodeId { get; init; }
}

/// <summary>
/// Sets the listed values of a node. Without <see cref="InboxEvent.BasedOn"/> it also says "this node
/// exists": it creates the node if it is missing and records that the writer knows it. With
/// <see cref="InboxEvent.BasedOn"/> it changes an existing node. In a snapshot batch its
/// <see cref="Values"/> are the source's complete values of the node.
/// </summary>
public sealed record NodeUpserted : NodeEvent
{
    /// <summary><c>Identifier</c> of the guideline classification. A node is never reclassified.</summary>
    public required string Classification { get; init; }

    /// <summary>
    /// Values keyed by the guideline property <c>Identifier</c>; <c>null</c> means "explicitly empty".
    /// Properties not listed stay as they are, except in a snapshot batch, where they are withdrawn.
    /// </summary>
    public IReadOnlyDictionary<string, string?>? Values { get; init; }

    /// <summary>
    /// One of <see cref="NodeStatus"/>, or null to leave it. <see cref="NodeStatus.Archived"/> archives
    /// the node by hand; <see cref="NodeStatus.Active"/> restores it, which only its archiver may do.
    /// Needs Write on the classification; not allowed in a snapshot batch.
    /// </summary>
    public string? Status { get; init; }
}

/// <summary>
/// Withdraws that the writer knows the node, and the writer's values of it. Once no source knows the
/// node, it is deleted for good with every relation from and to it, and readers get tombstones; a later
/// <see cref="NodeUpserted"/> of the id creates a new node.
/// </summary>
public sealed record NodeDeleted : NodeEvent;

/// <summary>The triple that identifies a relation.</summary>
public interface IRelation
{
    /// <summary>The id of the node the relation starts at.</summary>
    string Subject { get; }

    /// <summary>The ontology object property expressing the relation, as its full URI.</summary>
    string Predicate { get; }

    /// <summary>The id of the node the relation points at.</summary>
    string Object { get; }
}

/// <summary>An inbox event about one relation: <see cref="RelationUpserted"/> or <see cref="RelationDeleted"/>.</summary>
public abstract record RelationEvent : InboxEvent, IRelation
{
    /// <summary>Only the event types of this contract derive from it.</summary>
    private protected RelationEvent()
    {
    }

    /// <summary>The id of the node the relation starts at.</summary>
    [JsonPropertyOrder(-1)]
    public required string Subject { get; init; }

    /// <summary>The ontology object property expressing the relation, as its full URI.</summary>
    [JsonPropertyOrder(-1)]
    public required string Predicate { get; init; }

    /// <summary>The id of the node the relation points at.</summary>
    [JsonPropertyOrder(-1)]
    public required string Object { get; init; }
}

/// <summary>The writer asserts the relation.</summary>
public sealed record RelationUpserted : RelationEvent
{
    /// <summary>
    /// One of <see cref="NodeStatus"/>, or null to leave it. <see cref="NodeStatus.Archived"/> removes the
    /// relation by hand, for everyone, and does not assert it; <see cref="NodeStatus.Active"/> brings a
    /// removed relation back, which only its remover may do. Needs the rights of asserting the relation;
    /// not allowed in a snapshot batch.
    /// </summary>
    public string? Status { get; init; }
}

/// <summary>The writer withdraws its assertion; the relation is gone once nobody asserts it.</summary>
public sealed record RelationDeleted : RelationEvent;

/// <summary>
/// Ends the batch <see cref="InboxEvent.BatchId"/>: the last message of the batch's Kafka transaction.
/// The router applies the batch only once it has read this event, as a whole or not at all.
/// </summary>
public sealed record BatchCompleted : InboxEvent
{
    /// <summary>One of <see cref="BatchMode"/>; null means <see cref="BatchMode.Snapshot"/>.</summary>
    public string? Mode { get; init; }
}

/// <summary>The values of <see cref="BatchCompleted.Mode"/>.</summary>
public static class BatchMode
{
    /// <summary>
    /// The complete state of the source: what it leaves out (a node, a relation, a property of a node)
    /// is withdrawn; an empty batch removes the source from the use case. No <c>BasedOn</c> or
    /// <c>Status</c>.
    /// </summary>
    public const string Snapshot = "Snapshot";

    /// <summary>Changes only, as single changes would make them; nothing is withdrawn, an empty batch does nothing.</summary>
    public const string Changes = "Changes";
}
