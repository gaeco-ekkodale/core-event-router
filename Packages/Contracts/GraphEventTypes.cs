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
/// The values of the <see cref="GraphHeaders.Type"/> header (<c>ce_type</c>), which tells a reader how
/// to read the body. The topic decides the body type: the node and relation types occur both in the
/// inbox and on the state topic, with different bodies.
/// </summary>
public static class GraphEventTypes
{
    /// <summary>Inbox: <see cref="Contracts.NodeUpserted"/>. State: <see cref="Contracts.NodeState"/>.</summary>
    public const string NodeUpserted = "NodeUpserted";

    /// <summary>Inbox: <see cref="Contracts.NodeDeleted"/>. State: a tombstone.</summary>
    public const string NodeDeleted = "NodeDeleted";

    /// <summary>Inbox: <see cref="Contracts.RelationUpserted"/>. State: <see cref="Contracts.RelationState"/>.</summary>
    public const string RelationUpserted = "RelationUpserted";

    /// <summary>Inbox: <see cref="Contracts.RelationDeleted"/>. State: a tombstone.</summary>
    public const string RelationDeleted = "RelationDeleted";

    /// <summary>Inbox only: <see cref="Contracts.BatchCompleted"/>.</summary>
    public const string BatchCompleted = "BatchCompleted";

    /// <summary>State only: <see cref="Contracts.BatchApplied"/>.</summary>
    public const string BatchApplied = "BatchApplied";

    /// <summary>State only: the tombstone of a <see cref="Contracts.BatchApplied"/>.</summary>
    public const string BatchDeleted = "BatchDeleted";

    /// <summary>Whether <paramref name="eventType"/> is one a module writes into its inbox.</summary>
    /// <param name="eventType">The value of the <see cref="GraphHeaders.Type"/> header.</param>
    public static bool IsInbox(string? eventType) =>
        eventType is NodeUpserted or NodeDeleted or RelationUpserted or RelationDeleted or BatchCompleted;

    /// <summary>Whether <paramref name="eventType"/> is one the event router writes on a state topic.</summary>
    /// <param name="eventType">The value of the <see cref="GraphHeaders.Type"/> header.</param>
    public static bool IsState(string? eventType) =>
        eventType is NodeUpserted or NodeDeleted or RelationUpserted or RelationDeleted or BatchApplied or BatchDeleted;

    /// <summary>
    /// Whether <paramref name="eventType"/> is one of this contract version. Readers skip unknown types
    /// quietly: they belong to a newer contract version.
    /// </summary>
    /// <param name="eventType">The value of the <see cref="GraphHeaders.Type"/> header.</param>
    public static bool IsKnown(string? eventType) => IsInbox(eventType) || IsState(eventType);

    /// <summary>The event type of an inbox body.</summary>
    public static string Of(InboxEvent body) => body switch
    {
        Contracts.NodeUpserted => NodeUpserted,
        Contracts.NodeDeleted => NodeDeleted,
        Contracts.RelationUpserted => RelationUpserted,
        Contracts.RelationDeleted => RelationDeleted,
        Contracts.BatchCompleted => BatchCompleted,
        _ => throw new ArgumentException($"Unknown inbox type {body?.GetType().Name}.", nameof(body)),
    };

    /// <summary>
    /// The event type of a state message. A tombstone carries the <c>…Deleted</c> type of its key:
    /// <see cref="NodeDeleted"/>, <see cref="RelationDeleted"/> or <see cref="BatchDeleted"/>.
    /// </summary>
    public static string Of(StateEvent body) => body switch
    {
        NodeState => NodeUpserted,
        RelationState => RelationUpserted,
        Contracts.BatchApplied => BatchApplied,
        NodeStateDeleted => NodeDeleted,
        RelationStateDeleted => RelationDeleted,
        BatchAppliedDeleted => BatchDeleted,
        _ => throw new ArgumentException($"Unknown state type {body?.GetType().Name}.", nameof(body)),
    };
}
