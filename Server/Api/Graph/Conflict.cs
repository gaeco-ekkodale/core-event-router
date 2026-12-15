// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Text.Json;

namespace Gaeco.EventRouter.Api.Graph;

/// <summary>The values of <see cref="Conflict.Status"/>.</summary>
public static class ConflictStatus
{
    public const string Open = "open";

    /// <summary>Decided in the router UI, or closed by the conflict's own sender.</summary>
    public const string Resolved = "resolved";

    /// <summary>Closed because another change replaced the value, the archive or the relation.</summary>
    public const string Superseded = "superseded";
}

/// <summary>The values of <see cref="Conflict.Kind"/>.</summary>
public static class ConflictKind
{
    /// <summary>A value of a property: <see cref="Conflict.Property"/>.</summary>
    public const string Value = "value";

    /// <summary>
    /// The node's status: an archive on a stale version, or a change or restore by someone other than
    /// who archived it by hand.
    /// </summary>
    public const string Archive = "archive";

    /// <summary>A relation from the node: <see cref="Conflict.Predicate"/>, <see cref="Conflict.Object"/>.</summary>
    public const string Relation = "relation";
}

/// <summary>
/// A change the router did not apply because it met a newer one: a value against a newer value of
/// another source, a change based on a stale version, or a node archived by hand. What is in effect
/// stays; the router keeps the conflict in its database until an admin decides it in the router UI, its
/// sender closes it, or another change supersedes it.
/// </summary>
public sealed record Conflict
{
    public required string Id { get; init; }

    /// <summary>One of <see cref="ConflictKind"/>.</summary>
    public required string Kind { get; init; }

    public required Guid UseCase { get; init; }

    /// <summary>The module that sent the change.</summary>
    public required string App { get; init; }

    public required string Node { get; init; }

    /// <summary>For <see cref="ConflictKind.Value"/>.</summary>
    public string? Property { get; init; }

    /// <summary>For <see cref="ConflictKind.Relation"/>: the relation from <see cref="Node"/>.</summary>
    public string? Predicate { get; init; }

    /// <inheritdoc cref="Predicate"/>
    public string? Object { get; init; }

    /// <summary>One of <see cref="ConflictStatus"/>.</summary>
    public required string Status { get; init; }

    /// <summary>
    /// What the change was based on: the node version its writer saw (<c>BasedOn</c>,
    /// <see cref="ConflictSide.Version"/>), or without one the writer's previous delivery (null for a
    /// first delivery).
    /// </summary>
    public ConflictSide? Base { get; init; }

    /// <summary>What was in effect when the conflict was opened.</summary>
    public required ConflictSide Current { get; init; }

    /// <summary>What the sender wanted.</summary>
    public required ConflictSide Other { get; init; }

    /// <summary>The batch id or event id of the change.</summary>
    public required string CausedBy { get; init; }

    public required DateTimeOffset CreatedAt { get; init; }
    public DateTimeOffset? ClosedAt { get; init; }

    /// <summary>The actor, or the source without one, whose change closed the conflict.</summary>
    public string? ClosedBy { get; init; }

    /// <summary>For a decision in the router UI: the admin's name from their token, shown instead of the <c>sub</c>.</summary>
    public string? ClosedByName { get; init; }

    /// <summary>For a value: what was in effect when it was closed; null is explicitly empty or no value.</summary>
    public string? ResolvedValue { get; init; }
}

/// <summary>
/// One side of a <see cref="Conflict"/>; what does not apply is null. For an archive the value is
/// <c>active</c> or <c>archived</c>, for a relation <c>asserted</c>, <c>withdrawn</c> or <c>removed</c> (by hand).
/// </summary>
public sealed record ConflictSide
{
    public string? Value { get; init; }

    /// <summary>The sender withdrew its value (<c>NodeDeleted</c>) rather than setting one.</summary>
    public bool? Removed { get; init; }

    public string? Source { get; init; }
    public string? Actor { get; init; }
    public long? Version { get; init; }
    public string? BatchId { get; init; }
    public string? EventId { get; init; }
    public DateTimeOffset? At { get; init; }
}

/// <summary>How a conflict is saved in the <c>conflict</c> table: camelCase, as the debug API shows it.</summary>
public static class ConflictJson
{
    public static JsonSerializerOptions Options { get; } = new(JsonSerializerDefaults.Web);

    public static string Serialize(Conflict conflict) => JsonSerializer.Serialize(conflict, Options);

    public static Conflict? Deserialize(string json) => JsonSerializer.Deserialize<Conflict>(json, Options);
}
