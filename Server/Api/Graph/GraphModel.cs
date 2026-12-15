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

namespace Gaeco.EventRouter.Api.Graph;

/// <summary>A node as the router holds it: version, status, existence per source and the properties.</summary>
public sealed class GraphNode
{
    public required string Id { get; init; }

    public required string Classification { get; init; }

    /// <summary>+1 per applied event that changed the node.</summary>
    public long Version { get; set; }

    /// <summary>Null while the node is active.</summary>
    public ArchiveState? Archived { get; set; }

    /// <summary>The sources that assert the node exists, with since when.</summary>
    public SmallMap<DateTimeOffset> Existence { get; init; } = new();

    public SmallMap<PropertyState> Properties { get; init; } = new();

    /// <summary>
    /// Per source that asserted the node, the use case it did so through. Only for withdrawing what a
    /// snapshot batch left out and for deleting a use case; never for who sees the node.
    /// </summary>
    public SmallMap<Guid> Provenance { get; init; } = new();

    public DateTimeOffset UpdatedAt { get; set; }

    public string Status => Archived is null ? NodeStatus.Active : NodeStatus.Archived;

    public GraphNode Clone() => new()
    {
        Id = Id,
        Classification = Classification,
        Version = Version,
        Archived = Archived,
        Existence = new SmallMap<DateTimeOffset>(Existence),
        Properties = CloneProperties(),
        Provenance = new SmallMap<Guid>(Provenance),
        UpdatedAt = UpdatedAt,
    };

    private SmallMap<PropertyState> CloneProperties()
    {
        var properties = new SmallMap<PropertyState>(Properties.Count);
        foreach (var (name, property) in Properties)
            properties[name] = property.Clone();
        return properties;
    }
}

/// <summary>Who archived a node, when and why (<see cref="ArchiveCause"/>).</summary>
public sealed record ArchiveState(string By, DateTimeOffset At, string Cause);

/// <summary>
/// One property of a node: the current value, when and by whom it last changed, and what each source
/// last delivered for it.
/// </summary>
public sealed class PropertyState
{
    /// <summary>
    /// Whether the node has a value; <see cref="Value"/> null with a value means explicitly empty.
    /// Without a value the property is kept for <see cref="LastChangedVersion"/>.
    /// </summary>
    public bool HasValue { get; set; }

    public string? Value { get; set; }

    /// <summary>The node version in which the value last changed.</summary>
    public long LastChangedVersion { get; set; }

    /// <summary>Who set the current value; null without a value.</summary>
    public ValueSetter? SetBy { get; set; }

    /// <summary>Per source: its last delivered value and the node version at delivery.</summary>
    public SmallMap<Contribution> Contributions { get; init; } = new();

    public PropertyState Clone() => new()
    {
        HasValue = HasValue,
        Value = Value,
        LastChangedVersion = LastChangedVersion,
        SetBy = SetBy,
        Contributions = new SmallMap<Contribution>(Contributions),
    };
}

/// <summary>The source and user who set a value, and when; immutable, so equal ones may be shared.</summary>
public sealed record ValueSetter(string Source, string? Actor, DateTimeOffset At);

/// <summary>
/// A source's last delivered value of a property; <see cref="Version"/> is the node version at
/// delivery. Withdrawing the source withdraws it. Immutable.
/// </summary>
public sealed record Contribution(string? Value, long Version, DateTimeOffset At, string? Actor);

/// <summary>A relation: subject, predicate, object.</summary>
public readonly record struct RelationKey(string Subject, string Predicate, string Object)
{
    public string Key => GraphKeys.Relation(Subject, Predicate, Object);
}

/// <summary>
/// A relation with the sources that assert it. No source left means withdrawn, removed by hand means
/// gone for everyone while sources still assert it; the entry stays either way.
/// </summary>
public sealed class GraphRelation
{
    public required RelationKey Key { get; init; }
    public SmallSet Sources { get; init; } = new();

    /// <summary>Null unless removed by hand; only its remover brings it back.</summary>
    public RelationRemoval? Removed { get; set; }

    /// <summary>Per source that asserted it as a source, the use case it did so through (<see cref="GraphNode.Provenance"/>).</summary>
    public SmallMap<Guid> Provenance { get; init; } = new();

    /// <summary>The version of the subject when the relation last appeared or disappeared.</summary>
    public long Version { get; set; }

    public DateTimeOffset UpdatedAt { get; set; }

    public bool Exists => Sources.Count > 0 && Removed is null;

    public GraphRelation Clone() => new()
    {
        Key = Key,
        Sources = new SmallSet(Sources),
        Removed = Removed,
        Provenance = new SmallMap<Guid>(Provenance),
        Version = Version,
        UpdatedAt = UpdatedAt,
    };
}

/// <summary>Who removed a relation for everyone (the effective source), and when.</summary>
public sealed record RelationRemoval(string By, DateTimeOffset At);

/// <summary>
/// How the provenance of a node or relation is saved: one token per source, <c>{useCase}␟{source}</c>
/// (unit separator; the use case lower-case with hyphens), so a snapshot batch of a source or a deleted
/// use case finds its rows through an index.
/// </summary>
public static class ProvenanceTokens
{
    public const char Separator = '\u001f';

    public static string Token(Guid useCase, string source) => useCase.ToString("D") + Separator + source;

    public static string[] Of(SmallMap<Guid> provenance)
    {
        var tokens = new string[provenance.Count];
        var i = 0;
        foreach (var (source, useCase) in provenance)
            tokens[i++] = Token(useCase, source);
        return tokens;
    }

    /// <summary>
    /// Fills <paramref name="provenance"/> from saved tokens. A token without a separator is skipped, and
    /// so is one whose use case is no GUID: no use case of the UseCaseService has it.
    /// </summary>
    public static void Read(IEnumerable<string> tokens, SmallMap<Guid> provenance, Func<string, string> pool)
    {
        foreach (var token in tokens)
        {
            var at = token.IndexOf(Separator);
            if (at > 0 && Guid.TryParse(token.AsSpan(0, at), out var useCase))
                provenance[pool(token[(at + 1)..])] = useCase;
        }
    }
}
