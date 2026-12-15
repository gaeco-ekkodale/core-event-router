// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Text;

namespace Gaeco.Graph.Contracts;

/// <summary>
/// The Kafka message keys of the graph topics. On a state topic: <c>node/{id}</c>,
/// <c>rel/{subject}/{predicate}/{object}</c> and <c>batch/{batchId}</c>. In an inbox: the (sub-)source.
/// </summary>
/// <remarks>
/// Every part of a state key is percent-encoded (<see cref="EncodePart"/>): every byte of its UTF-8
/// form except <c>A-Z a-z 0-9 - _ . ~</c> becomes <c>%XX</c>, upper-case hex. A predicate URI therefore
/// adds no <c>/</c>, and a key splits into its parts at the slashes. A GUID has nothing to encode.
/// </remarks>
public static class GraphKeys
{
    /// <summary>The kind of <see cref="Node"/> keys.</summary>
    public const string NodeKind = "node";

    /// <summary>The kind of <see cref="Relation(string, string, string)"/> keys.</summary>
    public const string RelationKind = "rel";

    /// <summary>The kind of <see cref="Batch"/> keys.</summary>
    public const string BatchKind = "batch";

    /// <summary>The state key of a node: <see cref="NodeState"/>, or its tombstone.</summary>
    public static string Node(string nodeId) => Join(NodeKind, nodeId);

    /// <summary>The state key of a relation: <see cref="RelationState"/>, or its tombstone.</summary>
    public static string Relation(string subject, string predicate, string @object) =>
        Join(RelationKind, subject, predicate, @object);

    /// <summary>The state key of a relation: <see cref="RelationState"/>, or its tombstone.</summary>
    public static string Relation(IRelation relation) =>
        Relation(relation.Subject, relation.Predicate, relation.Object);

    /// <summary>The state key of a <see cref="BatchApplied"/>, or its tombstone.</summary>
    public static string Batch(string batchId) => Join(BatchKind, batchId);

    /// <summary>The state key of a state message, a tombstone included.</summary>
    public static string ForState(StateEvent state) => state switch
    {
        NodeState node => Node(node.NodeId),
        RelationState relation => Relation(relation),
        BatchApplied batch => Batch(batch.BatchId),
        NodeStateDeleted node => Node(node.NodeId),
        RelationStateDeleted relation => Relation(relation),
        BatchAppliedDeleted batch => Batch(batch.BatchId),
        _ => throw new ArgumentException($"Unknown state type {state?.GetType().Name}.", nameof(state)),
    };

    /// <summary>
    /// The inbox key of an event: its <see cref="InboxEvent.Source"/> when set, otherwise the module. A
    /// batch and its <see cref="BatchCompleted"/> share it, so they would share a partition.
    /// </summary>
    /// <param name="module">The module whose inbox it goes to.</param>
    /// <param name="inboxEvent">The event.</param>
    public static string ForInbox(string module, InboxEvent inboxEvent)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(module);
        return string.IsNullOrEmpty(inboxEvent.Source) ? module : inboxEvent.Source;
    }

    /// <summary>
    /// Splits a state key into its kind and its decoded parts: the id for node and batch keys; subject,
    /// predicate and object for relation keys. Readers of tombstones take the ids from here.
    /// </summary>
    /// <returns><c>false</c> for an unknown kind or the wrong number of parts.</returns>
    public static bool TryParse(string? key, [NotNullWhen(true)] out GraphKey? result)
    {
        result = null;
        if (string.IsNullOrEmpty(key))
            return false;

        var segments = key.Split('/');
        var expected = segments[0] switch
        {
            NodeKind or BatchKind => 1,
            RelationKind => 3,
            _ => -1,
        };

        if (segments.Length - 1 != expected)
            return false;

        var parts = new string[expected];
        for (var i = 0; i < expected; i++)
        {
            if (segments[i + 1].Length == 0)
                return false;
            parts[i] = DecodePart(segments[i + 1]);
        }

        result = new GraphKey(segments[0], parts);
        return true;
    }

    /// <summary>Percent-encodes one key part as the contract prescribes.</summary>
    public static string EncodePart(string part)
    {
        // Most parts are GUIDs: nothing to encode, nothing to allocate.
        if (part.All(c => c is >= 'A' and <= 'Z' or >= 'a' and <= 'z' or >= '0' and <= '9' or '-' or '_' or '.' or '~'))
            return part;
        var builder = new StringBuilder(part.Length);
        foreach (var b in Encoding.UTF8.GetBytes(part))
        {
            if (b is >= (byte)'A' and <= (byte)'Z' or >= (byte)'a' and <= (byte)'z' or >= (byte)'0' and <= (byte)'9'
                or (byte)'-' or (byte)'_' or (byte)'.' or (byte)'~')
                builder.Append((char)b);
            else
                builder.Append('%').Append(b.ToString("X2", CultureInfo.InvariantCulture));
        }
        return builder.ToString();
    }

    /// <summary>Decodes one percent-encoded key part.</summary>
    public static string DecodePart(string part) => Uri.UnescapeDataString(part);

    private static string Join(string kind, params string[] parts) =>
        kind + "/" + string.Join('/', parts.Select(EncodePart));
}

/// <summary>A parsed state key of <see cref="GraphKeys"/>; equal to another with the same kind and parts (ordinal).</summary>
/// <param name="Kind">One of the kinds of <see cref="GraphKeys"/>, e.g. <see cref="GraphKeys.NodeKind"/>.</param>
/// <param name="Parts">The decoded parts: the id, or subject, predicate and object.</param>
public sealed record GraphKey(string Kind, IReadOnlyList<string> Parts)
{
    /// <summary>Whether <paramref name="other"/> has the same kind and the same parts in the same order.</summary>
    /// <param name="other">The key to compare with.</param>
    public bool Equals(GraphKey? other) =>
        other is not null && string.Equals(Kind, other.Kind, StringComparison.Ordinal)
            && Parts.SequenceEqual(other.Parts, StringComparer.Ordinal);

    /// <inheritdoc/>
    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(Kind, StringComparer.Ordinal);
        foreach (var part in Parts)
            hash.Add(part, StringComparer.Ordinal);
        return hash.ToHashCode();
    }
}
