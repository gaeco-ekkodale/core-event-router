// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;

namespace Gaeco.Graph.Contracts;

/// <summary>
/// The JSON form of the graph bodies: PascalCase names, null properties left out, <c>false</c> and
/// <c>0</c> written, ids as strings. Reading is case-insensitive.
/// </summary>
/// <remarks>
/// Leaving nulls out applies to properties only. A null inside a map is written, so a value that is
/// explicitly empty in <see cref="NodeUpserted.Values"/> or <see cref="NodeState.Values"/> survives.
/// </remarks>
public static class GraphJson
{
    /// <summary>The upper bound for one message body.</summary>
    public const int MaxMessageBytes = 1024 * 1024;

    /// <summary>The options every writer and reader uses. Read-only.</summary>
    public static JsonSerializerOptions Options { get; } = CreateOptions();

    /// <summary><see cref="Options"/>, but an id the key carries may be missing from a state body.</summary>
    private static readonly JsonSerializerOptions StateReadOptions = CreateStateReadOptions();

    /// <summary>Serializes a body, with the properties of its runtime type.</summary>
    public static string Serialize(object body)
    {
        ArgumentNullException.ThrowIfNull(body);
        return JsonSerializer.Serialize(body, body.GetType(), Options);
    }

    /// <summary>Serializes a body to UTF-8, with the properties of its runtime type.</summary>
    public static byte[] SerializeToUtf8Bytes(object body)
    {
        ArgumentNullException.ThrowIfNull(body);
        return JsonSerializer.SerializeToUtf8Bytes(body, body.GetType(), Options);
    }

    /// <summary>Reads a body; null for the body <c>null</c>.</summary>
    /// <exception cref="JsonException">The JSON does not match <typeparamref name="T"/>.</exception>
    public static T? Deserialize<T>(string json) => JsonSerializer.Deserialize<T>(json, Options);

    /// <summary>Reads a body from UTF-8, e.g. a Kafka message value as received; null for the body <c>null</c>.</summary>
    /// <exception cref="JsonException">The JSON does not match <typeparamref name="T"/>.</exception>
    public static T? Deserialize<T>(ReadOnlySpan<byte> utf8Json) => JsonSerializer.Deserialize<T>(utf8Json, Options);

    /// <summary>The body type of an inbox event type; null for a type that is no inbox type.</summary>
    public static Type? InboxType(string? eventType) => eventType switch
    {
        GraphEventTypes.NodeUpserted => typeof(NodeUpserted),
        GraphEventTypes.NodeDeleted => typeof(NodeDeleted),
        GraphEventTypes.RelationUpserted => typeof(RelationUpserted),
        GraphEventTypes.RelationDeleted => typeof(RelationDeleted),
        GraphEventTypes.BatchCompleted => typeof(BatchCompleted),
        _ => null,
    };

    /// <summary>
    /// The body type of a state event type; null for a tombstone type (<see cref="GraphEventTypes.NodeDeleted"/>,
    /// <see cref="GraphEventTypes.RelationDeleted"/>) and for a type that is no state type.
    /// </summary>
    public static Type? StateType(string? eventType) => eventType switch
    {
        GraphEventTypes.NodeUpserted => typeof(NodeState),
        GraphEventTypes.RelationUpserted => typeof(RelationState),
        GraphEventTypes.BatchApplied => typeof(BatchApplied),
        _ => null,
    };

    /// <summary>
    /// Reads an inbox body by its <see cref="GraphHeaders.Type"/>. Null for a type that is no inbox type,
    /// so a reader can skip types of a newer contract version, and for the body <c>null</c>.
    /// </summary>
    /// <exception cref="JsonException">The JSON does not match the type.</exception>
    public static InboxEvent? DeserializeInbox(string? eventType, string json) =>
        InboxType(eventType) is { } type ? (InboxEvent?)JsonSerializer.Deserialize(json, type, Options) : null;

    /// <summary>Reads a UTF-8 inbox body by its event type, as <see cref="DeserializeInbox(string?, string)"/>.</summary>
    /// <exception cref="JsonException">The JSON does not match the type.</exception>
    public static InboxEvent? DeserializeInbox(string? eventType, ReadOnlySpan<byte> utf8Json) =>
        InboxType(eventType) is { } type ? (InboxEvent?)JsonSerializer.Deserialize(utf8Json, type, Options) : null;

    /// <summary>
    /// Reads a state body by its <see cref="GraphHeaders.Type"/>, without the key rule of
    /// <see cref="ReadState(string?, string?, byte[])"/>. Null for a tombstone type, for a type that is
    /// no state type, and for the body <c>null</c>. A tombstone is recognized by its empty value alone;
    /// take its ids from the key (<see cref="GraphKeys.TryParse"/>).
    /// </summary>
    /// <exception cref="JsonException">The JSON does not match the type.</exception>
    public static StateEvent? DeserializeState(string? eventType, string json) =>
        StateType(eventType) is { } type ? (StateEvent?)JsonSerializer.Deserialize(json, type, Options) : null;

    /// <summary>Reads a UTF-8 state body by its event type, as <see cref="DeserializeState(string?, string)"/>.</summary>
    /// <exception cref="JsonException">The JSON does not match the type.</exception>
    public static StateEvent? DeserializeState(string? eventType, ReadOnlySpan<byte> utf8Json) =>
        StateType(eventType) is { } type ? (StateEvent?)JsonSerializer.Deserialize(utf8Json, type, Options) : null;

    /// <summary>
    /// Reads a message of a state topic as the contract asks of readers. The type comes before the key:
    /// returns null for a message of a newer contract version, which readers skip quietly, whatever its
    /// key: a body under a type that is none of this contract, or a tombstone whose key is no state key.
    /// A null value is a tombstone (<see cref="NodeStateDeleted"/>, <see cref="RelationStateDeleted"/>,
    /// <see cref="BatchAppliedDeleted"/>), whatever its type header. The key is the identity: an id
    /// missing from the body comes from the key, and a body that names another key is refused. A
    /// <see cref="NodeState"/> without <see cref="NodeState.Classification"/> or
    /// <see cref="NodeState.Status"/> is refused.
    /// </summary>
    /// <param name="key">The message key, e.g. <c>node/{id}</c>.</param>
    /// <param name="eventType">The value of the <see cref="GraphHeaders.Type"/> header, or null.</param>
    /// <param name="value">The message value.</param>
    /// <param name="tombstone">True if the message value is null.</param>
    /// <exception cref="FormatException">
    /// A body comes without a type, or with a type of this contract that has no state body (a tombstone
    /// type, <see cref="GraphEventTypes.BatchCompleted"/>); the key is missing, or a body's key is no
    /// state key; the body does not fit its kind, names another key, or is a node without its
    /// classification or status.
    /// </exception>
    /// <exception cref="JsonException">The body is not JSON of the event type.</exception>
    public static StateEvent? ReadState(string? key, string? eventType, ReadOnlySpan<byte> value, bool tombstone)
    {
        Type? type = null;
        if (!tombstone)
        {
            if (string.IsNullOrEmpty(eventType))
                throw new FormatException($"A body without the {GraphHeaders.Type} header.");
            type = StateType(eventType);
            if (type is null)
            {
                return GraphEventTypes.IsKnown(eventType)
                    ? throw new FormatException($"A body under {eventType}, a type without a state body; a tombstone has a null value.")
                    : null;
            }
        }

        if (string.IsNullOrEmpty(key))
            throw new FormatException("The message has no key.");
        if (!GraphKeys.TryParse(key, out var parsed))
            return tombstone ? null : throw new FormatException($"\"{key}\" is no state key.");
        var parts = parsed.Parts;
        // Only a tombstone has no body type here.
        if (type is null)
        {
            return parsed.Kind switch
            {
                GraphKeys.NodeKind => new NodeStateDeleted { NodeId = parts[0] },
                GraphKeys.RelationKind => new RelationStateDeleted { Subject = parts[0], Predicate = parts[1], Object = parts[2] },
                _ => new BatchAppliedDeleted { BatchId = parts[0] },
            };
        }

        var body = (StateEvent?)JsonSerializer.Deserialize(value, type, StateReadOptions) ?? throw new JsonException("The body is null.");
        return (body, parsed.Kind) switch
        {
            (NodeState { Classification: null or "" }, GraphKeys.NodeKind) => throw new FormatException($"A {nameof(NodeState)} without a Classification."),
            (NodeState { Status: null or "" }, GraphKeys.NodeKind) => throw new FormatException($"A {nameof(NodeState)} without a Status."),
            (NodeState node, GraphKeys.NodeKind) => node with { NodeId = FromKey(node.NodeId, parts[0], "node") },
            (RelationState relation, GraphKeys.RelationKind) => relation with
            {
                Subject = FromKey(relation.Subject, parts[0], "subject"),
                Predicate = FromKey(relation.Predicate, parts[1], "predicate"),
                Object = FromKey(relation.Object, parts[2], "object"),
            },
            (BatchApplied batch, GraphKeys.BatchKind) => batch with { BatchId = FromKey(batch.BatchId, parts[0], "batch") },
            _ => throw new FormatException($"A {eventType} does not belong under the key {key}."),
        };
    }

    /// <inheritdoc cref="ReadState(string?, string?, ReadOnlySpan{byte}, bool)"/>
    public static StateEvent? ReadState(string? key, string? eventType, byte[]? value) =>
        ReadState(key, eventType, value, value is null);

    /// <summary>The id of the body, or of the key if the body has none.</summary>
    /// <exception cref="FormatException">The body names another id than the key.</exception>
    private static string FromKey(string? body, string key, string what) =>
        string.IsNullOrEmpty(body) ? key
        : body == key ? body
        : throw new FormatException($"The body names {what} {body}, the key {key}.");

    private static JsonSerializerOptions CreateStateReadOptions()
    {
        // The ids of a state body are required for writers; a reader takes a missing one from the key.
        string[] ids = [nameof(NodeState.NodeId), nameof(RelationState.Subject), nameof(RelationState.Predicate), nameof(RelationState.Object), nameof(BatchApplied.BatchId)];
        var options = new JsonSerializerOptions(Options)
        {
            TypeInfoResolver = new DefaultJsonTypeInfoResolver
            {
                Modifiers =
                {
                    info =>
                    {
                        if (!typeof(StateEvent).IsAssignableFrom(info.Type))
                            return;
                        foreach (var property in info.Properties)
                        {
                            if (ids.Contains(property.Name))
                                property.IsRequired = false;
                        }
                    },
                },
            },
        };
        options.MakeReadOnly();
        return options;
    }

    private static JsonSerializerOptions CreateOptions()
    {
        var options = new JsonSerializerOptions
        {
            DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
            PropertyNameCaseInsensitive = true,
            // Identifiers and values keep their umlauts; JSON needs no more escaping than its own.
            Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
        };
        // Shared by every reader and writer of the contract; a change by one would alter the wire format for all.
        options.MakeReadOnly(populateMissingResolver: true);
        return options;
    }
}
