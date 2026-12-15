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
using System.Text;
using System.Text.Json;
using Gaeco.EventRouter.Api.Graph;
using Gaeco.Graph.Contracts;

namespace Gaeco.EventRouter.Api.Routing;

/// <summary>What a change does to the graph.</summary>
public enum ChangeKind
{
    /// <summary><see cref="NodeUpserted"/>: sets the listed values; without <c>BasedOn</c> it also asserts the node.</summary>
    Upsert,

    /// <summary><see cref="NodeDeleted"/>: the source withdraws the node and its values.</summary>
    Withdraw,

    /// <summary><see cref="RelationUpserted"/>.</summary>
    RelationUpsert,

    /// <summary><see cref="RelationDeleted"/>.</summary>
    RelationDelete,

    /// <summary>Values or a status only, without asserting the node: what the debug UI resolves a conflict with.</summary>
    SetValues,
}

/// <summary>A change read from an inbox, parsed.</summary>
public sealed record GraphChange
{
    /// <summary>The module whose inbox it came from.</summary>
    public required string Module { get; init; }

    public required ChangeKind Kind { get; init; }

    /// <summary>The <c>ce_type</c> it arrived with.</summary>
    public required string EventType { get; init; }

    /// <summary>The <c>ce_id</c> it arrived with.</summary>
    public required string EventId { get; init; }

    public required Guid UseCase { get; init; }

    /// <summary>The effective source (<see cref="GraphSources.Effective"/>): always the module or one of its sub-sources.</summary>
    public required string Source { get; init; }

    public string? Actor { get; init; }
    public string? BatchId { get; init; }

    /// <summary>The node version the writer saw; conflicts are checked against what changed since.</summary>
    public long? BasedOn { get; init; }

    /// <summary>The node of a node event; the subject of a relation event.</summary>
    public required string NodeId { get; init; }

    /// <summary>The classification of <see cref="NodeUpserted"/>.</summary>
    public string? Classification { get; init; }

    public IReadOnlyDictionary<string, string?>? Set { get; init; }

    /// <summary>
    /// The <see cref="NodeUpserted.Status"/> or <see cref="RelationUpserted.Status"/>: <see cref="NodeStatus.Archived"/>
    /// or <see cref="NodeStatus.Active"/>.
    /// </summary>
    public string? Status { get; init; }

    /// <summary>Properties whose value the source withdraws. Not on the wire: only the debug UI sets it.</summary>
    public IReadOnlyList<string>? Unset { get; init; }

    public RelationKey? Relation { get; init; }

    /// <summary>The open conflict this change resolves. Not on the wire: only the debug UI sets it.</summary>
    public string? Resolves { get; init; }

    /// <summary>How a reason names the change.</summary>
    public string Label => Relation is { } r
        ? $"{EventType} {r.Subject} -[{r.Predicate}]-> {r.Object}"
        : $"{EventType} {NodeId}";

    /// <summary>Reads a change by its event type; <see cref="BatchCompleted"/> is none.</summary>
    /// <param name="module">The module whose inbox it came from.</param>
    /// <param name="eventId">The <c>ce_id</c> header.</param>
    public static bool TryParse(
        string module, string? eventType, string? eventId, string body, [NotNullWhen(true)] out GraphChange? change, out string error)
    {
        change = null;
        InboxEvent? read;
        try
        {
            read = GraphJson.DeserializeInbox(eventType, body);
        }
        catch (JsonException exception)
        {
            error = InvalidBody(eventType, body, exception);
            return false;
        }
        if (read is null)
        {
            error = GraphEventTypes.IsInbox(eventType) ? $"Body of {eventType} is empty." : $"{eventType ?? "No ce_type"} is no inbox event type.";
            return false;
        }
        return TryCreate(module, eventType!, eventId, read, out change, out error);
    }

    /// <summary>
    /// The longest id or envelope field the router keeps, in UTF-8 bytes. Ids are parts of database
    /// index keys, and an index row holds at most about 2.7 KB.
    /// </summary>
    public const int MaxIdBytes = 512;

    /// <summary>
    /// Why a text cannot be an id or an envelope field the router keeps; null when it can. Control
    /// characters (U+0000 to U+001F) are refused: PostgreSQL cannot store U+0000 in text, and U+001E and
    /// U+001F separate sources and provenance tokens in the database.
    /// </summary>
    /// <param name="field">How the reason names the field.</param>
    public static string? InvalidText(string? value, string field)
    {
        if (value is null)
            return null;
        foreach (var c in value)
        {
            if (c < ' ')
                return $"{field} contains the control character U+{(int)c:X4}.";
        }
        return value.Length * 3 > MaxIdBytes && Encoding.UTF8.GetByteCount(value) > MaxIdBytes
            ? $"{field} is longer than {MaxIdBytes} bytes."
            : null;
    }

    /// <summary>The first field of the event that <see cref="InvalidText"/> refuses, with why; null when all are valid.</summary>
    private static string? InvalidFields(string eventType, string? eventId, InboxEvent read) =>
        InvalidText(eventId, $"The ce_id of {eventType}")
        ?? InvalidText(read.Source, $"The Source of {eventType} {eventId}")
        ?? InvalidText(read.Actor, $"The Actor of {eventType} {eventId}")
        ?? InvalidText(read.BatchId, $"The BatchId of {eventType} {eventId}")
        ?? read switch
        {
            NodeUpserted upserted => InvalidText(upserted.NodeId, $"The NodeId of {eventType} {eventId}")
                ?? InvalidText(upserted.Classification, $"The Classification of {eventType} {eventId}"),
            NodeEvent node => InvalidText(node.NodeId, $"The NodeId of {eventType} {eventId}"),
            RelationEvent relation => InvalidText(relation.Subject, $"The Subject of {eventType} {eventId}")
                ?? InvalidText(relation.Predicate, $"The Predicate of {eventType} {eventId}")
                ?? InvalidText(relation.Object, $"The Object of {eventType} {eventId}"),
            _ => null,
        };

    /// <summary>A change from a read inbox event; checks what the JSON schema cannot.</summary>
    public static bool TryCreate(
        string module, string eventType, string? eventId, InboxEvent read, [NotNullWhen(true)] out GraphChange? change, out string error)
    {
        change = null;
        error = read switch
        {
            _ when string.IsNullOrWhiteSpace(eventId) => $"{eventType} without a ce_id.",
            _ when InvalidFields(eventType, eventId, read) is { } invalid => invalid,
            _ when read.UseCaseId == Guid.Empty => $"{eventType} {eventId} without a UseCaseId.",
            BatchCompleted => $"{eventType} is no change.",
            NodeEvent node when string.IsNullOrWhiteSpace(node.NodeId) => $"{eventType} {eventId} without a NodeId.",
            NodeUpserted upserted when string.IsNullOrWhiteSpace(upserted.Classification) => $"Node {upserted.NodeId} was upserted without a Classification.",
            NodeUpserted { Status: not (null or NodeStatus.Archived or NodeStatus.Active) } upserted
                => $"Node {upserted.NodeId}: Status {upserted.Status} is neither {NodeStatus.Archived} nor {NodeStatus.Active}.",
            RelationEvent relation when string.IsNullOrWhiteSpace(relation.Subject) || string.IsNullOrWhiteSpace(relation.Object)
                => $"{eventType} {eventId}: a relation needs both ends.",
            RelationEvent relation when string.IsNullOrWhiteSpace(relation.Predicate) => $"Relation {relation.Subject} -> {relation.Object} has no Predicate.",
            RelationUpserted { Status: not (null or NodeStatus.Archived or NodeStatus.Active) } upserted
                => $"Relation {upserted.Subject} -> {upserted.Object}: Status {upserted.Status} is neither {NodeStatus.Archived} nor {NodeStatus.Active}.",
            _ => string.Empty,
        };
        if (error.Length > 0)
            return false;

        change = read switch
        {
            NodeUpserted upserted => Common(module, eventType, eventId!, read, ChangeKind.Upsert, upserted.NodeId) with
            {
                Classification = upserted.Classification,
                Set = upserted.Values,
                Status = upserted.Status,
            },
            NodeDeleted deleted => Common(module, eventType, eventId!, read, ChangeKind.Withdraw, deleted.NodeId),
            RelationEvent relation => Common(module, eventType, eventId!, read,
                relation is RelationUpserted ? ChangeKind.RelationUpsert : ChangeKind.RelationDelete, relation.Subject) with
            {
                Relation = new RelationKey(relation.Subject, relation.Predicate, relation.Object),
                Status = (relation as RelationUpserted)?.Status,
            },
            _ => null,
        };
        if (change is null)
        {
            error = $"{eventType} is no change.";
            return false;
        }
        return true;
    }

    /// <summary>
    /// Why a body that does not deserialize is refused. A <c>UseCaseId</c> that is no GUID names no use
    /// case the UseCaseService has, so it reads as an unknown use case.
    /// </summary>
    public static string InvalidBody(string? eventType, string body, JsonException exception) =>
        NoGuidUseCase(body) is { } useCase
            ? $"Use case {useCase} does not exist ({eventType}: its UseCaseId is no GUID)."
            : $"Body of {eventType} is not valid: {exception.Message}";

    /// <summary>The <c>UseCaseId</c> of a JSON object when it is a string but no GUID; null otherwise.</summary>
    private static string? NoGuidUseCase(string body)
    {
        try
        {
            using var json = JsonDocument.Parse(body);
            if (json.RootElement.ValueKind != JsonValueKind.Object)
                return null;
            foreach (var property in json.RootElement.EnumerateObject())
            {
                // Case-insensitive, as GraphJson reads.
                if (string.Equals(property.Name, nameof(InboxEvent.UseCaseId), StringComparison.OrdinalIgnoreCase))
                    return property.Value.ValueKind == JsonValueKind.String && property.Value.GetString() is { Length: > 0 } text && !Guid.TryParse(text, out _)
                        ? text
                        : null;
            }
            return null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static GraphChange Common(string module, string eventType, string eventId, InboxEvent read, ChangeKind kind, string nodeId) => new()
    {
        Module = module,
        Kind = kind,
        EventType = eventType,
        EventId = eventId,
        UseCase = read.UseCaseId,
        Source = GraphSources.Effective(module, read.Source),
        Actor = read.Actor,
        BatchId = read.BatchId,
        BasedOn = read.BasedOn,
        NodeId = nodeId,
    };
}
