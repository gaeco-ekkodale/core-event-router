// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Globalization;

namespace Gaeco.Graph.Contracts;

/// <summary>
/// The Kafka headers of every graph message: CloudEvents 1.0, Kafka binary content mode, tombstones
/// included. The values are UTF-8 strings; everything else is in the body.
/// </summary>
public static class GraphHeaders
{
    /// <summary>The CloudEvents version, <see cref="SpecVersionValue"/>.</summary>
    public const string SpecVersion = "ce_specversion";

    /// <summary>The event type, one of <see cref="GraphEventTypes"/>; tells a reader how to read the body.</summary>
    public const string Type = "ce_type";

    /// <summary>
    /// A unique id of the event, chosen by the writer. In an inbox the router applies an id once, so a
    /// resend is harmless; a single change is echoed with it as <see cref="NodeState.CausedBy"/>.
    /// </summary>
    public const string Id = "ce_id";

    /// <summary>
    /// The writer, as its Keycloak client id, e.g. <c>app-raumbuch</c>. Informational: the router takes
    /// the module from the inbox topic.
    /// </summary>
    public const string Source = "ce_source";

    /// <summary>When the event occurred, RFC 3339 in UTC. Informational.</summary>
    public const string Time = "ce_time";

    /// <summary><see cref="JsonContentType"/>; absent on a tombstone.</summary>
    public const string ContentType = "content-type";

    /// <summary>The value of <see cref="SpecVersion"/>.</summary>
    public const string SpecVersionValue = "1.0";

    /// <summary>The value of <see cref="ContentType"/>.</summary>
    public const string JsonContentType = "application/json";

    /// <summary>The headers of one message, in the order they are written.</summary>
    /// <param name="eventType">One of <see cref="GraphEventTypes"/>.</param>
    /// <param name="source">The writer's Keycloak client id.</param>
    /// <param name="id">The event id; a new GUID if omitted.</param>
    /// <param name="time">When the event occurred; now if omitted.</param>
    /// <param name="tombstone">Whether the message is a tombstone, which has no <see cref="ContentType"/>.</param>
    public static IReadOnlyList<KeyValuePair<string, string>> Create(
        string eventType, string source, string? id = null, DateTimeOffset? time = null, bool tombstone = false)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(eventType);
        ArgumentException.ThrowIfNullOrWhiteSpace(source);
        var headers = new List<KeyValuePair<string, string>>(6)
        {
            new(SpecVersion, SpecVersionValue),
            new(Type, eventType),
            new(Id, string.IsNullOrWhiteSpace(id) ? Guid.NewGuid().ToString("D") : id),
            new(Source, source),
            new(Time, FormatTime(time ?? DateTimeOffset.UtcNow)),
        };
        if (!tombstone)
            headers.Add(new(ContentType, JsonContentType));
        return headers;
    }

    /// <summary>A time as <see cref="Time"/> carries it: RFC 3339 in UTC, with milliseconds.</summary>
    public static string FormatTime(DateTimeOffset time) =>
        time.UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture);

    /// <summary>The event type of a message; null when the header is missing or blank.</summary>
    /// <param name="headers">The decoded headers.</param>
    public static string? TypeOf(IReadOnlyDictionary<string, string> headers) => ValueOf(headers, Type);

    /// <summary>The event id of a message; null when the header is missing or blank.</summary>
    /// <param name="headers">The decoded headers.</param>
    public static string? IdOf(IReadOnlyDictionary<string, string> headers) => ValueOf(headers, Id);

    /// <summary>The writer of a message; null when the header is missing or blank.</summary>
    /// <param name="headers">The decoded headers.</param>
    public static string? SourceOf(IReadOnlyDictionary<string, string> headers) => ValueOf(headers, Source);

    /// <summary>When the event of a message occurred; null when the header is missing or no time.</summary>
    /// <param name="headers">The decoded headers.</param>
    public static DateTimeOffset? TimeOf(IReadOnlyDictionary<string, string> headers) =>
        ValueOf(headers, Time) is { } value
        && DateTimeOffset.TryParse(value, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out var time)
            ? time
            : null;

    private static string? ValueOf(IReadOnlyDictionary<string, string> headers, string name) =>
        headers.TryGetValue(name, out var value) && !string.IsNullOrWhiteSpace(value) ? value : null;
}
