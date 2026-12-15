// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Buffers;
using System.Text;
using System.Text.Json;

namespace Gaeco.EventRouter.Api.Graph;

/// <summary>
/// The <c>state</c> column of a node row: existence, archive and the properties with their
/// contributions, as compact JSON arrays with times in Unix milliseconds. A batch writes it for every
/// node it touches, so its size is what saving a batch costs.
/// </summary>
/// <remarks>
/// <code>
/// { "e": [[source, since]],
///   "a": [by, at, cause],
///   "p": [[name, hasValue, value, lastChangedVersion, [source, actor, at] | null,
///          [[source, value, version, at, actor]]]] }
/// </code>
/// </remarks>
public static class NodeDocument
{
    public static string Write(GraphNode node)
    {
        var buffer = new ArrayBufferWriter<byte>(256);
        using (var json = new Utf8JsonWriter(buffer))
        {
            json.WriteStartObject();
            json.WriteStartArray("e");
            foreach (var (source, since) in node.Existence)
            {
                json.WriteStartArray();
                json.WriteStringValue(source);
                json.WriteNumberValue(since.ToUnixTimeMilliseconds());
                json.WriteEndArray();
            }
            json.WriteEndArray();

            if (node.Archived is { } archived)
            {
                json.WriteStartArray("a");
                json.WriteStringValue(archived.By);
                json.WriteNumberValue(archived.At.ToUnixTimeMilliseconds());
                json.WriteStringValue(archived.Cause);
                json.WriteEndArray();
            }

            json.WriteStartArray("p");
            foreach (var (name, property) in node.Properties)
            {
                json.WriteStartArray();
                json.WriteStringValue(name);
                json.WriteNumberValue(property.HasValue ? 1 : 0);
                json.WriteStringValue(property.Value);
                json.WriteNumberValue(property.LastChangedVersion);
                if (property.SetBy is { } setter)
                {
                    json.WriteStartArray();
                    json.WriteStringValue(setter.Source);
                    json.WriteStringValue(setter.Actor);
                    json.WriteNumberValue(setter.At.ToUnixTimeMilliseconds());
                    json.WriteEndArray();
                }
                else
                    json.WriteNullValue();
                json.WriteStartArray();
                foreach (var (source, contribution) in property.Contributions)
                {
                    json.WriteStartArray();
                    json.WriteStringValue(source);
                    json.WriteStringValue(contribution.Value);
                    json.WriteNumberValue(contribution.Version);
                    json.WriteNumberValue(contribution.At.ToUnixTimeMilliseconds());
                    json.WriteStringValue(contribution.Actor);
                    json.WriteEndArray();
                }
                json.WriteEndArray();
                json.WriteEndArray();
            }
            json.WriteEndArray();
            json.WriteEndObject();
        }
        return Encoding.UTF8.GetString(buffer.WrittenSpan);
    }

    /// <summary>
    /// Fills a node from its document. <paramref name="pool"/> shares repeated strings (names, sources,
    /// actors), <paramref name="setters"/> equal setters; a contribution's value equal to the current
    /// value is the same string.
    /// </summary>
    public static void Read(string document, GraphNode node, Func<string, string> pool, Func<ValueSetter, ValueSetter> setters)
    {
        using var json = JsonDocument.Parse(document);
        var root = json.RootElement;

        foreach (var entry in root.GetProperty("e").EnumerateArray())
            node.Existence[pool(entry[0].GetString()!)] = Time(entry[1]);

        if (root.TryGetProperty("a", out var archived))
            node.Archived = new ArchiveState(pool(archived[0].GetString()!), Time(archived[1]), pool(archived[2].GetString()!));

        foreach (var entry in root.GetProperty("p").EnumerateArray())
        {
            var value = entry[2].GetString();
            var contributions = entry[5];
            var property = new PropertyState
            {
                HasValue = entry[1].GetInt32() == 1,
                Value = value,
                LastChangedVersion = entry[3].GetInt64(),
                SetBy = entry[4].ValueKind == JsonValueKind.Array
                    ? setters(new ValueSetter(pool(entry[4][0].GetString()!), Pooled(entry[4][1], pool), Time(entry[4][2])))
                    : null,
                Contributions = new SmallMap<Contribution>(contributions.GetArrayLength()),
            };
            foreach (var contribution in contributions.EnumerateArray())
            {
                var delivered = contribution[1].GetString();
                property.Contributions[pool(contribution[0].GetString()!)] = new Contribution(
                    delivered == value ? value : delivered, contribution[2].GetInt64(), Time(contribution[3]), Pooled(contribution[4], pool));
            }
            node.Properties[pool(entry[0].GetString()!)] = property;
        }
    }

    private static string? Pooled(JsonElement element, Func<string, string> pool) =>
        element.GetString() is { } text ? pool(text) : null;

    private static DateTimeOffset Time(JsonElement element) => DateTimeOffset.FromUnixTimeMilliseconds(element.GetInt64());
}
