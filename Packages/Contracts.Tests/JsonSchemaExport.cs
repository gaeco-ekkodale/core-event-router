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
using System.Text.Json.Nodes;
using System.Text.Json.Schema;

namespace Gaeco.Graph.Contracts.Tests;

/// <summary>
/// Writes one JSON Schema per body into <c>docs/developer/schemas/</c> of the repository, from the contract types
/// with <see cref="JsonSchemaExporter"/>: <c>inbox/{Type}.schema.json</c> and <c>state/{Type}.schema.json</c>.
/// A file is only rewritten when its schema changed.
/// </summary>
public sealed class JsonSchemaExport
{
    private static readonly (string Folder, Type Type, string EventType)[] Bodies =
    [
        ("inbox", typeof(NodeUpserted), GraphEventTypes.NodeUpserted),
        ("inbox", typeof(NodeDeleted), GraphEventTypes.NodeDeleted),
        ("inbox", typeof(RelationUpserted), GraphEventTypes.RelationUpserted),
        ("inbox", typeof(RelationDeleted), GraphEventTypes.RelationDeleted),
        ("inbox", typeof(BatchCompleted), GraphEventTypes.BatchCompleted),
        ("state", typeof(NodeState), GraphEventTypes.NodeUpserted),
        ("state", typeof(RelationState), GraphEventTypes.RelationUpserted),
        ("state", typeof(BatchApplied), GraphEventTypes.BatchApplied),
    ];

    /// <summary>The allowed values of the string properties that take one of a few.</summary>
    private static readonly Dictionary<(Type, string), string[]> Allowed = new()
    {
        [(typeof(NodeUpserted), nameof(NodeUpserted.Status))] = [NodeStatus.Archived, NodeStatus.Active],
        [(typeof(RelationUpserted), nameof(RelationUpserted.Status))] = [NodeStatus.Archived, NodeStatus.Active],
        [(typeof(BatchCompleted), nameof(BatchCompleted.Mode))] = [BatchMode.Snapshot, BatchMode.Changes],
        [(typeof(NodeState), nameof(NodeState.Status))] = [NodeStatus.Active, NodeStatus.Archived],
        [(typeof(ArchiveInfo), nameof(ArchiveInfo.Cause))] = [ArchiveCause.Withdrawn, ArchiveCause.Manual],
    };

    /// <summary>The ids and names the router rejects when empty: at least one character.</summary>
    private static readonly HashSet<string> NonEmpty =
    [
        nameof(InboxEvent.UseCaseId), nameof(NodeEvent.NodeId), nameof(NodeUpserted.Classification),
        nameof(IRelation.Subject), nameof(IRelation.Predicate), nameof(IRelation.Object),
    ];

    /// <summary>Maps whose values may be null, "explicitly empty"; a type argument carries no nullability the exporter sees.</summary>
    private static readonly HashSet<(Type, string)> NullableValues =
    [
        (typeof(NodeUpserted), nameof(NodeUpserted.Values)),
        (typeof(NodeState), nameof(NodeState.Values)),
    ];

    [Fact]
    public void EveryBody_HasItsSchemaInTheDocs()
    {
        var root = Path.Combine(RepositoryRoot(), "docs", "developer", "schemas");
        foreach (var (folder, type, eventType) in Bodies)
        {
            var schema = Schema(type, folder, eventType).ToJsonString(new JsonSerializerOptions { WriteIndented = true }).ReplaceLineEndings("\n") + "\n";
            var directory = Path.Combine(root, folder);
            Directory.CreateDirectory(directory);
            var file = Path.Combine(directory, $"{type.Name}.schema.json");
            if (!File.Exists(file) || File.ReadAllText(file) != schema)
                File.WriteAllText(file, schema);

            Assert.Contains("\"properties\"", schema);
        }
    }

    [Fact]
    public void TheSchemas_RequireWhatTheContractRequires()
    {
        var upserted = Schema(typeof(NodeUpserted), "inbox", GraphEventTypes.NodeUpserted);
        var required = upserted["required"]!.AsArray().Select(r => r!.GetValue<string>()).ToList();
        Assert.Equal(["UseCaseId", "NodeId", "Classification"], required);
        Assert.Equal(["Archived", "Active"], upserted["properties"]!["Status"]!["enum"]!.AsArray().Where(v => v is not null).Select(v => v!.GetValue<string>()));
        // A value is a string or explicitly null.
        Assert.Equal("""["string","null"]""", upserted["properties"]!["Values"]!["additionalProperties"]!["type"]!.ToJsonString());

        // Empty means rejected.
        Assert.All(new[] { "UseCaseId", "NodeId", "Classification" }, p => Assert.Equal(1, upserted["properties"]![p]!["minLength"]!.GetValue<int>()));
        var relation = Schema(typeof(RelationUpserted), "inbox", GraphEventTypes.RelationUpserted);
        Assert.All(new[] { "Subject", "Predicate", "Object" }, p => Assert.Equal(1, relation["properties"]![p]!["minLength"]!.GetValue<int>()));
        Assert.Equal(["Archived", "Active"], relation["properties"]!["Status"]!["enum"]!.AsArray().Where(v => v is not null).Select(v => v!.GetValue<string>()));

        var completed = Schema(typeof(BatchCompleted), "inbox", GraphEventTypes.BatchCompleted);
        Assert.Equal(["UseCaseId", "BatchId"], completed["required"]!.AsArray().Select(r => r!.GetValue<string>()));
        Assert.Equal("""{"type":"string","minLength":1}""", completed["properties"]!["BatchId"]!.ToJsonString());
        // Optional on the other inbox events.
        Assert.Null(upserted["properties"]!["BatchId"]!["minLength"]);
    }

    private static JsonNode Schema(Type type, string folder, string eventType)
    {
        // The types' nullable annotations say what may be absent; the wire options stay as they are.
        var options = new JsonSerializerOptions(GraphJson.Options) { RespectNullableAnnotations = true };
        var exporter = new JsonSchemaExporterOptions
        {
            TreatNullObliviousAsNonNullable = true,
            TransformSchemaNode = (context, node) =>
            {
                if (context.PropertyInfo is { } named && node is JsonObject text && NonEmpty.Contains(named.Name))
                    text["minLength"] = 1;
                // The router rejects a BatchCompleted without its BatchId, which is optional on the other inbox events.
                if (context.PropertyInfo is null && context.TypeInfo.Type == typeof(BatchCompleted) && node is JsonObject completed
                    && completed["properties"] is JsonObject properties && completed["required"] is JsonArray required)
                {
                    properties[nameof(BatchCompleted.BatchId)] = new JsonObject { ["type"] = "string", ["minLength"] = 1 };
                    required.Add(nameof(BatchCompleted.BatchId));
                }
                if (context.PropertyInfo is { } mapped && node is JsonObject map && NullableValues.Contains((mapped.DeclaringType, mapped.Name))
                    && map["additionalProperties"] is JsonObject entries)
                    entries["type"] = new JsonArray("string", "null");
                if (context.PropertyInfo is { } property && node is JsonObject schema
                    && Allowed.TryGetValue((property.DeclaringType, property.Name), out var values))
                {
                    var allowed = new JsonArray(values.Select(v => (JsonNode?)JsonValue.Create(v)).ToArray());
                    if (property.PropertyType == typeof(string) && !property.IsGetNullable)
                        schema["enum"] = allowed;
                    else
                    {
                        allowed.Add(null);
                        schema["enum"] = allowed;
                    }
                }
                return node;
            },
        };
        var body = JsonSchemaExporter.GetJsonSchemaAsNode(options, type, exporter).AsObject();
        var schema = new JsonObject
        {
            ["$schema"] = "https://json-schema.org/draft/2020-12/schema",
            ["title"] = type.Name,
            ["description"] = folder == "inbox"
                ? $"Body of an inbox message with ce_type {eventType}. Headers: CloudEvents 1.0, Kafka binary content mode."
                : $"Body of a state topic message with ce_type {eventType}. Headers: CloudEvents 1.0, Kafka binary content mode.",
        };
        foreach (var (name, value) in body.ToList())
        {
            body.Remove(name);
            schema[name] = value;
        }
        return schema;
    }

    private static string RepositoryRoot()
    {
        for (var directory = new DirectoryInfo(AppContext.BaseDirectory); directory is not null; directory = directory.Parent)
        {
            if (File.Exists(Path.Combine(directory.FullName, "Gaeco.EventRouter.slnx")))
                return directory.FullName;
        }
        throw new InvalidOperationException("The repository root (Gaeco.EventRouter.slnx) was not found above the test output.");
    }
}
