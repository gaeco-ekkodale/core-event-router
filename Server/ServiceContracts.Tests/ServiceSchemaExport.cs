// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Reflection;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Schema;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using System.Text.RegularExpressions;
using System.Xml.Linq;
using Gaeco.Access.Contracts;
using Gaeco.Guideline.Contracts;
using Gaeco.Ontology.Contracts;
using Gaeco.UseCase.Contracts;

namespace Gaeco.EventRouter.ServiceContracts.Tests;

/// <summary>
/// Writes one JSON Schema per service topic body into <c>docs/developer/schemas/{service}/{Type}.schema.json</c>,
/// from the types of the service contract packages with <see cref="JsonSchemaExporter"/> and each
/// package's own JSON options. Descriptions come from the packages' XML documentation. A property is
/// required when its type is not nullable: the services always write it. A file is only rewritten
/// when its schema changed.
/// </summary>
public sealed partial class ServiceSchemaExport
{
    private static readonly (string Folder, Type Type, string EventType, string Topic, JsonSerializerOptions Options)[] Bodies =
    [
        ("access", typeof(ClassificationRightsUpserted), AccessEventTypes.ClassificationRightsUpserted, AccessTopics.ClassificationRights, AccessEventJson.Options),
        ("access", typeof(UserGroupUpserted), AccessEventTypes.UserGroupUpserted, AccessTopics.UserGroups, AccessEventJson.Options),
        ("guideline", typeof(GuidelineUpserted), GuidelineEventTypes.GuidelineUpserted, GuidelineTopics.Guidelines, GuidelineEventJson.Options),
        ("guideline", typeof(ClassificationUpserted), GuidelineEventTypes.ClassificationUpserted, GuidelineTopics.Guidelines, GuidelineEventJson.Options),
        ("ontology", typeof(OntologyUpserted), OntologyEventTypes.OntologyUpserted, OntologyTopics.Ontologies, OntologyEventJson.Options),
        ("use-case", typeof(UseCaseUpserted), UseCaseEventTypes.UseCaseUpserted, UseCaseTopics.UseCases, UseCaseEventJson.Options),
    ];

    /// <summary>
    /// String properties with a few known values. A newer contract version may add values, so they are
    /// listed as <c>examples</c> with the reading rule, not as an <c>enum</c>.
    /// </summary>
    private static readonly Dictionary<(Type, string), (string[] Values, string Rule)> KnownValues = new()
    {
        [(typeof(PropertyRightContent), nameof(PropertyRightContent.Right))] =
            ([AccessRights.Read, AccessRights.Write], "Write includes Read. Treat an unknown value as no right."),
        [(typeof(GuidelineElement), nameof(GuidelineElement.Status))] =
            ([ElementStatuses.Active, ElementStatuses.Inactive], "Read an unknown value like an absent one."),
        [(typeof(ClassificationPropertyContent), nameof(ClassificationPropertyContent.Status))] =
            ([ElementStatuses.Active, ElementStatuses.Inactive], "Read an unknown value like an absent one."),
        [(typeof(PropertyContent), nameof(PropertyContent.StorageType))] =
            ([StorageTypes.Boolean, StorageTypes.Character, StorageTypes.Integer, StorageTypes.Real, StorageTypes.String, StorageTypes.Time, StorageTypes.Date],
             "Treat an unknown value as text."),
        [(typeof(PropertyContent), nameof(PropertyContent.Kind))] =
            ([PropertyKinds.Simple, PropertyKinds.Enum, PropertyKinds.Tree, PropertyKinds.SuperEnum], "Read an unknown value like an absent one."),
        [(typeof(PropertyAssignmentContent), nameof(PropertyAssignmentContent.Kind))] =
            ([AssignmentKinds.Simple, AssignmentKinds.Enum, AssignmentKinds.SuperEnum, AssignmentKinds.Plain], "Read an unknown value like an absent one."),
    };

    /// <summary>Property descriptions whose XML documentation refers to .NET-only members or is ambiguous without them.</summary>
    private static readonly Dictionary<(Type, string), string> Descriptions = new()
    {
        [(typeof(PropertyRightContent), nameof(PropertyRightContent.PropertyIdentifier))] =
            "The identifier of the property: the Identifier of the Property of a classification property on the guideline topic.",
        [(typeof(ClassificationPropertyContent), nameof(ClassificationPropertyContent.Definition))] =
            "The definition. Absent when it equals the Definition of Property; empty when the classification property explicitly has none.",
        [(typeof(ClassificationPropertyContent), nameof(ClassificationPropertyContent.Property))] =
            "The assigned property. Its Identifier is the key a value of this classification property is stored under; it can differ from the Identifier of the classification property when several classification properties share one property.",
        [(typeof(PropertyAssignmentContent), nameof(PropertyAssignmentContent.SelectedEnumId))] =
            "The Id of the item of Enums that an enum assignment preselects.",
        [(typeof(ClassificationPropertyReference), nameof(ClassificationPropertyReference.ClassificationPropertyId))] =
            "The Id of the classification property.",
        [(typeof(OntologyPredicateContent), nameof(OntologyPredicateContent.Label))] =
            "The rdfs:label, chosen like the Label of a class.",
    };

    /// <summary>Type descriptions whose XML documentation refers to .NET-only members.</summary>
    private static readonly Dictionary<Type, string> TypeDescriptions = new()
    {
        [typeof(GuidelineUpserted)] = "The header of a guideline: its version, name, guideline and domain metadata. Key guideline/<guidelineId>.",
        [typeof(ClassificationUpserted)] = "A classification with all its classification properties, each with its property and property-set definition, so a reader replaces its copy of the classification with the event. Key classification/<guidelineId>/<identifier>.",
    };

    [Fact]
    public void EveryServiceBody_HasItsSchemaInTheDocs()
    {
        var root = Path.Combine(RepositoryRoot(), "docs", "developer", "schemas");
        foreach (var body in Bodies)
        {
            var schema = Schema(body).ToJsonString(new JsonSerializerOptions { WriteIndented = true, Encoder = System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping })
                .ReplaceLineEndings("\n") + "\n";
            var directory = Path.Combine(root, body.Folder);
            Directory.CreateDirectory(directory);
            var file = Path.Combine(directory, $"{body.Type.Name}.schema.json");
            if (!File.Exists(file) || File.ReadAllText(file) != schema)
                File.WriteAllText(file, schema);

            Assert.Contains("\"properties\"", schema);
        }
    }

    [Fact]
    public void TheSchemas_RequireWhatTheServicesAlwaysWrite()
    {
        Assert.Equal(["UseCaseId", "UserGroupId", "ClassificationIdentifier", "Properties"], Required(Schema(Bodies[0])));
        Assert.Equal(["UseCaseId", "Name"], Required(Schema(Bodies[5])));

        var ontology = Schema(Bodies[4]);
        // The JSON name, not the .NET one.
        var relation = ontology["properties"]!["Relations"]!["items"]!;
        Assert.NotNull(relation["properties"]!["PropertyUri"]);
        Assert.Equal(["Subjects", "PropertyUri", "Objects"], Required(relation));

        var right = Schema(Bodies[0])["properties"]!["Properties"]!["items"]!["properties"]!["Right"]!;
        Assert.Null(right["enum"]);
        Assert.Equal(["Read", "Write"], right["examples"]!.AsArray().Select(v => v!.GetValue<string>()));
    }

    private static List<string> Required(JsonNode schema) =>
        schema["required"]?.AsArray().Select(r => r!.GetValue<string>()).ToList() ?? [];

    private static JsonObject Schema((string Folder, Type Type, string EventType, string Topic, JsonSerializerOptions Options) body)
    {
        // The types' nullable annotations say what may be absent; the wire options stay as they are.
        var options = new JsonSerializerOptions(body.Options) { RespectNullableAnnotations = true };
        var docs = XmlDocs.For(body.Type.Assembly);
        var exporter = new JsonSchemaExporterOptions
        {
            TreatNullObliviousAsNonNullable = true,
            TransformSchemaNode = (context, node) =>
            {
                if (node is not JsonObject schema)
                    return node;

                var property = context.PropertyInfo;
                var member = property?.AttributeProvider as MemberInfo;
                if (member is not null)
                {
                    var key = (member.DeclaringType!, member.Name);
                    var description = Descriptions.TryGetValue(key, out var fixedText) ? fixedText : docs.Summary(member);
                    if (KnownValues.TryGetValue(key, out var known))
                    {
                        // The summary only names the .NET class of the values.
                        description = $"Known values: {string.Join(", ", known.Values)}. {known.Rule}";
                        schema["examples"] = new JsonArray(known.Values.Select(v => (JsonNode?)JsonValue.Create(v)).ToArray());
                    }
                    if (!string.IsNullOrEmpty(description))
                        schema["description"] = description;
                }
                else if (context.Path.Length > 0 && context.TypeInfo.Kind == JsonTypeInfoKind.Object
                         && docs.Summary(context.TypeInfo.Type) is { Length: > 0 } typeSummary)
                    schema["description"] = typeSummary;

                if (context.TypeInfo.Kind == JsonTypeInfoKind.Object)
                {
                    var required = context.TypeInfo.Properties.Where(p => p.Get is not null && !p.IsGetNullable).Select(p => (JsonNode?)p.Name).ToArray();
                    if (required.Length > 0)
                        schema["required"] = new JsonArray(required);
                }
                return schema;
            },
        };
        var exported = JsonSchemaExporter.GetJsonSchemaAsNode(options, body.Type, exporter).AsObject();
        var typeSummary = TypeDescriptions.TryGetValue(body.Type, out var fixedType) ? fixedType : docs.Summary(body.Type);
        var result = new JsonObject
        {
            ["$schema"] = "https://json-schema.org/draft/2020-12/schema",
            ["title"] = body.Type.Name,
            ["description"] = $"Body of a message with ce_type {body.EventType} on {body.Topic}. Headers: CloudEvents 1.0, Kafka binary content mode."
                + (string.IsNullOrEmpty(typeSummary) ? "" : " " + typeSummary),
        };
        exported.Remove("description");
        foreach (var (name, value) in exported.ToList())
        {
            exported.Remove(name);
            result[name] = DescriptionFirst(value);
        }
        return result;
    }

    /// <summary>Puts <c>description</c> before the other keywords of every subschema, so it reads first.</summary>
    private static JsonNode? DescriptionFirst(JsonNode? node)
    {
        if (node is JsonArray array)
        {
            foreach (var item in array)
                DescriptionFirst(item);
            return array;
        }
        if (node is not JsonObject schema)
            return node;
        var entries = schema.ToList();
        schema.Clear();
        foreach (var (name, value) in entries.OrderBy(e => e.Key == "description" ? 0 : 1))
            schema[name] = DescriptionFirst(value);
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

    /// <summary>The summaries of a package's XML documentation as plain text.</summary>
    private sealed partial class XmlDocs
    {
        private static readonly Dictionary<Assembly, XmlDocs> Cache = [];
        private readonly Dictionary<string, XElement> _members;
        private readonly Assembly _assembly;

        private XmlDocs(Assembly assembly)
        {
            _assembly = assembly;
            var file = Path.ChangeExtension(assembly.Location, ".xml");
            Assert.True(File.Exists(file), $"The XML documentation of {assembly.GetName().Name} was not copied to the output: {file}");
            _members = XDocument.Load(file).Descendants("member")
                .ToDictionary(m => (string)m.Attribute("name")!, m => m);
        }

        public static XmlDocs For(Assembly assembly)
        {
            lock (Cache)
            {
                if (!Cache.TryGetValue(assembly, out var docs))
                    Cache[assembly] = docs = new XmlDocs(assembly);
                return docs;
            }
        }

        public string? Summary(Type type) => Text($"T:{type.FullName}");

        public string? Summary(MemberInfo member) => Text($"P:{member.DeclaringType!.FullName}.{member.Name}");

        private string? Text(string id)
        {
            if (!_members.TryGetValue(id, out var member) || member.Element("summary") is not { } summary)
                return null;
            return Whitespace().Replace(Render(summary), " ").Trim();
        }

        private string Render(XElement element) => string.Concat(element.Nodes().Select(node => node switch
        {
            XText text => text.Value,
            XElement { Name.LocalName: "see" or "seealso" } see when see.Attribute("langword") is { } word => word.Value,
            XElement { Name.LocalName: "see" or "seealso" } see when see.Attribute("cref") is { } cref => see.IsEmpty ? Name(cref.Value) : Render(see),
            XElement { Name.LocalName: "paramref" or "typeparamref" } reference => (string?)reference.Attribute("name") ?? "",
            XElement { Name.LocalName: "para" } para => " " + Render(para) + " ",
            XElement other => Render(other),
            _ => "",
        }));

        /// <summary>The name a cref stands for on the wire: the JSON name of a property, else the simple name.</summary>
        private string Name(string cref)
        {
            var id = cref.Split('(')[0];
            var name = id[(id.LastIndexOf('.') + 1)..];
            if (id.StartsWith("P:", StringComparison.Ordinal))
            {
                var typeName = id[2..id.LastIndexOf('.')];
                var property = _assembly.GetType(typeName)?.GetProperty(name);
                if (property?.GetCustomAttribute<JsonPropertyNameAttribute>() is { } json)
                    return json.Name;
            }
            return name;
        }

        [GeneratedRegex(@"\s+")]
        private static partial Regex Whitespace();
    }
}
