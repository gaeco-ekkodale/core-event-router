// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Text;

namespace Gaeco.Graph.Contracts.Tests;

public sealed class ContractTests
{
    private const char Backslash = (char)92;

    private static readonly Guid UseCase = Guid.Parse("3fa85f64-5717-4562-b3fc-2c963f66afa6");

    [Fact]
    public void Json_IsPascalCase_OmitsNullProperties_AndKeepsNullValues()
    {
        var json = GraphJson.Serialize(new NodeUpserted
        {
            UseCaseId = UseCase, NodeId = "n1", Classification = "Building", BasedOn = 0,
            Values = new Dictionary<string, string?> { ["Name"] = "Riverside", ["Farbe"] = null },
        });

        Assert.Equal("""{"UseCaseId":"3fa85f64-5717-4562-b3fc-2c963f66afa6","BasedOn":0,"NodeId":"n1","Classification":"Building","Values":{"Name":"Riverside","Farbe":null}}""", json);
        var read = Assert.IsType<NodeUpserted>(GraphJson.DeserializeInbox(GraphEventTypes.NodeUpserted, json.ToLowerInvariant()));
        Assert.Null(read.Values!["farbe"]);
        Assert.Equal(UseCase, read.UseCaseId);
        Assert.Null(GraphJson.DeserializeInbox("Unknown", json));
    }

    [Theory]
    [InlineData("uc-1")]
    [InlineData("")]
    public void Inbox_AUseCaseIdThatIsNoGuid_IsNoValidBody(string useCaseId)
    {
        var json = $$"""{"UseCaseId":"{{useCaseId}}","NodeId":"n1","Classification":"Building"}""";

        Assert.ThrowsAny<System.Text.Json.JsonException>(() => GraphJson.DeserializeInbox(GraphEventTypes.NodeUpserted, json));
    }

    [Fact]
    public void BatchApplied_WritesZeroCounts()
    {
        var json = GraphJson.Serialize(new BatchApplied { BatchId = "b", App = "app-excelimport", Source = "app-excelimport/s1" });

        Assert.Equal("""{"BatchId":"b","App":"app-excelimport","Source":"app-excelimport/s1","Nodes":0,"Relations":0,"Conflicts":0}""", json);
    }

    [Fact]
    public void StateKeys_PercentEncodeEveryPart_AndParseBack()
    {
        var key = GraphKeys.Relation("b1", "https://w3id.org/bot#hasStorey", "Geschoß 1");

        Assert.Equal("rel/b1/https%3A%2F%2Fw3id.org%2Fbot%23hasStorey/Gescho%C3%9F%201", key);
        Assert.True(GraphKeys.TryParse(key, out var parsed));
        Assert.Equal(GraphKeys.RelationKind, parsed.Kind);
        Assert.Equal(["b1", "https://w3id.org/bot#hasStorey", "Geschoß 1"], parsed.Parts);
        Assert.Equal("node/3fa85f64-5717-4562-b3fc-2c963f66afa6", GraphKeys.Node("3fa85f64-5717-4562-b3fc-2c963f66afa6"));
        Assert.Equal("batch/upload-42", GraphKeys.ForState(new BatchApplied { BatchId = "upload-42", App = "a", Source = "a" }));
        Assert.False(GraphKeys.TryParse("run/x", out _));
    }

    [Fact]
    public void ParsedKeys_AreEqualByKindAndParts()
    {
        Assert.True(GraphKeys.TryParse("node/a", out var first));
        Assert.True(GraphKeys.TryParse("node/a", out var second));
        Assert.True(GraphKeys.TryParse("batch/a", out var batch));
        Assert.True(GraphKeys.TryParse("rel/a/p/b", out var relation));

        Assert.Equal(first, second);
        Assert.Equal(first.GetHashCode(), second.GetHashCode());
        Assert.NotEqual(first, batch);
        Assert.Equal(new GraphKey("rel", ["a", "p", "b"]), relation);
        Assert.NotEqual(new GraphKey("rel", ["a", "b", "p"]), relation);
        Assert.Single(new HashSet<GraphKey> { first, second });
    }

    [Fact]
    public void TheInboxKey_IsTheSubSource_OrTheModule()
    {
        Assert.Equal("s1", GraphKeys.ForInbox("app-excelimport", new NodeDeleted { UseCaseId = UseCase, Source = "s1", NodeId = "n" }));
        Assert.Equal("app-excelimport", GraphKeys.ForInbox("app-excelimport", new NodeDeleted { UseCaseId = UseCase, NodeId = "n" }));
    }

    [Fact]
    public void TheEffectiveSource_IsTheModule_OrModuleSlashSource()
    {
        Assert.Equal("app-excelimport", GraphSources.Effective("app-excelimport", null));
        Assert.Equal("app-excelimport/s1", GraphSources.Effective("app-excelimport", "s1"));
        Assert.True(GraphSources.BelongsTo("app-excelimport/s1", "app-excelimport"));
        Assert.True(GraphSources.BelongsTo("app-excelimport", "app-excelimport"));
        Assert.False(GraphSources.BelongsTo("app-excelimport2/s1", "app-excelimport"));
        Assert.False(GraphSources.BelongsTo("core-instance", "app-excelimport"));
    }

    [Fact]
    public void Headers_AreCloudEvents_AndATombstoneHasNoContentType()
    {
        var at = new DateTimeOffset(2026, 11, 10, 10, 30, 0, TimeSpan.FromHours(1));
        var headers = GraphHeaders.Create(GraphEventTypes.NodeUpserted, "core-event-router", "e1", at).ToDictionary();

        Assert.Equal("1.0", headers[GraphHeaders.SpecVersion]);
        Assert.Equal("NodeUpserted", GraphHeaders.TypeOf(headers));
        Assert.Equal("e1", GraphHeaders.IdOf(headers));
        Assert.Equal("core-event-router", GraphHeaders.SourceOf(headers));
        Assert.Equal("2026-11-10T09:30:00.000Z", headers[GraphHeaders.Time]);
        Assert.Equal(at, GraphHeaders.TimeOf(headers));
        Assert.Equal("application/json", headers[GraphHeaders.ContentType]);

        var tombstone = GraphHeaders.Create(GraphEventTypes.NodeDeleted, "core-event-router", tombstone: true).ToDictionary();
        Assert.False(tombstone.ContainsKey(GraphHeaders.ContentType));
        Assert.True(Guid.TryParse(GraphHeaders.IdOf(tombstone), out _));
    }

    [Fact]
    public void Topics_NameTheModuleAndTheUseCase()
    {
        Assert.Equal("ekkodale.gaeco.graph.inbox.app-excelimport", GraphTopics.Inbox("app-excelimport"));
        Assert.Equal("app-excelimport", GraphTopics.ModuleOfInbox("ekkodale.gaeco.graph.inbox.app-excelimport"));
        Assert.Null(GraphTopics.ModuleOfInbox("ekkodale.gaeco.app-excelimport.graph.changes"));
        Assert.Equal("ekkodale.gaeco.graph.public.3fa85f64-5717-4562-b3fc-2c963f66afa6.current", GraphTopics.Current(UseCase));
        Assert.True(GraphTopics.TryParseCurrent(GraphTopics.Current(UseCase), out var useCase));
        Assert.Equal(UseCase, useCase);
        Assert.False(GraphTopics.TryParseCurrent(GraphTopics.Inbox("uc1"), out _));
        Assert.False(GraphTopics.TryParseCurrent(null, out _));
        Assert.Equal("delete", GraphTopics.InboxConfigs["cleanup.policy"]);
        Assert.Equal("604800000", GraphTopics.InboxConfigs["retention.ms"]);
        Assert.Equal("compact", GraphTopics.StateConfigs["cleanup.policy"]);
        Assert.Equal("604800000", GraphTopics.StateConfigs["delete.retention.ms"]);
        Assert.Equal("3600000", GraphTopics.StateConfigs["segment.ms"]);
        Assert.Equal("3600000", GraphTopics.StateConfigs["max.compaction.lag.ms"]);
    }

    [Theory]
    [InlineData("ekkodale.gaeco.graph.public.uc1.current")]
    [InlineData("ekkodale.gaeco.graph.public.3FA85F64-5717-4562-B3FC-2C963F66AFA6.current")]
    [InlineData("ekkodale.gaeco.graph.public.3fa85f6457174562b3fc2c963f66afa6.current")]
    public void AStateTopicWhoseUseCaseIsNoGuidInItsWrittenForm_HasNoUseCase(string topic)
    {
        Assert.False(GraphTopics.TryParseCurrent(topic, out var useCase));
        Assert.Equal(Guid.Empty, useCase);
    }

    [Fact]
    public void ReadState_Tombstone_IsADeleteWithTheIdsOfTheKey_WhateverItsType()
    {
        var relation = GraphKeys.Relation("a", "https://w3id.org/bot#hasStorey", "b");

        Assert.Equal(new NodeStateDeleted { NodeId = "n1" }, GraphJson.ReadState(GraphKeys.Node("n1"), GraphEventTypes.NodeDeleted, null));
        Assert.Equal(new RelationStateDeleted { Subject = "a", Predicate = "https://w3id.org/bot#hasStorey", Object = "b" }, GraphJson.ReadState(relation, null, null));
        Assert.Equal(new BatchAppliedDeleted { BatchId = "b1" }, GraphJson.ReadState(GraphKeys.Batch("b1"), "Unknown", null));
        Assert.Equal(relation, GraphKeys.ForState(new RelationStateDeleted { Subject = "a", Predicate = "https://w3id.org/bot#hasStorey", Object = "b" }));
        Assert.Equal(GraphEventTypes.NodeDeleted, GraphEventTypes.Of(new NodeStateDeleted { NodeId = "n1" }));
    }

    [Fact]
    public void ReadState_Body_TakesAMissingIdFromTheKey_CaseInsensitive()
    {
        var node = Assert.IsType<NodeState>(GraphJson.ReadState(GraphKeys.Node("n1"), GraphEventTypes.NodeUpserted,
            """{"classification":"Room","Version":2,"Status":"Active","CausedBy":"b","Values":{"Name":null}}"""u8.ToArray()));
        Assert.Equal(("n1", "Room", 2L), (node.NodeId, node.Classification, node.Version));
        Assert.Null(node.Values["Name"]);

        var relation = Assert.IsType<RelationState>(GraphJson.ReadState(GraphKeys.Relation("a", "p", "b"), GraphEventTypes.RelationUpserted,
            """{"Subject":"a","Version":1,"CausedBy":"b"}"""u8.ToArray()));
        Assert.Equal(("a", "p", "b"), (relation.Subject, relation.Predicate, relation.Object));
    }

    [Fact]
    public void ReadState_UnknownType_IsNull_AndABrokenMessageThrows()
    {
        var body = """{"NodeId":"n1","Classification":"Room","Version":1,"Status":"Active","CausedBy":"b"}"""u8.ToArray();

        Assert.Null(GraphJson.ReadState(GraphKeys.Node("n1"), "NodeRenamed", body));
        Assert.Throws<FormatException>(() => GraphJson.ReadState(null, GraphEventTypes.NodeUpserted, body));
        Assert.Throws<FormatException>(() => GraphJson.ReadState("run/1", GraphEventTypes.NodeUpserted, body));
        Assert.Throws<FormatException>(() => GraphJson.ReadState(GraphKeys.Node("n2"), GraphEventTypes.NodeUpserted, body));
        Assert.Throws<FormatException>(() => GraphJson.ReadState(GraphKeys.Relation("n1", "p", "x"), GraphEventTypes.NodeUpserted, body));
        Assert.ThrowsAny<System.Text.Json.JsonException>(() => GraphJson.ReadState(GraphKeys.Node("n1"), GraphEventTypes.NodeUpserted, "not json"u8.ToArray()));
        Assert.ThrowsAny<System.Text.Json.JsonException>(() => GraphJson.ReadState(GraphKeys.Node("n1"), GraphEventTypes.NodeUpserted, "null"u8.ToArray()));
        // Required for writers: a missing property other than an id is still refused.
        Assert.ThrowsAny<System.Text.Json.JsonException>(() => GraphJson.ReadState(GraphKeys.Node("n1"), GraphEventTypes.NodeUpserted, """{"Version":1}"""u8.ToArray()));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("run/1")]
    [InlineData("node")]
    [InlineData("rel/a/p")]
    public void ReadState_TheTypeComesBeforeTheKey_ANewerContractVersionIsNull_WhateverItsKey(string? key)
    {
        var body = """{"RunId":"r1"}"""u8.ToArray();

        Assert.Null(GraphJson.ReadState(key, "RunStarted", body));
    }

    [Theory]
    [InlineData("run/1", "RunDeleted")]
    [InlineData("run/1", null)]
    [InlineData("node", GraphEventTypes.NodeDeleted)]
    [InlineData("rel/a/p", GraphEventTypes.RelationDeleted)]
    [InlineData("batch/b1/x", GraphEventTypes.BatchDeleted)]
    public void ReadState_ATombstoneWhoseKeyIsNoStateKey_IsNull(string key, string? eventType)
    {
        Assert.Null(GraphJson.ReadState(key, eventType, null));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    public void ReadState_ATombstoneWithoutKey_IsMalformed(string? key)
    {
        Assert.Throws<FormatException>(() => GraphJson.ReadState(key, GraphEventTypes.NodeDeleted, null));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData(GraphEventTypes.NodeDeleted)]
    [InlineData(GraphEventTypes.RelationDeleted)]
    [InlineData(GraphEventTypes.BatchDeleted)]
    [InlineData(GraphEventTypes.BatchCompleted)]
    public void ReadState_ABodyWithoutTypeOrUnderATypeWithoutStateBody_IsMalformed_WhateverItsKey(string? eventType)
    {
        var body = """{"NodeId":"n1","Classification":"Room","Version":1,"Status":"Active","CausedBy":"b"}"""u8.ToArray();

        Assert.Throws<FormatException>(() => GraphJson.ReadState(GraphKeys.Node("n1"), eventType, body));
        Assert.Throws<FormatException>(() => GraphJson.ReadState("run/1", eventType, body));
        Assert.Throws<FormatException>(() => GraphJson.ReadState(null, eventType, body));
    }

    [Theory]
    [InlineData("""{"Classification":"","Version":1,"Status":"Active","CausedBy":"b"}""")]
    [InlineData("""{"Classification":"Room","Version":1,"Status":"","CausedBy":"b"}""")]
    public void ReadState_ANodeWithAnEmptyClassificationOrStatus_IsRefused(string json)
    {
        Assert.Throws<FormatException>(() => GraphJson.ReadState(GraphKeys.Node("n1"), GraphEventTypes.NodeUpserted, Encoding.UTF8.GetBytes(json)));
    }

    [Fact]
    public void Json_KeepsTheTextOfTheBasicPlane_WritesOtherCharactersAsSurrogatePairs_AndReadsBoth()
    {
        var emoji = char.ConvertFromUtf32(0x1F600);
        // The JSON escape of the emoji: its UTF-16 surrogate pair.
        var escaped = string.Concat(emoji.Select(c => $"{Backslash}u{(int)c:X4}"));
        var text = $"Küche – Geschoß <1> & \"A\" {emoji}";
        var node = new NodeUpserted
        {
            UseCaseId = UseCase, NodeId = "n1", Classification = "Raum",
            Values = new Dictionary<string, string?> { ["Name"] = text },
        };

        var json = GraphJson.Serialize(node);

        Assert.Contains($"\"Küche – Geschoß <1> & \\\"A\\\" {escaped}\"", json, StringComparison.Ordinal);
        var read = Assert.IsType<NodeUpserted>(GraphJson.DeserializeInbox(GraphEventTypes.NodeUpserted, json));
        Assert.Equal(text, read.Values!["Name"]);
        // A writer that leaves the emoji unescaped writes the same value.
        var unescaped = Assert.IsType<NodeUpserted>(GraphJson.DeserializeInbox(GraphEventTypes.NodeUpserted, json.Replace(escaped, emoji, StringComparison.Ordinal)));
        Assert.Equal(text, unescaped.Values!["Name"]);
    }
}
