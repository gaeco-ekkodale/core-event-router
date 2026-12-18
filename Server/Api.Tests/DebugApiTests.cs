// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Gaeco.EventRouter.Api.Data;
using Gaeco.EventRouter.Api.Options;
using Gaeco.EventRouter.Api.Routing;
using Gaeco.Graph.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Npgsql;

namespace Gaeco.EventRouter.Api.Tests;

using static Gaeco.EventRouter.Api.Tests.TestGraph;

/// <summary>
/// Every endpoint of the debug API over HTTP, with the JSON the debug UI reads. With
/// <c>EVENTROUTER_API_SAMPLES</c> set to a folder, each response is also written there, named after the
/// client type it must match (<c>Client/src/api.ts</c>).
/// </summary>
public sealed class DebugApiTests(RouterApiFactory factory) : IClassFixture<RouterApiFactory>
{
    private static readonly string? Samples = Environment.GetEnvironmentVariable("EVENTROUTER_API_SAMPLES");

    // Names as written: the request is camelCase, the event body PascalCase like on the wire.
    private static readonly JsonSerializerOptions AsWritten = new();

    private HttpClient Client => _client ??= factory.CreateClient();
    private HttpClient? _client;

    // Each test works on nodes of its own; the database and graph are shared by the class.
    private static string Id(string name) => $"{name}-{Guid.NewGuid():N}"[..20];

    private async Task<JsonElement> Get(string path, string? sample = null)
    {
        var response = await Client.GetAsync($"/api/debug/{path}", TestContext.Current.CancellationToken);
        Assert.True(response.IsSuccessStatusCode, $"GET {path}: {(int)response.StatusCode} {await response.Content.ReadAsStringAsync()}");
        return await Read(response, sample);
    }

    private async Task<JsonElement> Read(HttpResponseMessage response, string? sample)
    {
        var text = await response.Content.ReadAsStringAsync(TestContext.Current.CancellationToken);
        if (sample is not null && Samples is not null)
        {
            Directory.CreateDirectory(Samples);
            await File.WriteAllTextAsync(Path.Combine(Samples, sample + ".json"), text, TestContext.Current.CancellationToken);
        }
        return JsonDocument.Parse(text).RootElement.Clone();
    }

    /// <summary>Sends an event as module <see cref="RouterProcessor.DebugModule"/>; <paramref name="source"/> is its sub-source.</summary>
    private async Task<JsonElement> Send(
        string eventType, object body, string? source = null, long? basedOn = null, string? batchId = null, string? sample = null)
    {
        var response = await Client.PostAsJsonAsync("/api/debug/send",
            new { useCase = UseCase, eventType, body, source, basedOn, batchId }, AsWritten, TestContext.Current.CancellationToken);
        Assert.True(response.IsSuccessStatusCode, $"send {eventType}: {(int)response.StatusCode} {await response.Content.ReadAsStringAsync()}");
        return await Read(response, sample);
    }

    private Task<JsonElement> Upsert(string id, string classification = Building, object? values = null, string? source = null, long? basedOn = null, string? batchId = null) =>
        Send(GraphEventTypes.NodeUpserted, new { NodeId = id, Classification = classification, Values = values ?? new { } }, source, basedOn, batchId);

    /// <summary>The effective source of what the debug UI sends with the sub-source.</summary>
    private static string Debug(string? source = null) => GraphSources.Effective(RouterProcessor.DebugModule, source);

    private async Task<HttpResponseMessage> Resolve(string id, string choice, string? value = null) =>
        await Client.PostAsJsonAsync($"/api/debug/conflicts/{id}/resolve", new { choice, value }, TestContext.Current.CancellationToken);

    private static string Text(JsonElement json, string name) => json.GetProperty(name).GetString()!;

    private static void Skip() => Assert.SkipWhen(RouterApiFactory.Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");

    // ── access ─────────────────────────────────────────────────────────────────

    [Fact]
    public async Task OnlyAdminsOfTheRoutersClient_GetIn()
    {
        Skip();
        var anonymous = factory.CreateClient();
        anonymous.DefaultRequestHeaders.Remove(RouterApiFactory.RoleHeader);
        Assert.Equal(HttpStatusCode.Unauthorized, (await anonymous.GetAsync("/api/debug/status", TestContext.Current.CancellationToken)).StatusCode);

        var user = factory.CreateClient();
        user.DefaultRequestHeaders.Remove(RouterApiFactory.RoleHeader);
        user.DefaultRequestHeaders.Add(RouterApiFactory.RoleHeader, "viewer");
        Assert.Equal(HttpStatusCode.Forbidden, (await user.GetAsync("/api/debug/status", TestContext.Current.CancellationToken)).StatusCode);

        Assert.Equal(HttpStatusCode.OK, (await Client.GetAsync("/api/debug/status", TestContext.Current.CancellationToken)).StatusCode);
    }

    [Fact]
    public async Task TheProgressHub_TakesAnyone_LikeThoseOfTheOtherServices()
    {
        Skip();
        var anonymous = factory.CreateClient();
        anonymous.DefaultRequestHeaders.Remove(RouterApiFactory.RoleHeader);
        var response = await anonymous.PostAsync("/hubs/progress/negotiate?negotiateVersion=1", null, TestContext.Current.CancellationToken);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
    }

    // ── status, flow, pick lists ───────────────────────────────────────────────

    [Fact]
    public void TheRoutersConnections_WaitTheSaveTimeout()
    {
        Skip();
        var database = factory.Services.GetRequiredService<NpgsqlDataSource>();
        var timeout = factory.Services.GetRequiredService<IOptions<RouterOptions>>().Value.SaveTimeout;

        Assert.Equal((int)timeout.TotalSeconds, new NpgsqlConnectionStringBuilder(database.ConnectionString).CommandTimeout);
    }

    [Fact]
    public async Task Status_ShowsPhaseProjectionsInboxesAndCounts()
    {
        Skip();
        await Upsert(Id("st"));
        var status = await Get("status", "Status");

        Assert.Equal(4, status.GetProperty("projections").GetArrayLength());
        var guideline = status.GetProperty("projections")[1];
        Assert.Equal("Guideline", Text(guideline, "name"));
        Assert.True(guideline.TryGetProperty("rebuilding", out _));
        var inbox = Assert.Single(status.GetProperty("inboxes").EnumerateArray());
        Assert.Equal((ExcelModule, 7L), (Text(inbox, "module"), inbox.GetProperty("end").GetInt64()));
        Assert.True(status.GetProperty("store").GetProperty("nodes").GetInt32() >= 1);
        Assert.Contains(status.GetProperty("counts").EnumerateArray(), c => Text(c, "module") == RouterProcessor.DebugModule && Text(c, "outcome") == "Accepted");
        foreach (var field in new[] { "batchesStaging", "batchesApplied", "batchesRejected", "conflictsOpen", "skippedUnknown", "skippedUnreadable" })
            Assert.Equal(JsonValueKind.Number, status.GetProperty(field).ValueKind);
        Assert.Equal(JsonValueKind.Array, status.GetProperty("useCasesDeleted").ValueKind);
    }

    [Fact]
    public async Task Flow_ShowsEveryGaecoTopicWithWriterAndReaders_MetadataOnly()
    {
        Skip();
        await Upsert(Id("fl"));
        await using (var scope = factory.Services.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<RouterDbContext>();
            db.UseCaseDeletions.Add(new UseCaseDeletion
            {
                UseCaseId = RouterApiFactory.FixedBroker.DeletedUseCase, Status = UseCaseDeletionStatus.Done, RequestedAt = DateTimeOffset.UtcNow,
            });
            await db.SaveChangesAsync(TestContext.Current.CancellationToken);
        }
        var flow = await Get("flow", "Flow");
        var topics = flow.GetProperty("topics").EnumerateArray().ToDictionary(t => Text(t, "topic"));

        var inbox = topics[GraphTopics.Inbox(ExcelModule)];
        Assert.Equal(("inbox", ExcelModule, false, "delete", 1, 7L), (Text(inbox, "kind"), Text(inbox, "writer"), inbox.GetProperty("own").GetBoolean(),
            Text(inbox, "cleanup"), inbox.GetProperty("partitions").GetInt32(), inbox.GetProperty("end").GetInt64()));
        Assert.Equal(JsonValueKind.Number, inbox.GetProperty("inbox").GetProperty("lag").ValueKind);

        var state = topics[GraphTopics.Current(UseCase)];
        Assert.Equal(("state", "core-event-router", true, "Bürogebäude Nord"), (Text(state, "kind"), Text(state, "writer"), state.GetProperty("own").GetBoolean(), Text(state, "useCaseName")));
        Assert.Contains(state.GetProperty("sent").GetProperty("origins").EnumerateArray(), o => Text(o, "from") == RouterProcessor.DebugModule);
        Assert.False(state.GetProperty("deleted").GetBoolean());
        // The topic of a deleted use case stays on the broker and is marked.
        Assert.True(topics[GraphTopics.Current(RouterApiFactory.FixedBroker.DeletedUseCase)].GetProperty("deleted").GetBoolean());
        Assert.False(inbox.GetProperty("deleted").GetBoolean());

        var package = topics["ekkodale.gaeco.core-guideline.public.guidelines"];
        Assert.Equal(("package", "core-guideline", 2, 15L), (Text(package, "kind"), Text(package, "writer"), package.GetProperty("partitions").GetInt32(), package.GetProperty("end").GetInt64()));
        Assert.Equal((JsonValueKind.Null, "No right to describe it."), (package.GetProperty("cleanup").ValueKind, Text(package, "cleanupError")));
        Assert.Equal("No right to describe it.", Text(topics["ekkodale.gaeco.app-secret.public.things"], "error"));
        // Metadata only: offsets and settings, no message of any topic.
        Assert.All(topics.Values, t => Assert.False(t.TryGetProperty("messages", out _)));

        var groups = flow.GetProperty("groups").EnumerateArray().ToDictionary(g => Text(g, "group"));
        var instance = groups["core-instance.graph-current"];
        Assert.Equal(("core-instance", false), (Text(instance, "app"), instance.GetProperty("own").GetBoolean()));
        var read = Assert.Single(instance.GetProperty("topics").EnumerateArray());
        Assert.Equal((40L, 2L), (read.GetProperty("committed").GetInt64(), read.GetProperty("lag").GetInt64()));
        Assert.True(groups["core-event-router.inbox"].GetProperty("own").GetBoolean());
        Assert.Equal(JsonValueKind.Null, groups["app-mapviewer.current"].GetProperty("topics")[0].GetProperty("committed").ValueKind);
        Assert.Equal("No right to describe it.", Text(groups["app-audit.all"], "error"));
        Assert.True(flow.GetProperty("sampling").GetProperty("samples").GetInt32() >= 1);
        // What the router waits for, by the group that reads the projection's topic.
        Assert.All(flow.GetProperty("router").GetProperty("waiting").EnumerateArray(), w =>
            Assert.Equal($"core-event-router.{Text(w, "projection")}", Text(w, "group")));
    }

    [Fact]
    public async Task PickLists_ListUseCasesClassificationsAndProperties()
    {
        Skip();
        var useCases = await Get("usecases", "UseCase[]");
        Assert.Equal(UseCase.ToString(), Text(useCases[0], "id"));
        Assert.Equal("Bürogebäude Nord", Text(useCases[0], "name"));

        var classifications = await Get($"classifications?useCase={UseCase}", "Classification[]");
        Assert.Equal(3, classifications.GetArrayLength());
        Assert.Contains(classifications.EnumerateArray(), c => Text(c, "identifier") == "Pfeiler" && !c.GetProperty("defined").GetBoolean());

        var properties = await Get($"properties?classification={Uri.EscapeDataString(Building)}", "string[]");
        Assert.Equal([Baujahr, Hoehe, Name], properties.EnumerateArray().Select(p => p.GetString()));
    }

    // ── send ───────────────────────────────────────────────────────────────────

    [Fact]
    public async Task Send_EverySingleType_ReturnsTheRecordedDecision()
    {
        Skip();
        var building = Id("b");
        var storey = Id("s");

        var created = await Upsert(building, values: new Dictionary<string, string> { [Name] = "RIVERSIDE" });
        Assert.Equal("accepted", Text(created, "result"));
        Assert.True(created.GetProperty("batch").GetProperty("single").GetBoolean());
        Assert.Equal(Text(created, "eventId"), Text(created.GetProperty("batch"), "batchId"));
        Assert.Equal((Debug(), building), (Text(created.GetProperty("batch"), "source"), Text(created.GetProperty("sent"), "NodeId")));
        Assert.False(created.GetProperty("sent").TryGetProperty("EventId", out _));
        Assert.Equal(JsonValueKind.Array, created.GetProperty("conflicts").ValueKind);

        Assert.Equal("ignored", Text(await Upsert(building, values: new Dictionary<string, string> { [Name] = "RIVERSIDE" }), "result"));
        await Upsert(storey, Storey);

        var related = await Send(GraphEventTypes.RelationUpserted, new { Subject = building, Predicate = HasStorey, Object = storey }, sample: "SendResult");
        Assert.Equal(("accepted", 1), (Text(related, "result"), related.GetProperty("batch").GetProperty("relations").GetInt32()));
        var withRelation = await Get($"nodes/{building}", "NodeDetail.related");
        Assert.Equal(storey, Text(Assert.Single(withRelation.GetProperty("relations").EnumerateArray()), "object"));
        Assert.Equal("accepted", Text(await Send(GraphEventTypes.RelationDeleted, new { Subject = building, Predicate = HasStorey, Object = storey }), "result"));

        Assert.Equal("accepted", Text(await Send(GraphEventTypes.NodeDeleted, new { NodeId = storey }), "result"));
        // No source knows the storey any more: it is deleted.
        Assert.Equal(HttpStatusCode.NotFound, (await Client.GetAsync($"/api/debug/nodes/{storey}", TestContext.Current.CancellationToken)).StatusCode);

        var unpaired = await Send(GraphEventTypes.BatchCompleted, new { });
        Assert.Equal("rejected", Text(unpaired, "result"));
        Assert.Contains("without a BatchId", unpaired.GetProperty("batch").GetProperty("reasons")[0].GetString());

        var invalid = await Upsert(building, values: new Dictionary<string, string> { ["Farbe"] = "rot" });
        Assert.Equal("rejected", Text(invalid, "result"));
        Assert.Contains("Farbe", invalid.GetProperty("batch").GetProperty("reasons")[0].GetString());
    }

    [Fact]
    public async Task Send_RefusesWhatIsNoInboxEvent()
    {
        Skip();
        var unknown = await Client.PostAsJsonAsync("/api/debug/send", new { useCase = UseCase, eventType = "NodeRestored", body = new { } }, TestContext.Current.CancellationToken);
        Assert.Equal(HttpStatusCode.BadRequest, unknown.StatusCode);
        var array = await Client.PostAsJsonAsync("/api/debug/send", new { useCase = UseCase, eventType = "NodeUpserted", body = new[] { 1 } }, TestContext.Current.CancellationToken);
        Assert.Equal(HttpStatusCode.BadRequest, array.StatusCode);
        var noUseCase = await Client.PostAsJsonAsync("/api/debug/send", new { useCase = "", eventType = "NodeUpserted", body = new { } }, TestContext.Current.CancellationToken);
        Assert.Equal(HttpStatusCode.BadRequest, noUseCase.StatusCode);
    }

    [Fact]
    public async Task TheBatchHelper_StagesTheBatch_ThenReplacesTheSourcesState()
    {
        Skip();
        var source = Id("helper");
        var first = Id("batch");
        var nodes = Enumerable.Range(1, 3).Select(i => $"{first}-{i}").ToList();
        foreach (var node in nodes)
            Assert.Equal("staging", Text(await Upsert(node, source: source, batchId: first), "result"));

        var completed = await Send(GraphEventTypes.BatchCompleted, new { }, source, batchId: first);
        Assert.Equal("accepted", Text(completed, "result"));
        var batch = completed.GetProperty("batch");
        Assert.Equal(("applied", 3L, "Snapshot", 3), (Text(batch, "status"), batch.GetProperty("staged").GetInt64(), Text(batch, "mode"), batch.GetProperty("nodes").GetInt32()));
        Assert.Equal(Debug(source), Text(batch, "source"));
        Assert.False(batch.GetProperty("single").GetBoolean());

        // The next snapshot of the source leaves the third node out: no other source knows it, it is deleted.
        var second = Id("batch");
        await Upsert(nodes[0], source: source, batchId: second);
        await Upsert(nodes[1], source: source, batchId: second);
        Assert.Equal("accepted", Text(await Send(GraphEventTypes.BatchCompleted, new { }, source, batchId: second), "result"));
        Assert.Equal(HttpStatusCode.NotFound, (await Client.GetAsync($"/api/debug/nodes/{nodes[2]}", TestContext.Current.CancellationToken)).StatusCode);
        Assert.Equal("Active", Text(await Get($"nodes/{nodes[0]}"), "status"));

        // An empty change batch does nothing, an empty snapshot removes the source.
        Assert.Equal("ignored", Text(await Send(GraphEventTypes.BatchCompleted, new { Mode = "Changes" }, source, batchId: Id("batch")), "result"));
        Assert.Equal("Active", Text(await Get($"nodes/{nodes[0]}"), "status"));
        Assert.Equal("accepted", Text(await Send(GraphEventTypes.BatchCompleted, new { }, source, batchId: Id("batch")), "result"));
        Assert.Equal(HttpStatusCode.NotFound, (await Client.GetAsync($"/api/debug/nodes/{nodes[0]}", TestContext.Current.CancellationToken)).StatusCode);
    }

    [Fact]
    public async Task ABatch_IsRejectedAndListed()
    {
        Skip();
        var staging = Id("batch");
        await Upsert(Id("x"), batchId: staging);

        var rejected = Id("batch");
        await Upsert(Id("x"), Secret, batchId: rejected);
        var reject = await Send(GraphEventTypes.BatchCompleted, new { }, batchId: rejected);
        Assert.Equal("rejected", Text(reject, "result"));
        Assert.Contains("may not write", reject.GetProperty("batch").GetProperty("reasons")[0].GetString());

        var batches = await Get($"batches?useCase={UseCase}&status=rejected", "Batch[]");
        Assert.Contains(batches.EnumerateArray(), b => Text(b, "batchId") == rejected);
        Assert.All(batches.EnumerateArray(), b => Assert.Equal("rejected", Text(b, "status")));
        var all = await Get("batches?take=1000", "Batch[].all");
        Assert.Contains(all.EnumerateArray(), b => Text(b, "batchId") == staging && Text(b, "status") == "staging");
    }

    [Fact]
    public async Task ABigBatch_IsAppliedAndListed()
    {
        Skip();
        const int count = 12_000;
        var runId = Id("big");
        var prefix = Id("n");
        var source = ExcelModule + "/" + Id("big");
        await factory.InLoopAsync(async (processor, token) =>
        {
            var offset = 0L;
            var events = Enumerable.Range(0, count)
                .Select(i => Stamp(TestGraph.Upsert($"{prefix}-{i}", values: Values((Name, $"B{i}"))), source, batchId: runId))
                .Append(Stamp(Completed(runId), source))
                .Select(e => new InboxMessage(ExcelModule, GraphTopics.Inbox(ExcelModule), 1, offset++, GraphKeys.ForInbox(ExcelModule, e), GraphJson.Serialize(e),
                    GraphHeaders.Create(TypeOf(e), "app-test", Guid.NewGuid().ToString()).ToDictionary(StringComparer.Ordinal)))
                .ToList();
            foreach (var chunk in events.Chunk(5000))
                await processor.ProcessMessagesAsync(chunk, token);
            return await processor.ProcessReadyBatchesAsync(token);
        });

        var batches = await Get($"batches?useCase={UseCase}&status=applied&take=1000");
        var batch = batches.EnumerateArray().Single(b => Text(b, "batchId") == runId);
        Assert.Equal((ExcelModule, count, (long)count), (Text(batch, "module"), batch.GetProperty("nodes").GetInt32(), batch.GetProperty("staged").GetInt64()));

        var found = await Get($"nodes?useCase={UseCase}&search={prefix}-11999", "RoutedNode[]");
        Assert.Equal("Active", Text(Assert.Single(found.EnumerateArray()), "status"));
        var decisions = await Get($"decisions?module={ExcelModule}&outcome=Accepted", "Decision[]");
        Assert.Contains(decisions.EnumerateArray(), d => Text(d, "key") == runId && d.GetProperty("events").GetInt64() == count);
    }

    // ── nodes ──────────────────────────────────────────────────────────────────

    [Fact]
    public async Task Nodes_AreFoundAndShownWithTheirProvenance()
    {
        Skip();
        var id = Id("nd");
        await Upsert(id, values: new Dictionary<string, string> { [Name] = "Turm", [Hoehe] = "12" });

        var found = await Get($"nodes?search=Turm&useCase={UseCase}");
        var hit = found.EnumerateArray().Single(n => Text(n, "id") == id);
        Assert.Equal((Building, "Active", 1L), (Text(hit, "classificationIdentifier"), Text(hit, "status"), hit.GetProperty("version").GetInt64()));

        var node = await Get($"nodes/{id}", "NodeDetail");
        Assert.Equal(("Active", JsonValueKind.Null), (Text(node, "status"), node.GetProperty("archived").ValueKind));
        Assert.Equal(Debug(), Text(Assert.Single(node.GetProperty("existence").EnumerateArray()), "source"));
        var hoehe = node.GetProperty("properties").EnumerateArray().Single(p => Text(p, "name") == Hoehe);
        Assert.Equal(("12", true, Debug()), (Text(hoehe, "value"), hoehe.GetProperty("hasValue").GetBoolean(), Text(hoehe.GetProperty("setBy"), "source")));
        Assert.Single(hoehe.GetProperty("contributions").EnumerateArray());

        Assert.Equal(HttpStatusCode.NotFound, (await Client.GetAsync("/api/debug/nodes/nope", TestContext.Current.CancellationToken)).StatusCode);
    }

    // ── conflicts ──────────────────────────────────────────────────────────────

    [Fact]
    public async Task Conflicts_OfEveryKind_AreListedFilteredAndResolved()
    {
        Skip();
        var b = Id("cb");
        var s = Id("cs");
        var excel = Id("c");
        await Upsert(b, values: new Dictionary<string, string> { [Name] = "A", [Hoehe] = "12" }, source: excel);
        await Upsert(s, Storey, source: excel);
        // A change based on version 1: Hoehe 14 (now version 2).
        await Upsert(b, values: new Dictionary<string, string> { [Hoehe] = "14" }, source: Instance, basedOn: 1);
        // The import against it: a source conflict on Hoehe.
        var import = await Send(GraphEventTypes.NodeUpserted, new { NodeId = b, Classification = Building, Values = new Dictionary<string, string> { [Name] = "A", [Hoehe] = "13" } },
            excel, sample: "SendResult.conflict");
        Assert.Equal("conflict", Text(import, "result"));
        var value = Assert.Single(import.GetProperty("conflicts").EnumerateArray());
        Assert.Equal(("value", Hoehe, "open"), (Text(value, "kind"), Text(value, "property"), Text(value, "status")));
        // A stale archive and a stale relation change.
        Assert.Equal("conflict", Text(await Send(GraphEventTypes.NodeUpserted, new { NodeId = b, Classification = Building, Status = "Archived" }, Instance, basedOn: 1), "result"));
        await Send(GraphEventTypes.RelationUpserted, new { Subject = b, Predicate = HasStorey, Object = s }, excel);
        var relation = await Send(GraphEventTypes.RelationDeleted, new { Subject = b, Predicate = HasStorey, Object = s }, excel, basedOn: 1);
        Assert.Equal("conflict", Text(relation, "result"));
        Assert.Equal((HasStorey, s), (Text(relation.GetProperty("conflicts")[0], "predicate"), Text(relation.GetProperty("conflicts")[0], "object")));

        var open = (await Get($"conflicts?useCase={UseCase}&status=open", "Conflict[]")).EnumerateArray().Where(c => Text(c, "node") == b).ToList();
        Assert.Equal(["archive", "relation", "value"], open.Select(c => Text(c, "kind")).Order());
        Assert.All(await GetList($"conflicts?kind=archive"), c => Assert.Equal("archive", Text(c, "kind")));
        var detail = await Get($"nodes/{b}", "NodeDetail.conflicts");
        Assert.Equal(3, detail.GetProperty("conflicts").GetArrayLength());

        var valueId = Text(open.Single(c => Text(c, "kind") == "value"), "id");
        var archiveId = Text(open.Single(c => Text(c, "kind") == "archive"), "id");
        var relationId = Text(open.Single(c => Text(c, "kind") == "relation"), "id");

        Assert.Equal(HttpStatusCode.BadRequest, (await Resolve(valueId, "maybe")).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await Resolve(valueId, "value")).StatusCode);
        Assert.Equal(HttpStatusCode.Conflict, (await Resolve(archiveId, "value", "x")).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await Resolve("c-999999", "current")).StatusCode);

        var resolved = await Read(await Resolve(valueId, "value", "15"), null);
        // The admin's sub (RouterApiFactory) decides.
        Assert.Equal(("resolved", "sub-test", "Test Admin", "15"), (Text(resolved, "status"), Text(resolved, "closedBy"), Text(resolved, "closedByName"), Text(resolved, "resolvedValue")));
        Assert.Equal(HttpStatusCode.Conflict, (await Resolve(valueId, "current")).StatusCode);

        Assert.Equal("resolved", Text(await Read(await Resolve(relationId, "current"), null), "status"));
        Assert.Equal("resolved", Text(await Read(await Resolve(archiveId, "other"), null), "status"));
        var archived = await Get($"nodes/{b}", "NodeDetail.archived");
        Assert.Equal(("Archived", "Manual", Debug(Instance)), (Text(archived, "status"), Text(archived.GetProperty("archived"), "cause"), Text(archived.GetProperty("archived"), "by")));
        Assert.Equal("15", Text(archived.GetProperty("properties").EnumerateArray().Single(p => Text(p, "name") == Hoehe), "value"));
        Assert.DoesNotContain((await GetList($"conflicts?useCase={UseCase}&status=open")), c => Text(c, "node") == b);
    }

    private async Task<List<JsonElement>> GetList(string path) => (await Get(path)).EnumerateArray().ToList();
}
