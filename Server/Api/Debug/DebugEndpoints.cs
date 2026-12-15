// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Security.Claims;
using System.Text.Json;
using System.Text.Json.Nodes;
using Gaeco.EventRouter.Api.Batches;
using Gaeco.EventRouter.Api.Data;
using Gaeco.EventRouter.Api.Graph;
using Gaeco.EventRouter.Api.Kafka;
using Gaeco.EventRouter.Api.Options;
using Gaeco.EventRouter.Api.Routing;
using Gaeco.Access.Projection;
using Gaeco.Graph.Contracts;
using Gaeco.Guideline.Projection;
using Gaeco.Ontology.Projection;
using Gaeco.UseCase.Projection;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Options;
using Npgsql;

namespace Gaeco.EventRouter.Api.Debug;

/// <summary>
/// The API of the debug plugin: what the router decided, where its messages go, its batches, conflicts
/// and nodes, and a way to send a change. Admins of the router's client only.
/// </summary>
public static class DebugEndpoints
{
    /// <summary>
    /// An inbox event from the debug UI, processed directly as if it had arrived in the inbox of module
    /// <see cref="RouterProcessor.DebugModule"/>. <see cref="Body"/> holds the fields of the event type
    /// in the wire format; the common fields come from the request unless the body has them. With
    /// <see cref="BatchId"/> the event belongs to that batch. <see cref="EventId"/> is its <c>ce_id</c>,
    /// a new one if omitted.
    /// </summary>
    public sealed record SendRequest(
        string UseCase,
        string EventType,
        JsonElement? Body,
        string? Source,
        long? BasedOn,
        string? BatchId,
        string? Actor,
        string? EventId = null);

    /// <summary>How to decide a conflict: <c>current</c>, <c>other</c> or <c>value</c> (with <see cref="Value"/>).</summary>
    public sealed record ResolveRequest(string Choice, string? Value);

    // The overview polls every few seconds.
    private static readonly TimeSpan BrokerCache = TimeSpan.FromSeconds(3);
    private static readonly TimeSpan WorkTimeout = TimeSpan.FromSeconds(30);

    public static void MapDebugApi(this WebApplication app)
    {
        var api = app.MapGroup("/api/debug").RequireAuthorization(AdminAuthorization.Admin);
        // The routing loop runs queued work between batches; while it waits for the projections it runs none.
        api.AddEndpointFilter(async (context, next) =>
        {
            try
            {
                return await next(context);
            }
            catch (TimeoutException exception)
            {
                return Results.Problem(exception.Message, statusCode: StatusCodes.Status503ServiceUnavailable);
            }
        });

        api.MapGet("/status", async (
            RouterActivity activity, RouterDbContext db, IBrokerView broker, IMemoryCache cache,
            IUseCaseProjectionProgress useCases, IGuidelineProjectionProgress guidelines, IAccessProjectionProgress access,
            IOntologyProjectionProgress ontologies, CancellationToken ct) =>
        {
            var conflictsOpen = await db.Conflicts.AsNoTracking().CountAsync(c => c.Status == ConflictStatus.Open, ct);
            var checkpoints = await db.InboxCheckpoints.AsNoTracking().ToListAsync(ct);
            var ends = await EndsAsync(broker, cache);
            var batches = await db.Batches.AsNoTracking()
                .Where(b => !b.Single)
                .GroupBy(b => b.Status)
                .Select(g => new { Status = g.Key, Count = g.Count() })
                .ToDictionaryAsync(g => g.Status, g => g.Count, ct);
            var deleted = await db.UseCaseDeletions.AsNoTracking()
                .OrderByDescending(d => d.Id)
                .Take(20)
                .ToListAsync(ct);
            var (nodes, relations) = await StoreCountsAsync(db, ct);

            return new
            {
                phase = activity.Phase.ToString(),
                detail = activity.PhaseDetail,
                lastBatchAt = activity.LastBatchAt,
                lastError = activity.LastError,
                projections = new[]
                {
                    Projection("UseCase", useCases.Current.CaughtUp, useCases.Current.Pending, useCases.Current.Topics.Values.Sum(t => t.Position), useCases.Current.Rebuilding),
                    Projection("Guideline", guidelines.Current.CaughtUp, guidelines.Current.Pending, guidelines.Current.Topics.Values.Sum(t => t.Position), guidelines.Current.Rebuilding),
                    Projection("Ontology", ontologies.Current.CaughtUp, ontologies.Current.Pending, ontologies.Current.Topics.Values.Sum(t => t.Position), ontologies.Current.Rebuilding),
                    Projection("Access", access.Current.CaughtUp, access.Current.Pending, access.Current.Topics.Values.Sum(t => t.Position), access.Current.Rebuilding),
                },
                inboxes = ends.Where(e => GraphTopics.ModuleOfInbox(e.Topic) is not null).OrderBy(e => e.Topic).Select(e =>
                {
                    var read = checkpoints.FirstOrDefault(c => c.Topic == e.Topic && c.Partition == e.Partition)?.NextOffset ?? 0;
                    return new { module = GraphTopics.ModuleOfInbox(e.Topic), topic = e.Topic, partition = e.Partition, end = e.End, read, lag = e.End - read };
                }),
                counts = activity.Counts().Select(c => new { module = c.Module, outcome = c.Outcome.ToString(), count = c.Count }),
                store = new { nodes, relations, deactivatedClassifications = 0 },
                batchesStaging = batches.GetValueOrDefault(BatchStatus.Staging),
                batchesApplied = batches.GetValueOrDefault(BatchStatus.Applied),
                batchesRejected = batches.GetValueOrDefault(BatchStatus.Rejected),
                conflictsOpen,
                skippedUnknown = activity.SkippedUnknown,
                skippedUnreadable = activity.SkippedUnreadable,
                useCasesDeleted = deleted.Select(d => new
                {
                    useCase = d.UseCaseId,
                    status = d.Status,
                    requestedAt = d.RequestedAt,
                    doneAt = d.DoneAt,
                    nodes = d.Nodes,
                    relations = d.Relations,
                    conflicts = d.Conflicts,
                    batches = d.Batches,
                    rejectedBatches = d.RejectedBatches,
                    tombstones = d.Tombstones,
                    topicDeleted = d.TopicDeleted,
                }),
            };
        });

        // Every gaeco topic with its writer and readers. Metadata only: no message of another module.
        api.MapGet("/flow", async (
            RouterActivity activity, RouterDbContext db, TopicWatch watch, StateTopicRights stateRights,
            IDebugCatalog catalog, IUseCaseProjectionProgress useCases, IGuidelineProjectionProgress guidelines,
            IAccessProjectionProgress access, IOntologyProjectionProgress ontologies, IOptions<KafkaOptions> kafka, CancellationToken ct) =>
        {
            var view = await watch.CurrentAsync(ct);
            var checkpoints = await db.InboxCheckpoints.AsNoTracking().ToListAsync(ct);
            var names = (await catalog.UseCasesAsync(ct)).ToDictionary(u => u.Id, u => u.Name);
            // Deleted: a deletion was recorded, and the use case did not come back. Its topic stays on the broker.
            var deleted = (await db.UseCaseDeletions.AsNoTracking().Select(d => d.UseCaseId).Distinct().ToListAsync(ct))
                .Where(id => !names.ContainsKey(id))
                .ToHashSet();
            var counts = activity.Counts();
            var sent = activity.Outputs();
            var flows = activity.Flows();
            var (nodes, relations) = await StoreCountsAsync(db, ct);
            var router = kafka.Value.ClientIdOrDefault;
            var ownGroup = kafka.Value.ClientId + ".";

            var topics = view.Topics.Select(t =>
            {
                var topic = t.Topic.Topic;
                var inbox = GraphTopics.ModuleOfInbox(topic);
                Guid? useCase = GraphTopics.TryParseCurrent(topic, out var id) ? id : null;
                var output = RouterActivity.OutputOf(topic);
                var read = checkpoints.Where(c => c.Topic == topic).Sum(c => c.NextOffset);
                var (_, inboxRate, inboxLast) = inbox is null ? default : activity.Source(inbox);
                var (count, perSecond, lastAt) = sent.GetValueOrDefault(output);
                return new
                {
                    topic,
                    kind = t.Kind,
                    writer = t.Writer,
                    own = t.Writer == router,
                    useCase,
                    useCaseName = useCase is { } named ? names.GetValueOrDefault(named) : null,
                    deleted = useCase is { } gone && deleted.Contains(gone),
                    partitions = t.Topic.Partitions,
                    end = t.Topic.End,
                    writeRate = t.WriteRate,
                    cleanup = t.Topic.Cleanup,
                    cleanupError = t.Topic.CleanupError,
                    error = t.Topic.Error,
                    // What the router made of the inbox, from its own database and memory.
                    inbox = inbox is null ? null : new
                    {
                        read,
                        lag = Math.Max(0, (t.Topic.End ?? 0) - read),
                        perSecond = inboxRate,
                        lastAt = inboxLast,
                        outcomes = Enum.GetValues<DecisionOutcome>().ToDictionary(
                            o => o.ToString(),
                            o => counts.Where(c => c.Module == inbox && c.Outcome == o).Sum(c => c.Count)),
                    },
                    // What the router sent to its state topic since its start, by the module that caused it.
                    sent = useCase is null ? null : new
                    {
                        count,
                        perSecond,
                        lastAt,
                        origins = flows.Where(f => f.To == output).Select(f => new { from = f.From, count = f.Count, perSecond = f.PerSecond }),
                    },
                };
            }).ToList();

            var rights = await stateRights.OfAsync(view.Groups, ct);
            var groups = view.Groups.Select(g =>
            {
                var own = g.Group.Group.StartsWith(ownGroup, StringComparison.Ordinal);
                return (g, own, reads: StateTopicRights.Readable(g, own, rights));
            })
            // A group whose every read was withdrawn reads nothing any more.
            .Where(x => x.reads.Count > 0 || x.g.Reads.Count == 0)
            .Select(x => new
            {
                group = x.g.Group.Group,
                app = x.g.App,
                own = x.own,
                state = x.g.Group.State,
                members = x.g.Group.Members,
                clientIds = x.g.Group.ClientIds,
                error = x.g.Group.Error,
                topics = x.reads.Select(r => new
                {
                    topic = r.Topic,
                    committed = r.Committed,
                    lag = r.Lag,
                    readRate = r.ReadRate,
                    catchUpSeconds = r.CatchUpSeconds,
                }),
            }).ToList();

            return new
            {
                at = view.Latest.At,
                sampling = new
                {
                    samples = view.Samples,
                    seconds = view.Seconds,
                    intervalSeconds = TopicWatch.Interval.TotalSeconds,
                    windowSeconds = TopicWatch.Window.TotalSeconds,
                },
                router = new
                {
                    module = router,
                    phase = activity.Phase.ToString(),
                    detail = activity.PhaseDetail,
                    perSecond = activity.EventsPerSecond(),
                    lastBatch = activity.LastBatchAt is null ? null : new { claims = activity.LastBatchEvents, ms = activity.LastBatchMs, at = activity.LastBatchAt },
                    store = new { nodes, relations, deactivatedClassifications = 0 },
                    waiting = Waiting(kafka.Value, useCases, guidelines, access, ontologies),
                },
                topics,
                groups,
                topicsError = view.Latest.TopicsError,
                groupsError = view.Latest.GroupsError,
            };
        });

        api.MapGet("/decisions", (RouterActivity activity, string? module, string? outcome, string? search, int? limit) =>
            activity.Recent(
                string.IsNullOrWhiteSpace(module) ? null : module,
                Enum.TryParse<DecisionOutcome>(outcome, ignoreCase: true, out var parsed) ? parsed : null,
                search,
                Math.Clamp(limit ?? 200, 1, 2000)));

        api.MapGet("/batches", async (RouterDbContext db, string? useCase, string? status, int? take, CancellationToken ct) =>
        {
            var query = db.Batches.AsNoTracking();
            if (!string.IsNullOrWhiteSpace(useCase))
            {
                // A use case that is no GUID is none the router knows.
                if (!Guid.TryParse(useCase, out var id))
                    return [];
                query = query.Where(b => b.UseCaseId == id);
            }
            if (!string.IsNullOrWhiteSpace(status))
                query = query.Where(b => b.Status == status);
            var batches = await query
                .OrderByDescending(b => b.StartedAt)
                .Take(Math.Clamp(take ?? 100, 1, 1000))
                .ToListAsync(ct);
            return batches.Select(BatchJson);
        });

        api.MapGet("/conflicts", async (RouterDbContext db, string? useCase, string? status, string? kind, int? take, CancellationToken ct) =>
        {
            var query = db.Conflicts.AsNoTracking();
            if (!string.IsNullOrWhiteSpace(useCase))
            {
                if (!Guid.TryParse(useCase, out var id))
                    return [];
                query = query.Where(c => c.UseCaseId == id);
            }
            if (!string.IsNullOrWhiteSpace(status))
                query = query.Where(c => c.Status == status);
            if (!string.IsNullOrWhiteSpace(kind))
                query = query.Where(c => c.Kind == kind);
            var bodies = await query
                .OrderByDescending(c => c.CreatedAt)
                .ThenByDescending(c => c.Seq)
                .Take(Math.Clamp(take ?? 200, 1, 5000))
                .Select(c => c.Body)
                .ToListAsync(ct);
            return bodies.Select(ConflictJson.Deserialize).OfType<Conflict>().ToList();
        });

        // The admin decides as a change of the router, under their own actor.
        api.MapPost("/conflicts/{id}/resolve", async (string id, ResolveRequest request, ClaimsPrincipal user, RouterWork work, RouterDbContext db, CancellationToken ct) =>
        {
            if (request.Choice is not ("current" or "other" or "value"))
                return Results.BadRequest($"Unknown choice {request.Choice}; expected current, other or value.");
            if (request.Choice == "value" && request.Value is null)
                return Results.BadRequest("The choice value needs a value.");

            var reasons = await work.RunAsync((processor, token) => processor.ResolveAsync(id, request.Choice, request.Value, AdminAuthorization.ActorOf(user), AdminAuthorization.NameOf(user), token), WorkTimeout, ct);
            var body = await db.Conflicts.AsNoTracking().Where(c => c.Id == id).Select(c => c.Body).FirstOrDefaultAsync(ct);
            if (body is null)
                return Results.NotFound($"Conflict {id} does not exist.");
            if (reasons.Count > 0)
                return Results.Conflict(string.Join(" ", reasons));
            return Results.Ok(ConflictJson.Deserialize(body));
        });

        // The graph lives in the database; the router holds only what a step works on.
        api.MapGet("/nodes", async (NpgsqlDataSource database, string? useCase, string? classification, string? search, int? limit, CancellationToken ct) =>
        {
            Guid? through = null;
            if (!string.IsNullOrWhiteSpace(useCase))
            {
                if (!Guid.TryParse(useCase, out var id))
                    return [];
                through = id;
            }
            await using var connection = await database.OpenConnectionAsync(ct);
            var view = new GraphStore();
            var found = await GraphPersistence.FindNodesAsync(connection, view, through, classification, search, Math.Clamp(limit ?? 50, 1, 500), ct);
            await GraphPersistence.LoadRelationsAtAsync(connection, view, found.Select(n => n.Id).ToList(), ct);
            return found
                .Select(n => new
                {
                    id = n.Id,
                    useCaseId = DeliveredThrough(n),
                    classificationIdentifier = n.Classification,
                    propertiesJson = JsonSerializer.Serialize(n.Properties.Where(p => p.Value.HasValue).ToDictionary(p => p.Key, p => p.Value.Value)),
                    updatedAt = n.UpdatedAt,
                    version = n.Version,
                    status = n.Status,
                    relations = view.RelationsAt(n.Id).Count(r => r.Exists),
                })
                .ToList();
        });

        api.MapGet("/nodes/{id}", async (NpgsqlDataSource database, RouterDbContext db, string id, CancellationToken ct) =>
        {
            var conflicts = (await db.Conflicts.AsNoTracking()
                    .Where(c => c.NodeId == id)
                    .OrderByDescending(c => c.CreatedAt)
                    .ThenByDescending(c => c.Seq)
                    .Select(c => c.Body)
                    .ToListAsync(ct))
                .Select(ConflictJson.Deserialize)
                .OfType<Conflict>()
                .ToList();
            await using var connection = await database.OpenConnectionAsync(ct);
            var view = new GraphStore();
            await GraphPersistence.EnsureNodesAsync(connection, view, [id], ct);
            if (view.Node(id) is not { } node)
                return Results.NotFound($"Node {id} does not exist.");
            await GraphPersistence.LoadRelationsAtAsync(connection, view, [node.Id], ct);
            return Results.Ok(new
            {
                id = node.Id,
                useCase = DeliveredThrough(node),
                classification = node.Classification,
                version = node.Version,
                status = node.Status,
                archived = node.Archived is { } archived ? new { by = archived.By, at = archived.At, cause = archived.Cause } : null,
                existence = node.Existence.OrderBy(e => e.Value).Select(e => new { source = e.Key, since = e.Value }),
                properties = node.Properties.OrderBy(p => p.Key, StringComparer.Ordinal).Select(p => new
                {
                    name = p.Key,
                    value = p.Value.HasValue ? p.Value.Value : null,
                    hasValue = p.Value.HasValue,
                    lastChangedVersion = p.Value.LastChangedVersion,
                    setBy = p.Value.SetBy is { } setter ? new { source = setter.Source, actor = setter.Actor, at = setter.At } : null,
                    contributions = p.Value.Contributions
                        .OrderByDescending(c => c.Value.Version)
                        .Select(c => new { source = c.Key, value = c.Value.Value, version = c.Value.Version, at = c.Value.At, actor = c.Value.Actor }),
                }).ToList(),
                relations = view.RelationsAt(node.Id)
                    .Where(r => r.Exists)
                    .Select(r => new
                    {
                        subject = r.Key.Subject,
                        predicate = r.Key.Predicate,
                        @object = r.Key.Object,
                        sources = r.Sources.Order(StringComparer.Ordinal).ToList(),
                        version = r.Version,
                    })
                    .ToList(),
                conflicts,
            });
        });

        api.MapGet("/usecases", async (IDebugCatalog catalog, CancellationToken ct) =>
            (await catalog.UseCasesAsync(ct)).Select(u => new { id = u.Id, name = u.Name }));

        api.MapGet("/classifications", async (IDebugCatalog catalog, Guid useCase, CancellationToken ct) =>
            (await catalog.ClassificationsAsync(useCase, ct)).Select(c => new { identifier = c.Identifier, name = c.Name, defined = c.Defined }));

        // The keys a value is stored under, as the router checks them.
        api.MapGet("/properties", async (IDebugCatalog catalog, string classification, CancellationToken ct) =>
            await catalog.PropertiesAsync(classification, ct));

        api.MapPost("/send", async (SendRequest request, RouterWork work, RouterDbContext db, CancellationToken ct) =>
        {
            if (!GraphEventTypes.IsInbox(request.EventType))
                return Results.BadRequest($"{request.EventType} is no inbox event type.");
            if (string.IsNullOrWhiteSpace(request.UseCase))
                return Results.BadRequest("A use case is needed.");
            if (request.Body is { ValueKind: not (JsonValueKind.Object or JsonValueKind.Null or JsonValueKind.Undefined) })
                return Results.BadRequest("The body is a JSON object.");

            var body = request.Body is { ValueKind: JsonValueKind.Object } element ? JsonNode.Parse(element.GetRawText())!.AsObject() : [];
            Default(body, "UseCaseId", request.UseCase);
            if (!string.IsNullOrWhiteSpace(request.Source))
                Default(body, "Source", request.Source);
            Default(body, "Actor", string.IsNullOrWhiteSpace(request.Actor) ? RouterProcessor.DebugActor : request.Actor);
            if (!string.IsNullOrWhiteSpace(request.BatchId))
                Default(body, "BatchId", request.BatchId);
            if (request.BasedOn is { } basedOn)
                Default(body, "BasedOn", basedOn);

            var eventId = string.IsNullOrWhiteSpace(request.EventId) ? Guid.NewGuid().ToString() : request.EventId;
            var batchId = Text(body, "BatchId");
            var key = Text(body, "Source") ?? RouterProcessor.DebugModule;
            var sent = body.ToJsonString();
            var headers = GraphHeaders.Create(request.EventType, RouterProcessor.DebugActor, eventId).ToDictionary(StringComparer.Ordinal);
            var message = new InboxMessage(RouterProcessor.DebugModule, null, 0, 0, key, sent, headers);

            await work.RunAsync(async (processor, token) =>
            {
                await processor.ProcessMessagesAsync([message], token);
                await processor.ProcessReadyBatchesAsync(token);
                return true;
            }, WorkTimeout, ct);

            // The decision as the router recorded it: the batch row (a single change has one under its event id).
            var unitId = batchId ?? eventId;
            var batch = await db.Batches.AsNoTracking()
                .FirstOrDefaultAsync(b => b.Module == RouterProcessor.DebugModule && b.BatchId == unitId, ct);
            var conflicts = (await db.Conflicts.AsNoTracking()
                    .Where(c => c.CausedBy == unitId)
                    .OrderBy(c => c.Seq)
                    .Select(c => c.Body)
                    .ToListAsync(ct))
                .Select(ConflictJson.Deserialize)
                .OfType<Conflict>()
                .ToList();

            return Results.Ok(new
            {
                eventId,
                batchId,
                module = RouterProcessor.DebugModule,
                eventType = request.EventType,
                sent = JsonDocument.Parse(sent).RootElement,
                result = batch is null ? null : ResultOf(batch),
                batch = batch is null ? null : BatchJson(batch),
                conflicts,
            });
        });
    }

    /// <summary>End offsets of the inboxes and outputs, briefly cached; empty when the broker fails.</summary>
    private static async Task<IReadOnlyList<(string Topic, int Partition, long End)>> EndsAsync(IBrokerView broker, IMemoryCache cache) =>
        await cache.GetOrCreateAsync("ends", async entry =>
        {
            entry.AbsoluteExpirationRelativeToNow = BrokerCache;
            try
            {
                return await broker.EndsAsync();
            }
            catch (Exception)
            {
                return [];
            }
        }) ?? [];

    /// <summary>A batch row as the debug API shows it.</summary>
    private static object BatchJson(BatchRecord r) => new
    {
        batchId = r.BatchId,
        module = r.Module,
        source = r.Source,
        useCase = r.UseCaseId,
        actor = r.Actor,
        status = r.Status,
        mode = r.Mode,
        staged = r.Staged,
        startedAt = r.StartedAt,
        lastEventAt = r.LastEventAt,
        closedAt = r.ClosedAt,
        nodes = r.Nodes,
        relations = r.Relations,
        conflicts = r.Conflicts,
        reasons = JsonSerializer.Deserialize<string[]>(r.Reasons) ?? [],
        single = r.Single,
    };

    /// <summary>What a batch row says became of it: staging, rejected, conflict, ignored or accepted.</summary>
    private static string ResultOf(BatchRecord r) => r.Status switch
    {
        BatchStatus.Applied when r.Conflicts > 0 => "conflict",
        BatchStatus.Applied when r.Nodes == 0 && r.Relations == 0 => "ignored",
        BatchStatus.Applied => "accepted",
        _ => r.Status,
    };

    /// <summary>
    /// The use case a node came through: of its sources the first in order of their ids; empty when no
    /// source asserts it any more. The graph is shared; this only says where the node came from.
    /// </summary>
    private static string DeliveredThrough(GraphNode node) =>
        node.Provenance.OrderBy(p => p.Key, StringComparer.Ordinal).Select(p => p.Value.ToString()).FirstOrDefault() ?? string.Empty;

    /// <summary>
    /// The projections the router waits for, as <see cref="ProjectionRules.IsReady"/> checks them: behind
    /// or rebuilding. With the router's group that reads the projection's topic.
    /// </summary>
    private static List<object> Waiting(
        KafkaOptions kafka, IUseCaseProjectionProgress useCases, IGuidelineProjectionProgress guidelines, IAccessProjectionProgress access,
        IOntologyProjectionProgress ontologies)
    {
        var waiting = new List<object>();
        void Add(string projection, bool caughtUp, bool rebuilding, long pending)
        {
            if (rebuilding || !caughtUp)
                waiting.Add(new { projection, group = kafka.ConsumerGroup(projection), rebuilding, pending });
        }

        Add("usecase", useCases.Current.CaughtUp, useCases.Current.Rebuilding, useCases.Current.Pending);
        Add("guideline", guidelines.Current.CaughtUp, guidelines.Current.Rebuilding, guidelines.Current.Pending);
        Add("ontology", ontologies.Current.CaughtUp, ontologies.Current.Rebuilding, ontologies.Current.Pending);
        Add("access", access.Current.CaughtUp, access.Current.Rebuilding, access.Current.Pending);
        return waiting;
    }

    /// <param name="applied">The projection's read positions as saved with its data, summed over its topics.</param>
    private static object Projection(string name, bool caughtUp, long pending, long applied, bool rebuilding) =>
        new { name, caughtUp, pending, applied, rebuilding };

    /// <summary>A field of a body, by its name in any case, as GraphJson reads it.</summary>
    private static JsonNode? Field(JsonObject body, string name) =>
        body.FirstOrDefault(p => p.Key.Equals(name, StringComparison.OrdinalIgnoreCase)).Value;

    private static string? Text(JsonObject body, string name) =>
        Field(body, name) is JsonValue value && value.TryGetValue<string>(out var text) && !string.IsNullOrWhiteSpace(text) ? text : null;

    private static void Default(JsonObject body, string name, JsonNode value)
    {
        if (Field(body, name) is null)
            body[name] = value;
    }

    /// <summary>The nodes and the relations that exist, as the database holds them.</summary>
    private static async Task<(int Nodes, int Relations)> StoreCountsAsync(RouterDbContext db, CancellationToken ct) =>
        (await db.Nodes.AsNoTracking().CountAsync(ct), await db.Relations.AsNoTracking().CountAsync(r => r.Sources.Count > 0 && r.RemovedBy == null, ct));
}
