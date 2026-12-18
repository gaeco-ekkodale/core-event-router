# Gaeco.Graph.Projection

Keeps a projection of the graph state topics of the use cases assigned to the service (package
`Gaeco.Graph.Contracts`, topics `ekkodale.gaeco.graph.public.<useCaseId>.current`) in the consuming service's
own PostgreSQL database. It follows the reading rules of the
[gaeco event contract](https://github.com/gaeco-ekkodale/core-event-router/blob/main/docs/developer/06-contract.md); nothing in it is needed to read the topics with any other Kafka client.

## Installation

The package is published to GitHub Packages (gaeco-ekkodale,
`https://nuget.pkg.github.com/gaeco-ekkodale/index.json`, source mapping `Gaeco.*`); restoring needs a
GitHub token with `read:packages`. Credentials never go into a committed `nuget.config`. It targets .NET 10, EF Core 10
and PostgreSQL (`Npgsql.EntityFrameworkCore.PostgreSQL`) and brings `Gaeco.Graph.Contracts` along.

```xml
<PackageReference Include="Gaeco.Graph.Projection" Version="..." />
```

## Setup

```csharp
builder.Services.AddDbContext<MyDbContext>(o => o.UseNpgsql(connectionString));
builder.Services.AddGraphProjection<MyDbContext>(o =>
{
    o.ConsumerGroup = "app-my-service.graph";                // also the Kafka client id
    o.BootstrapServers = builder.Configuration["KAFKA_ADDRESS"];
    o.ConfigureKafka = config => { /* SASL/OAUTHBEARER login, see the contract */ };   // optional
});
builder.Services.AddGraphProjectionHandler<MyHandler>();     // optional, any number
builder.Services.AddUseCaseProjection<MyDbContext>(o =>        // Gaeco.UseCase.Projection: which use cases exist
{
    o.ConsumerGroup = "app-my-service.usecase";
    o.BootstrapServers = builder.Configuration["KAFKA_ADDRESS"];
});

// MyDbContext.OnModelCreating
modelBuilder.ApplyGraphProjection(tablePrefix: "graph_", schema: null);
modelBuilder.ApplyUseCaseProjection(tablePrefix: "usecase_", schema: null);
```

Then add a migration. The use case projection is required: it tells when a hidden use case no longer
exists (see **Deleted**); without it the service fails at start. `ConsumerGroup` and `BootstrapServers` are required. `ConfigureKafka` adds the
login and may tune buffer sizes; the reading settings (`bootstrap.servers`, `group.id`, `client.id`,
`isolation.level`, `auto.offset.reset`, `enable.partition.eof`, `enable.auto.offset.store`,
`enable.auto.commit`, `fetch.wait.max.ms`, `fetch.queue.backoff.ms`, `partition.assignment.strategy`)
are set after it and cannot be changed. One projection per service, and **one running reader per database**: a second reader on
the same database fails each batch it tries to save and restarts (see the checkpoint below), so it
never applies anything twice. Each database has a consumer group of its own: readers in one group share
its topics between them, so a second one would read only some use cases, or none.

**Which use cases.** The use cases assigned to the service's Kafka client: the admin assigns them in
PlatformConfig, which gives the client the right to read their state topics. The reader subscribes to
`GraphTopics.CurrentPattern`; the broker shows a client only the topics it may read, so these are its use
cases. The service tells the reader nothing and needs no use case id in its configuration.

- **Assigned later.** The client looks at the topic list again every `topic.metadata.refresh.interval.ms`,
  30 s unless `ConfigureKafka` sets it; a new topic is then assigned (cooperative rebalance, the other
  topics read on) and read from its start.
- **No longer visible: hidden.** A topic the client no longer sees (assignment withdrawn, an ACL glitch,
  the topic deleted or lost with Kafka's data) is revoked; its use case is hidden: it leaves the progress
  at once, its rows and checkpoint stay, and no handler is called. The same at the start for every use
  case with a stored position whose topic the client does not see. A topic revoked because a second
  member of the consumer group took it is hidden the same way. Each is logged once at `Information`.
- **Visible again.** The topic is assigned again and read on from the stored position by the usual
  rules (see **Read anew**): the handlers get only what changed meanwhile.
- **Deleted.** Only a use case that no longer exists loses its rows. The graph projection hands its
  hidden use cases to the use case cleanup of `Gaeco.UseCase.Projection` (`AddUseCaseDataOwner`): once
  the caught-up use case projection has lacked one for 5 minutes, its rows are deleted and reported as
  deleted, 1000 per transaction, and its checkpoint goes last. The cleanup looks at once when a use case
  is hidden. A use case whose topic the reader reads is left to its topic: the router deletes its rows
  there; once the topic is gone, the use case is hidden and what is left is removed. An interrupted
  removal resumes at the next start; if the topic is visible again by then, it is read anew.
- **Which ones now.** `IGraphProjectionProgress.Current.UseCases` lists the use cases the reader reads;
  complete once `Listed` is true. They are also the only use cases the service may write to: the event
  router refuses a batch for another one. A service checks the target there before it sends, and offers
  only these in a selection, e.g. with their names from `Gaeco.UseCase.Projection`. **The tables also
  hold the rows of hidden use cases:** a service filters what it shows by `UseCases`.

Only topics whose use case id is a GUID as `GraphTopics.Current(Guid)` writes it (lower case, with
hyphens; `GraphTopics.TryParseCurrent`) are read, and only their partition 0.

## Tables

Names are snake_case; the prefix is lowercase letters, digits and `_`, ending with `_`. Constraints
have EF's default names. There are no foreign keys: a relation may arrive before its ends.

| Table | Columns |
|---|---|
| `{prefix}node` | `use_case_id` (`uuid`) and `node_id` (`COLLATE "C"`) (key), `classification` (`COLLATE "C"`), `status`, `version`, `property_values` (`jsonb`, `NodeState.Values`; property `Values`), `sources` (`jsonb`), `archived_by` (`COLLATE "C"`), `archived_at`, `archived_cause` (`NodeState.Archived`; null while active), `caused_by` (`COLLATE "C"`), `updated_at` (when the content last changed; `caused_by` is no content), `generation`; index `(use_case_id, classification)` |
| `{prefix}relation` | `use_case_id` (`uuid`) and `subject`, `predicate`, `object` (`COLLATE "C"`) (key), `version`, `updated_at`, `generation`; index `(use_case_id, object)` |
| `{prefix}batch` | `use_case_id` (`uuid`) and `batch_id` (`COLLATE "C"`) (key), `app`, `source` (`COLLATE "C"`), `nodes`, `relations`, `conflicts`, `updated_at`, `generation`: one row per `BatchApplied` |
| `{prefix}checkpoint` | `topic` (`COLLATE "C"`) and `partition` (key), `next_offset` (-1 while the rows of the use case are removed), `generation` (written into every row the reader writes), `rebuilding` (the topic is read anew), `consumer_group` (information), `updated_at` (when it was last saved), `topic_id` (the Kafka topic id the position belongs to) |

A migration that rewrites a table should end with `ANALYZE` of it.

## How it reads

- `isolation.level=read_committed`, `auto.offset.reset=error`, `enable.partition.eof=true`,
  `enable.auto.offset.store=false`, `client.id` = the consumer group, `fetch.queue.backoff.ms=0`,
  `fetch.wait.max.ms=5000`, `partition.assignment.strategy=cooperative-sticky`; by default
  `topic.metadata.refresh.interval.ms=30000` and `heartbeat.interval.ms=10000`.
  The reader subscribes to the pattern in its consumer group; the start
  position of each topic assigned comes from the database, set in the rebalance handler. librdkafka's log
  and errors go to `ILogger`, as the state of the connection rather than each event: one warning when
  the reader's clients lose every broker (`Local_AllBrokersDown`) and one information when the broker
  answers again (a message, the end of a partition or a lookup of topics). librdkafka reconnects by
  itself; its failed attempts (`Local_Transport`, `Local_Resolve`, `Local_TimedOut`, log facilities
  `FAIL`, `ERROR`, `OIDC`) are logged at `Debug`. Fatal errors are always logged, login and ACL
  errors at `Error` and other errors at `Warning`, each once until its message changes or the broker
  is reached again.
- **Position.** The next offset of each topic is stored in `{prefix}checkpoint`, in the same
  transaction as the data. Each save is conditional on the position the reader last saw; if another
  reader moved it, the transaction rolls back and the reader starts over. After saving, the reader
  stores the offset in the client, which commits it to the consumer group for monitoring only.
- **Batches.** Up to 2000 messages or 16 MB of what is fetched already, one transaction per batch
  over all topics. Per key the last message of the batch counts: a state upserts the node or
  relation, a `BatchApplied` upserts its batch, a tombstone (null value) deletes it. Writes are
  set-based (`unnest`, `INSERT … ON CONFLICT … DO UPDATE … WHERE … IS DISTINCT FROM`, `RETURNING`)
  through the DbContext, so its logging, command timeout and interceptors apply. A state with
  unchanged content (an echo) is not written and is no change; one that differs only in `CausedBy`
  updates `caused_by` and is no change either. Every batch is logged at `Information` with its
  messages, tombstones, milliseconds and the messages per topic.
- **Decoding.** `GraphJson.ReadState(key, ce_type, value)` of the contract package. The key is the
  identity: a body without an id takes the key, a body with another id is skipped. A malformed
  message (no key, a body under no state key, no JSON, a body without `ce_type` or under a tombstone type, a node
  with an empty classification or status) is logged as an error and skipped; a message of a newer
  contract version (an unknown `ce_type`, or a tombstone under no state key) is skipped with a debug log. Both log `Skipping {TopicPartitionOffset} ({EventType}, key {Key}): {Reason}`.
- **Read anew.** A topic assigned (also a hidden one assigned again) is read from its start when no
  position is stored, when its topic id differs from the stored one (the topic was recreated), when the
  stored position is outside the partition (between its first offset and its end), or when unread
  messages are older than `delete.retention.ms` of the state topics (`GraphTopics.StateConfigs`, 7 days;
  `offsetsForTimes`): compaction may have removed tombstones among them. The checkpoint takes the next generation, `rebuilding` and the first
  offset; the rows stay and remain visible. Every row read takes the new generation; a row whose
  content is unchanged is no change, so the handlers get only what differs from the rows they know. A
  tombstone read meanwhile deletes nothing: it takes the row out of the generation (the topic's
  uncompacted part may show a key deleted and created again). At the end of the topic, the rows of an
  older generation were not on it: they are deleted and reported as deleted, 1000 per transaction,
  and `rebuilding` ends. **An empty topic is never applied over existing data:** if the topic holds no
  message while the use case has rows, the reader keeps them, logs a warning, and waits, not caught up,
  until messages arrive. An interrupted rebuild resumes at the stored position after a restart.
- **Broker requests.** An idle reader keeps one fetch open, which the broker answers as soon as data
  arrives, or empty after `fetch.wait.max.ms`. A topic is at its end once the reader has consumed up
  to the high watermark of the last fetch answer (with an open transaction, at the end event). The
  watermarks of a topic come from the consumer when the reader starts reading it; the topic list comes
  from an admin client on the consumer's connection (`DependentAdminClientBuilder`) at the start. An
  idle reader makes no database query. Besides, the client asks for the topic list every
  `topic.metadata.refresh.interval.ms` and sends the group heartbeat every `heartbeat.interval.ms`.
- **Topic recreated.** A topic recreated empty or shorter than the read position fails the next fetch
  (offset out of range), which restarts the reader; the position is then outside the partition and the
  topic is read anew. A deleted topic leaves the topic list and is revoked: its use case is hidden
  until the topic is back (see above). A topic deleted
  and recreated before the client notices and filled past the read position is read on at the old offset.
- **Restart.** A read position outside the partition, a start position that cannot be set, a database error or a
  handler that throws restarts the reader after 1, 2, 4 … up to 60 s, growing while restarts follow
  each other without a save; `LastError` shows the reason. It then decides as on start: a use case
  whose topic is no longer visible is hidden, a topic whose position is outside the partition is read anew.

## Hooks

`IGraphProjectionHandler` (scoped) has `OnBatchAppliedAsync(GraphChanges, CancellationToken)`,
called once per use case (`UseCaseId`) and applied batch:

| List | Holds |
|---|---|
| `UpsertedNodes` | `NodeUpsertedChange`: node id and `IsNew`; not unchanged content. |
| `DeletedNodes` | `NodeDeletedChange`: deleted by a tombstone, at the end of a rebuild (not on the topic), or with every row of a deleted use case. |
| `UpsertedRelations` | `RelationUpsertedChange`: subject, predicate, object and `IsNew`. |
| `DeletedRelations` | `RelationDeletedChange`: subject, predicate, object. |

- The hooks carry keys; the content is in `IGraphQueries`, as the batch leaves it.
- A state that differs from the stored one only in `CausedBy` (an echo of a single change) raises
  nothing. Applied batches (`BatchApplied`) raise nothing; they are in `IGraphQueries.Batches`.
- One call per use case and applied batch, with each list in message order (the order between the
  lists is not kept); a batch that changes nothing raises no call. The deletions at the end of a
  rebuild and the removal of a deleted use case are reported in key order, nodes then relations, up to
  1000 per call.
- A hidden use case raises nothing: it only leaves `IGraphProjectionProgress.Current.UseCases`, and its
  rows stay. Its deletions come when the use case is deleted.
- While a topic is read anew, a key whose state changed within the topic's uncompacted part (up to an
  hour) may be reported as changed more than once; a delete comes only at the end, and only for a key
  no longer on the topic.
- The call runs after the batch is saved, in its scope and transaction: queries through the injected
  DbContext see the projection as the batch leaves it, and what the handler changes through it is
  saved after the last handler and commits with the batch and its position, or not at all.
- A handler that throws rolls the batch back and the reader restarts; side effects outside the
  database must be idempotent.
- `OnCaughtUpAsync(useCaseId, CancellationToken)` (optional) is called each time the reader reaches the end
  of the topic of a use case, also after a start and after the topic is read anew. A delivery of the router is one Kafka transaction
  and becomes readable as a whole, but may be applied in several batches; at the end the projection
  holds each of them in full. The call runs before `CaughtUp` turns true, in a transaction of its own;
  what the handler changes through the DbContext is saved after the last handler. It comes more than
  once for the same state, and a handler that throws restarts the reader, which calls again.
- An exception thrown by a hook rolls back the batch; Npgsql classes some exceptions (for example a `TimeoutException`)
  as transient, so it reaches the caller wrapped in an `InvalidOperationException` — use `GetBaseException()` to see it.
  With `EnableRetryOnFailure` the whole batch, hooks included, is retried.

```csharp
builder.Services.AddGraphProjectionHandler<NodeNotes>();

public sealed class NodeNotes(MyDbContext db) : IGraphProjectionHandler
{
    public async Task OnBatchAppliedAsync(GraphChanges changes, CancellationToken cancellationToken)
    {
        var deleted = changes.DeletedNodes.Select(c => c.NodeId).ToList();
        if (deleted.Count > 0)
            await db.Notes.Where(n => n.UseCaseId == changes.UseCaseId && deleted.Contains(n.NodeId))
                .ExecuteDeleteAsync(cancellationToken);
    }
}
```

## Queries

`IGraphQueries` (scoped): `Nodes`, `Relations` (all, also those whose ends are missing),
`VisibleRelations` (both ends exist in the use case and are `Active`) and `Batches` (the batches
applied, from `BatchApplied`), as untracked `IQueryable`s of the same DbContext, so they join with
the service's own tables in one SQL query. Only the package writes the tables.

A writer that reads through the package learns that its change was handled: a batch once
`Batches` holds its `BatchId` in the use case, a single change once the node's `CausedBy` is its
`ce_id`. A `NodeDeleted` that deletes the node for good is confirmed by the tombstone `node/<id>`,
not by `CausedBy`: the node is gone from `Nodes` (and in `DeletedNodes` of the notification).
`ArchivedCause` of an archived node is `Manual` (archived by hand); a node no source knows any
more is deleted, not archived.

```csharp
// The service's notes with the classification of their node; Note.UseCaseId is a Guid (uuid).
var notes = await (
    from note in db.Notes
    join node in graph.Nodes on new { note.UseCaseId, note.NodeId } equals new { node.UseCaseId, node.NodeId }
    select new { note.Text, node.Classification }).ToListAsync(cancellationToken);

// Whether the batch is visible in the use case; and the nodes archived by hand.
var applied = await graph.Batches.AnyAsync(b => b.UseCaseId == useCaseId && b.BatchId == batchId, cancellationToken);
var manual = graph.Nodes.Where(n => n.UseCaseId == useCaseId && n.ArchivedCause == ArchiveCause.Manual);

// Notes whose node is gone.
var orphans = await db.Notes
    .Where(n => !graph.Nodes.Any(p => p.UseCaseId == n.UseCaseId && p.NodeId == n.NodeId))
    .ToListAsync(cancellationToken);
```

**Values.** `ProjectedNode.Values` is the `jsonb` column `property_values`: property `Identifier` →
string, or `null` for explicitly empty. Query it with the Npgsql functions, which become `@>` and `?`:

```csharp
// Nodes whose FireRating is F90; and nodes whose Area is explicitly empty.
graph.Nodes.Where(n => EF.Functions.JsonContains(n.Values, """{"FireRating": "F90"}"""));
graph.Nodes.Where(n => EF.Functions.JsonContains(n.Values, """{"Area": null}"""));
// Nodes with any value for FireRating, null included.
graph.Nodes.Where(n => EF.Functions.JsonExists(n.Values, "FireRating"));
```

The package adds no index on the values. A service that searches them adds a GIN index in its own
`OnModelCreating`, after `ApplyGraphProjection`, and a migration:

```csharp
modelBuilder.Entity<ProjectedNode>().HasIndex(n => n.Values).HasMethod("gin");
// Only @> (JsonContains), smaller and faster: .HasOperators("jsonb_path_ops")
```

For tests, `Gaeco.Graph.Projection.Testing.IGraphProjector` (scoped) applies a message without Kafka,
handlers included: `ApplyAsync(useCaseId, new NodeState { … })`, `ApplyAsync(useCaseId, new NodeStateDeleted { … })`,
the same for relations and batches (`BatchApplied`, `BatchAppliedDeleted`). The tests register it with
`services.AddGraphProjector<TDbContext>()` after `AddGraphProjection`; a service does not. For tests
only; not while the reader runs.

## Progress

`IGraphProjectionProgress.Current` (singleton): `Topics` (per state topic `Position`, `Pending`,
`Rebuilding` (read anew, until the rows not on the topic are deleted), `CaughtUp`;
`GraphTopics.TryParseCurrent` gives the use case) and over all topics
`CaughtUp`, `Rebuilding`, `Pending`, `LastError`, `Listed` (the group has assigned the reader its
topics) and `UseCases` (the use cases of `Topics`). A test builds a caught-up progress with `Listed = true`.

- `Position` is the read position saved with the data; `Pending` the client's cached high watermark
  minus it, 0 when caught up.
- `CaughtUp` of a topic is true only while the saved position is the end of the committed data
  (partition EOF under `read_committed`): at the end the reader saves the end offset, past the commit
  marker. It is false from the moment the reader has read past that end until it saved the batch. The
  router writes each fan-out in one transaction, so everything seen is then complete. Check it
  before acting on the absence of a node or relation.
- The overall `CaughtUp` is true once the group has assigned the reader its topics and every topic
  is caught up; with no use case assigned, it is true once the group has assigned none.
- `LastError` is the error that last restarted the reader, null again once it saves.

`Changed` is raised after `Current` changed, on the reader's thread; a handler returns at once. One
that throws is logged; the other handlers and the reader go on. A service that sends the progress to
its clients wakes its sender there and sends at most every 500 ms, rather than comparing `Current` on
a timer:

```csharp
progress.Changed += (_, _) => signal.Writer.TryWrite(true); // a Channel<bool> of capacity 1, DropWrite
```

## Memory

The reader holds one batch (at most 2000 messages or 16 MB) and the client's fetch queue (16 MB).
Deleting rows at the end of a rebuild or for a removal works in blocks of 1000 rows in the database, and clears the
DbContext's change tracker after each block, so what a handler tracked does not pile up; nothing grows
with the number of nodes in memory.

## Limitations

- PostgreSQL only.
- One running reader per database; more readers on one database only take turns.
- Partition 0 only; every graph topic has one partition by contract.
- While a topic is read anew, rows deleted on the topic stay visible until the reader reaches its
  end. Reading anew reads every message the topic still holds, compacted or not, and updates every row
  (its generation), so it takes longer than the number of nodes suggests.
- The rows of a hidden use case stay in the tables until it is assigned again or no longer exists; the
  service filters by `UseCases`.
- A topic deleted and recreated within `topic.metadata.propagation.max.ms` (30 s) and filled past the
  read position is read on at the old offset (see the contract, rule 3).
- A use case assigned later is read only after the next topic refresh (30 s by default).
- A topic deleted and recreated before the client notices and filled past the read position is read
  on at the old offset.
