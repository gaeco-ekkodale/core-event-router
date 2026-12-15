# Interfaces

The wire format for module developers (topics, CloudEvents headers, keys, bodies, batches, reading
rules) is the [event contract](06-contract.md), with [asyncapi.yaml](asyncapi.yaml) and the JSON Schemas in
[schemas/](schemas/). The NuGet packages `Gaeco.Graph.Contracts`
([README](../../Packages/Contracts/README.md)) and `Gaeco.Graph.Projection`
([README](../../Packages/Projection/README.md)) implement it for .NET. This page lists the topics the
router reads and writes, its debug API and its progress hub.

## Topics

| Topic | Content | Key | Settings |
|---|---|---|---|
| `ekkodale.gaeco.graph.inbox.{module}` | a module's events | the (sub-)source | `delete`, 7 days, never compacted, 1 partition |
| `ekkodale.gaeco.graph.public.{useCase}.current` | `NodeUpserted` (`NodeState`), `RelationUpserted` (`RelationState`), `RelationDeleted` (tombstone when no source claims the relation any more or it was removed by hand), `BatchApplied`; tombstones (`NodeDeleted`, `RelationDeleted`, `BatchDeleted`) for deleted nodes and their relations, for nodes and relations the use case may no longer read, and for every key when the use case is deleted | `node/{id}`, `rel/{s}/{p}/{o}`, `batch/{batchId}` (`GraphKeys`) | compact, `delete.retention.ms` 604800000, `segment.ms` and `max.compaction.lag.ms` 3600000, 1 partition |

**Inboxes.** The router finds every topic under `ekkodale.gaeco.graph.inbox.`; the module is the rest
of the name. The platform creates an inbox for every app with the label `app.client.inbox`; the
router checks its settings at start and as soon as it discovers a new one, and corrects them
(`delete`, `retention.ms` 604800000). The read position is in `inbox_checkpoint`, with the topic id,
in the transaction of what was read; at the end of an inbox it stores its end (behind the commit
markers) if it differs from the read position. A newly created topic (other id) or a read position
outside its offsets is read from the start; `ce_id` makes that harmless. For monitoring only it also
stores the same position with `StoreOffset` (auto-commit into the group `core-event-router.inbox`),
so the lag shows 0 at the end; it never reads from there. An empty fetch waits up to 5 s
(`fetch.wait.max.ms`). Ids, settings and offsets of the inboxes are queried through an admin client
with its own connection, so they do not wait behind the open fetch.

**State topics.** The router creates a state topic with these settings through the admin client as
soon as the use case projection sees the use case created or changed (`UseCaseUpserted`, in its
transaction), and at the latest before it first writes into it; an existing one with other settings
is corrected. Readers that know the use cases from the same events find the topic without listing
topics. The producer never creates one itself (`allow.auto.create.topics=false`). Every message
carries the CloudEvents headers, tombstones included (`ce_source` = the router's client id). It
writes with **one** transactional producer with the fixed `transactional.id`
`core-event-router.state`; Kafka thus lets only one producer write at a time. The routing loop
initialises it first, before waiting for the projections: an open transaction of a crashed instance
is aborted at once and does not hold readers up until the broker's timeout. One transaction is:

- the fan-out of a batch with its `BatchApplied`;
- the single changes of one read (the outbox);
- a distribution job after a rights change, over all pages;
- one page of the deletion of a use case.

Readers with `read_committed` see a transaction whole or not at all.
`Router:StateTransactionTimeout` (15 min) is the longest one may take.

### Who gets what

- When a node changes, its `NodeState` goes into the state topic of **every** use case that may read
  its classification (read or write right). Each gets the same version; `Values` and `Sources` hold
  only the properties that use case may read.
- A relation goes to every use case that may read the classifications of both ends. An end the graph
  does not know does not restrict; if neither is known, it goes nowhere.
- A batch's `BatchApplied` goes into every state topic the batch wrote to, and always into its own
  use case's; the batch row keeps these use cases (`batch.use_cases`). `Source` is the effective
  source.
- Per topic the order holds: first all node states, then the relations, then `BatchApplied`.
- `NodeState` carries the current values and per value the effective source (`Sources`), no actors
  and no conflicts; those are in the debug API.

The router reads the rights per block only for the classifications the block touches, for all use
cases at once (index of the projection on `classification_identifier`), and forgets them after the
step: a use case can have hundreds of thousands of property rights. A batch's states are built while
sending, 5000 nodes or relations at a time, with one message per reading use case. A batch that goes
out again after a crash is distributed by the rights of now; if they changed meanwhile, the
distribution afterwards evens it out.

## Debug API

`/api/debug/*` (JSON in camelCase) requires a token of the realm with the client role `admin` of
`core-event-router` (label `app.client.role.admin` on the server). The plugin is described in
[user.md](../user/README.md).

| Endpoint | Content |
|---|---|
| `GET status` | phase, projections (`caughtUp`, `pending`, `applied`, `rebuilding`), inboxes, counts, `batchesStaging`, `batchesApplied`, `batchesRejected`, `conflictsOpen`, `skippedUnknown`, `skippedUnreadable`, `useCasesDeleted` (the last 20 deleted use cases with what was removed) |
| `GET flow` | the map: `topics` (topic, `kind` = `inbox`/`state`/`package`/`other`, writer, use case, partitions, end, write rate, cleanup, errors; for inboxes the router's read position and decisions, for state topics what was sent), `groups` (group, app, state, members, per topic `committed`, `lag`, `readRate`, `catchUpSeconds`), `sampling`, `router` (with `waiting`: the projections it waits for), `topicsError`, `groupsError` |
| `GET decisions?module=&outcome=&search=&limit=` | the last 2000 decisions (per batch, single change, skipped message or deleted use case) |
| `GET batches?useCase=&status=&take=100` | batches and single changes (`single: true`), newest first |
| `GET conflicts?useCase=&status=&kind=&take=200` | conflicts from the database, newest first; without `status` all |
| `POST conflicts/{id}/resolve` | `{ "choice": "current" \| "other" \| "value", "value"?: "…" }`: decides the conflict as a change of the router with the admin's `sub` as actor ([Deciding](03-data-model.md#open-conflicts)). Always on the current version. Answer: the conflict afterwards (404 unknown, 409 with a reason if that did not work) |
| `GET nodes?useCase=&classification=&search=&limit=` | node search by id or value |
| `GET nodes/{id}` | node with existence, properties with contributions, relations and conflicts |
| `POST send` | `{ "useCase", "eventType", "body", "source"?, "basedOn"?, "batchId"?, "actor"?, "eventId"? }`: one inbox event as module `debug`, processed directly, without the [assignment](01-architecture.md#use-case-assignment) check. The router fills in `UseCaseId`, `Source` (effective `debug/{source}`, or `debug`), `Actor` (`debug-ui`), `BatchId` and `BasedOn` if missing; `eventId` becomes the `ce_id`, otherwise a new GUID. Answer `{ eventId, batchId, module, eventType, sent, result, batch, conflicts }` |
| `GET usecases`, `classifications?useCase=`, `properties?classification=` | selection lists from the projections; deleted use cases are missing |

A node shows as `useCase` the use case through which its first source (by name) delivered it. For a
`useCase` that is no GUID, `batches`, `conflicts` and `nodes` return an empty list.

### Map data

Metadata only: the router asks the broker for topics, end offsets, settings, groups and their
committed offsets, never for messages. It does so in a round every 5 s and keeps the samples of the
last 30 s in memory; rates come from the first and the last of them. It asks only while someone has
the map open: the first request starts the rounds, after a minute without a request they stop. It
asks for settings at most once a minute. What the broker refuses shows on the topic or group.

For the whole overview `User:core-event-router` needs these ACLs:

| Resource | Name (pattern) | Operation | For |
|---|---|---|---|
| Topic | `ekkodale.gaeco.<app>.` (prefixed, per app) | `Describe` | topics, partitions, end offsets; offsets of the groups |
| Topic | `ekkodale.gaeco.<app>.` (prefixed, per app) | `DescribeConfigs` | `cleanup.policy` |
| Topic | `ekkodale.gaeco.graph.inbox.`, `ekkodale.gaeco.graph.public.` (prefixed) | `Describe`, `DescribeConfigs` | inboxes and state topics |
| Group | `*` (literal) | `Describe` | list and describe groups, read their offsets |

Besides the rights of every app, the PlatformConfig Server gives `core-event-router`
`ekkodale.gaeco.graph.public.*` (create, write, read, configure), `Read`/`DescribeConfigs`/`AlterConfigs`
on the inboxes, the right to describe all consumer groups, and `Describe` on the cluster (for
`DescribeAcls`). The router has no inbox of its own.

## Progress hub

Like every gaeco service the router has a SignalR hub `/hubs/progress`, without login: it carries
only numbers, steps and ids, no names, bodies or reasons. On connect and, when the phase, a batch or
the deletion changes, at most every 500 ms, it sends `ProgressChanged` with
`{ phase, retrying, streams, batches, deletion }`:

- `streams`: the projections `guidelines`, `accessRights`, `useCases` and `ontologies` in the format
  of the other services (`source`, `pending`, `applied`, `subjectId`, `retrying`, `rereading` =
  rebuilding, `unconfirmed`, `batchOpen`, `batchEvents`; the last three stay 0 or `false` here).
  `applied` is the stored read positions summed over the projection's topics, not a count.
- `batches`: the batches on their way, each with `module`, `batchId`, `useCase`, `step`, `done` and
  `total`. `staging` counts staged events, `checking` and `applying` (again after a failure, without
  check) the checked ones, `sending` the messages sent; then `saving`, `applied` or `rejected`
  (visible for 10 s) or `failed`. A batch that staged nothing for 30 s is left out until something
  comes again.
- `deletion`: the deleted use case being removed (`clearing`, `sending` with `tombstones`,
  `deletingTopic`).
