# Architecture

The event router is the gate between the modules and the gaeco graph. Each module writes what its
sources and users say into its own inbox topic. The router checks it against the rights of the use
case it comes through, applies it to **one** graph shared by all use cases, keeps a version per
node and merges changes like git. A use case is only a view of that graph, defined by its rights:
its state topic gets every node whose classification it may read, with the properties it may read.
The router is the only writer of these topics; everyone else reads them. There is no channel back to
the modules: batches, rejections and conflicts are in the router's database and its debug plugin.

```
Module A ─▶ ekkodale.gaeco.graph.inbox.app-a ─┐
Module B ─▶ ekkodale.gaeco.graph.inbox.app-b ─┼─▶ Event Router ─▶ ekkodale.gaeco.graph.public.{useCase}.current  (compact, 1 partition)
Instance ▶ ekkodale.gaeco.graph.inbox.core-instance ┘
```

The wire format (topics, CloudEvents headers, keys, bodies, batches, reading rules) is the
[event contract](06-contract.md), with [asyncapi.yaml](asyncapi.yaml) and the JSON Schemas in
[schemas/](schemas/). This page is how the router implements it.

| Part | What |
|---|---|
| `Server/Api` | The router: inbox consumer, routing loop, graph in Postgres, state producer, debug API, progress hub |
| `Packages/Contracts` | NuGet package `Gaeco.Graph.Contracts`: the contract as .NET types ([README](../../Packages/Contracts/README.md)) |
| `Packages/Projection` | NuGet package `Gaeco.Graph.Projection`: a projection of the state topics for other services ([README](../../Packages/Projection/README.md)) |
| `Client` | The debug plugin for the PluginHost ([user.md](../user/README.md)) |
| `Server/ServiceContracts.Tests`, `Packages/*.Tests` | Tests; they also write the JSON Schemas into `docs/developer/schemas/` |

Headers follow CloudEvents 1.0 (`ce_specversion`, `ce_type`, `ce_id`, `ce_source`, `ce_time`,
`content-type` except on tombstones); everything else is in the body (JSON, PascalCase, no null
properties). A message with a type the router does not know (or without `ce_type`) is skipped and
counted (`skippedUnknown`).

## Who sends

The broker lets a module write only into its own inbox (ACLs set by the platform; the module name is
the full Keycloak client id, `core-` or `app-` included). The topic therefore tells the router,
unforgeably, which module a message comes from. The field `Source` is an optional sub-source of the
module (an import source, say). The router forms the **effective source** `{module}/{Source}`, or
just `{module}` without `Source`; it keeps existence, values and relations per effective source. A
module speaks only for its own sources and can only withdraw them. `Actor` is carried along.

| `ce_type` | Meaning |
|---|---|
| `NodeUpserted` | Sets the listed `Values` (`null` = explicitly empty). Without `BasedOn` it also says "this node exists" and creates it if missing; with `BasedOn` it changes an existing node. `Status` (`Archived`/`Active`) archives or restores. |
| `NodeDeleted` | Withdraws that the sender knows the node, and all its values on it. Once no source knows it, it is deleted (see [Deleting](03-data-model.md#deleting)). |
| `RelationUpserted` | Claims the relation. `Status: Archived` removes it by hand for everyone instead, `Status: Active` brings it back. |
| `RelationDeleted` | Withdraws the sender's own claim of the relation. |
| `BatchCompleted` | Closes the batch `BatchId`; `Mode` `Snapshot` (default) or `Changes`. |

`BasedOn` only decides what conflicts are checked against: everything that changed since that node
version; without `BasedOn`, what the sender itself said last.

## Batches and single changes

A **batch** bundles events of one effective source in one use case: any number of events with the
same `BatchId`, then `BatchCompleted`, all in one Kafka transaction of the module. The router reads
the inboxes with `read_committed`; it never sees an aborted batch.

1. The first event with a new `BatchId` creates a row in `batch` (module, effective source, use
   case, actor from that event).
2. Every event goes with body, `ce_type` and `ce_id` into the staging table `batch_event` (binary
   `COPY`, one block per read), with no limit on size or time. A repeated `ce_id` counts once. A body
   that does not match its type, or an event without `ce_id`, is staged anyway; the check then
   rejects the batch.
3. `BatchCompleted` completes the batch (`batch.mode` set). If it names another use case or source
   than the batch, or an unknown `Mode`, the batch is rejected with that reason. Events that arrive
   later under the same `BatchId` are ignored. Without `BatchCompleted` a batch stays `staging`; the
   router never waits for it. Once its last event is older than the inbox retention (7 days) it can
   never complete: the router rejects it as expired (`rejected`, reason in `batch.reasons`) and drops
   its staging.
4. A complete batch is processed:
   - The router reads the events in blocks, once: each is checked against the rules and then applied
     to the graph in memory, all at **one** time (`batch.decided_at`).
   - **All or nothing.** On a violation it applies nothing more, only keeps checking (for the
     reasons), and rolls the batch back: status `rejected`, up to 50 reasons in `batch.reasons`,
     staging dropped. A conflict does not reject. For the rollback a batch copies at most 10,000
     nodes and relations before changing them; if it touched more, the router forgets the graph in
     memory and the database holds it as before the batch.
   - Otherwise the batch is **sent before it is saved**; the staging is its durable record (see
     [Send before save](#send-before-save)). Status `sending`, then `applied`.

| | Snapshot (`Mode: Snapshot`) | Changes (`Mode: Changes`) |
|---|---|---|
| Content | the complete state of the source in the use case | only changes, as single changes would make them |
| What it leaves out | is withdrawn: nodes, relations and, on every delivered node, the missing properties | stays as it is |
| `BasedOn`, `Status` | rejected | allowed |
| Empty | removes the source from the use case | does nothing |

A snapshot replaces what its source delivered before through its use case (see
[Provenance](03-data-model.md#provenance)); what it delivered through another use case stays.

An event **without** `BatchId` is a **single change**: checked, applied and published at once, with a
row in `batch` under its `ce_id`. A `ce_id` the same module has sent before is dropped
(`seen_event`, per module). If a single change did not change its node (rejected, no change, only a
conflict, or only a relation changed), the router writes the node's state (for a relation, the
subject's) again anyway, with `CausedBy` = `ce_id`, into the state topic of the sender's use case, if
that use case may read the node. That is how the sender sees its change went through. A
`BatchCompleted` without `BatchId` is rejected.

## What is checked

A node belongs to no use case. Whether a change is accepted is decided by the rights of the use case
it comes through (`UseCaseId` of the event), from the access projection: per classification and
property `Read` or `Write`, over all user groups of the use case together. `Write` includes `Read`; a
use case has **write right on a classification** if it may write any of its properties, **read
right** if it may read any.

- The use case exists (use case projection) and is, like the effective source, the batch's.
- The module is **assigned** to the use case, see [Use case assignment](#use-case-assignment).
- A guideline defines the classification of a `NodeUpserted`, and the use case may write it; this
  also applies to `Status`.
- Every property in `Values` is one the guidelines assign to the classification (the key is the
  property's `Identifier`), and the use case may write it.
- `RelationUpserted` needs read right on the classifications of both ends and write right on at
  least one, also with `Status`. An end the graph does not know yet is not checked. It needs a known
  subject (the subject carries the relation's version).
- A claimed relation (`RelationUpserted` without `Status` or with `Status: Active`) must be one the
  ontologies allow, see [Relations and ontologies](#relations-and-ontologies).
- **Withdrawing needs no right**: `NodeDeleted` and `RelationDeleted` only take back the sender's own
  statement. Without `BasedOn`, an unknown node is nothing to do.
- No node is reclassified.
- `BasedOn` needs an existing node (or one created earlier in the same batch); a new node comes
  without `BasedOn`.
- A snapshot carries no `BasedOn` and no `Status`.
- `ce_id`, `UseCaseId`, `NodeId`, `Classification`, `Predicate` and both ends of a relation are not
  empty; `Status` is `Archived` or `Active`, on nodes and relations.
- `UseCaseId` is a GUID. Another id is rejected like an unknown use case; a batch whose first event
  names no GUID is stored with `00000000-0000-0000-0000-000000000000` in `batch.use_case_id` and
  rejected.

### Use case assignment

A module may change only the use cases assigned to it. It is assigned when its client
`User:<module>` may read the state topic `ekkodale.gaeco.graph.public.<useCaseId>.current`: an allow
for `Read` (or `All`) on a matching pattern (literal, prefixed or `*`), for the client or for
`User:*`, and no such deny. The PlatformConfig Server sets these ACLs from the admin's assignment.
Otherwise the router rejects the batch or single change ("App … is not assigned to use case …"). This
also applies to withdrawing (`NodeDeleted`, `RelationDeleted`, a snapshot): what a module wrote into a
use case that was taken from it stays until the use case is deleted.

- The router asks the broker (`DescribeAcls` with the pattern `Match` on the state topic) only when a
  change arrives, never while idle, and keeps the ACLs of a state topic for 30 s. If the kept ACLs do
  not admit the module, it asks again before rejecting, so a fresh assignment applies at once; a
  withdrawn one applies after at most 30 s.
- A use case that does not exist is rejected as unknown; the assignment is checked only for existing
  use cases.
- If the broker checks no rights (`SecurityDisabled`, a test broker), the router does not check the
  assignment and says so once in the log. If the broker does not answer or refuses the query, the
  step fails and is retried; the changes stay staged.
- With `Router__UseCaseAssignment=Warn` the router does not reject but logs each missing assignment
  once as a warning, and checks the change like any other.
- What the [debug API](02-interfaces.md#debug-api) sends (module `debug`) needs no assignment: only admins of the
  router reach it. An inbox `ekkodale.gaeco.graph.inbox.debug` is not read (its messages are skipped);
  no module is called that, its client id starts with `core-` or `app-`.

### Relations and ontologies

A relation (subject, predicate, object) is allowed if the predicate is an object property of an
ontology (`Gaeco.Ontology.Projection`, all ontologies together), the subject's classification is in
its domain and the object's in its range, each the class itself or a subclass (`rdfs:subClassOf`,
transitive, across all ontologies).

- If several ontologies declare the same predicate, the union of their domains and ranges applies. A
  side no ontology restricts (no `rdfs:domain`/`rdfs:range`, only a class expression such as
  `owl:unionOf` that the ontology contract leaves out, or `owl:Thing`/`rdfs:Resource`) allows any
  class.
- The check runs as soon as the router knows both classifications. If the object is still unknown,
  the unit holds the relation until it creates the object, and checks it then (in a batch, a
  rejection rejects the whole batch). If the object only comes with a later unit, the relation is
  not checked.
- Rejected with a reason (in the debug UI under decisions, or on the batch):
  - "`<predicate>` is no object property of any ontology."
  - "The subject of `<predicate>` must be a `<class>` or a subclass of it, not a
    `<classification>`." or "… must be one of `<classes>` (or N more) or a subclass of one …";
    likewise for the object and the range. At most five classes are named.
- Withdrawing (`RelationDeleted`, a snapshot that leaves the relation out) and removing
  (`Status: Archived`) are not checked against the ontologies.
- Existing relations stay even if a changed ontology no longer allows them; a node is not
  reclassified anyway. If a source delivers such a relation again, in a snapshot say, it is rejected.
- With `Router__RelationCheck=Warn` the router does not reject but logs each violation once per
  module, predicate and reason as a warning and accepts the relation.
- The router waits until its ontology projection has caught up, not for particular ontologies. If the
  ontology of a predicate is missing, it rejects every relation with it (in a batch, the whole batch).
  An admin therefore uploads the base models (model packages in
  [gaeco `packages/`](https://github.com/gaeco-ekkodale/gaeco)) in **Platform Config**, view
  **Data Model**, before the first import.

The router keeps only the object properties with domain and range and the direct superclasses,
without labels, and per checked classification its superclasses that occur in a domain or range. It
reads them in three queries when it checks a block and the ontology projection has moved since the
last read (its checkpoint, as for guidelines and rights); while idle it queries nothing. If the
projection changes while a batch is checked, the batch is checked again.

While applying, a conflict resolution from the debug UI can still fail (conflict no longer open, node
changed meanwhile). The router then rolls back everything the unit changed in memory and rejects it.

The projections (`Gaeco.Access.Projection`, `Gaeco.Guideline.Projection`, `Gaeco.Ontology.Projection`
and `Gaeco.UseCase.Projection`, versions in `Directory.Packages.props`) live in the router's
database. While one of them has not caught up (`CaughtUp`, the catch-up rule of the contract) or is
rebuilding (`Rebuilding`), e.g. while a guideline upload arrives, the router pauses the inboxes and
applies no batch, so a change to a classification that is just arriving is not rejected. Complete
batches stay staged that long, with no time limit; the status shows what the router waits for.

## Rights change

When the access projection changes rights (`ClassificationRightsUpserted`/`Deleted`; on a rebuild only
what differs), `RightsChangeHandler` marks the classification in the projection's transaction
(`rights_change`); a new use case of the use case projection marks everything (`*`). The router
takes the marks only when all projections have caught up and the access projection is at the
position it stored with the marks (`access_checkpoint`, read in the same query): then every
transaction of the Access service the marks come from is complete, and it never sees half-applied
rights.

1. **Compare.** `published_right` holds per use case and classification with which properties its
   topic has it. For every marked classification the router compares that with the rights of now:
   may read now → `send`, may no longer read → `remove`, reads other properties → `resend`. It reads
   only the rights for this, 200 classifications at a time, no guidelines. It stores the differences
   as a job (`fanout_job` with `fanout_task`, the properties per task) and removes the marks in the
   same transaction. No difference, no job. Classifications without nodes only change what counts as
   published.
2. **Nodes.** In **one** Kafka transaction it reads per task the nodes of the classification page by
   page from Postgres (5000 by `id`, index on `classification, id`) and sends their states with the
   readable properties, for `remove` tombstones (`NodeDeleted`).
3. **Relations.** Then, in the same transaction, the relations at these nodes: for `send` their
   states if the use case may also read the other end, for `remove` tombstones (`RelationDeleted`).
   `resend` leaves the relations as they are. Each relation comes once per task: from its subject's
   side, or from its object's if the subject has another classification.
4. **Finish.** Once the transaction is committed, `published_right` gets the new state from the
   tasks in one database transaction, the tasks go, the job is `done` (with the number of messages
   sent).

If the router fails in between, the transaction is aborted and no reader saw anything; after the
start it sends the open job again from the beginning. Memory stays at one page.

## Deleted use cases

When the use case projection deletes a use case (a tombstone, or a rebuild no longer finds it),
`UseCaseDeletionHandler` creates a row in `use_case_deletion` in the projection's transaction
(`pending`). The routing loop works it off between two steps, as the only writer, so never at the
same time as a batch. A batch in `sending` goes out completely first. Every step is in the row; after
a failure it continues there:

1. **Begin** (`withdrawing`): batches still collecting are `rejected` with the reason "Use case
   deleted." (staging dropped, later events ignored), open conflicts opened through the use case
   `superseded` (by `usecase-deleted`).
2. **Withdraw sources:** every source that delivered through the use case is withdrawn there, as if
   it had sent an empty snapshot: page by page first the nodes, then the relations whose provenance
   names the use case. Nodes only these sources knew are deleted for good (see
   [Deleting](03-data-model.md#deleting)), with tombstones to every use case that could read them, the deleted one's
   topic included. Nodes other sources know lose only the withdrawn contributions. Each page is sent
   like a batch in one transaction while it is saved, and confirmed only when the transaction is
   committed.
3. **Clear the topic** (`clearing`): the use case's state topic gets a tombstone for every key it can
   hold: the nodes of the classifications it holds according to `published_right` (`NodeDeleted`),
   the relations at them (`RelationDeleted`), the batches whose `BatchApplied` went there
   (`BatchDeleted`). Page by page, one transaction per page, with the last node sent in `cursor`.
   Then the router forgets what the topic held and which sources delivered through the use case.
4. With `Router:DeleteStateTopics` it then deletes the topic itself (until then status `cleared`).
   The default is off: on a Windows host with Kafka's data directory as a bind mount, deleting a
   topic crashes the broker.

Events for the deleted use case are rejected like any unknown one. If a use case with the same id
comes back, it sees the graph according to its rights.

## Saving and retrying

What the router reads from the inboxes at once (up to `Router:ReadSize` messages) is saved in one
transaction: the staged events by binary `COPY` (if it hits an already staged `ce_id`, it rolls back
to a savepoint and inserts with `ON CONFLICT DO NOTHING`), then in one round trip batch counts and
completions, single changes with their consequences, outbox and read positions, large sets in
statements of 5000 rows each. The outbox holds the output of single changes and of conflict
resolutions until after sending; node and relation states only with their key and use case, what is
sent is the state the graph then holds, with what the use case may then read. Batches, rights changes
and deleted use cases do not go through the outbox.

### Send before save

1. The router applies the checked batch in memory, all events at one time, the conflict ids from the
   current counter.
2. A small statement sets the batch row to `sending`, with that time (`decided_at`) and the counter
   (`conflict_seed`).
3. It sends the states and `BatchApplied` straight from memory, in one Kafka transaction. At the same
   time it writes nodes, relations, conflicts and the batch row (`applied`) in **one** database
   transaction and deletes the staging; that transaction is committed only once the Kafka
   transaction is. The database transaction consists of statements of 5000 rows; each is built while
   the previous one runs. Only then comes the next unit.
4. If the router fails in between, or sending or saving fails, the Kafka transaction is aborted and no
   reader sees any of it; the database holds the graph before the batch, the batch row `sending` and
   the staging. Before anything new, the router applies the batch again from the staging to the
   saved graph, **without** checking it again (it was valid when it went out), at the saved time and
   with the same conflict ids, and sends it again.

If the Kafka transaction is already committed but the database is not, readers get states twice,
always with the same values for the same version, and the saved graph is the one sent. This holds
because applying reads only what is still the same afterwards: the graph before the batch, the
staged events in their order, the one time and the conflict counter. A tie when falling back to
another source's contribution is decided by source, not by order in memory.

Single changes and conflict resolutions stay with the outbox: save first, then send. Sent before
saving, the router would read them again from the inbox after a failure and check them against
possibly changed rules.

### Errors

If a step fails, the router goes back to the saved read positions, forgets the graph in memory and
retries with a growing pause (up to one minute). Memory and database never drift apart. What is left
in the outbox and which batch is still `sending` it sends before anything new. If the producer is
fenced (another with the same `transactional.id`) or broken, the next transaction starts with a new
one.

### Idle

The routing loop waits up to 500 ms for inbox messages; that reads only librdkafka's local buffer.
Its steps query the database only when they are due (`DueSteps`):

- all at start, to continue what a failure left, and after a failed step;
- complete batches, as soon as a `BatchCompleted` is saved;
- deleted use cases and changed rights, as soon as the use case or access projection has caught up
  (`OnCaughtUpAsync` of their handlers, after the rows are committed);
- a step that leaves work (batches or marks waiting for the projections, a use case to delete again)
  stays due.

Expiring batches, seen single changes and finished batches runs at the deadline of the oldest row.
Work of the debug API is picked up every round. Without messages the router sends no query, neither
to the database nor to the broker.
