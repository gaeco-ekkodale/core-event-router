# gaeco event contract v1

**Status:** version 1, as the event router and the gaeco packages implement it. The JSON Schemas in
[`schemas/`](schemas/) are generated from the types of the .NET packages
(`Packages/Contracts.Tests/JsonSchemaExport.cs` for the graph,
`Server/ServiceContracts.Tests/ServiceSchemaExport.cs` for the service topics; run the tests to update
them); [`asyncapi.yaml`](asyncapi.yaml) is maintained by hand.

This page is for module developers in any language. You need a plain Kafka client, an OIDC client
secret and JSON. The gaeco .NET packages (`Gaeco.Graph.Contracts`, `Gaeco.Access.Contracts`, ...) implement the same
rules, but you don't need them.

| File | What |
|---|---|
| this page | The rules: onboarding, topics, headers, keys, batches, reading. |
| [`asyncapi.yaml`](asyncapi.yaml) | AsyncAPI 3.0: every topic with its key, settings, headers and messages per `ce_type`, who writes and who reads it, and the login. |
| [`schemas/`](schemas/) | A JSON Schema (draft 2020-12) for every message body: `inbox/` and `state/` for the graph, `access/`, `guideline/`, `ontology/` and `use-case/` for the service topics. Tombstones have no body and no schema. |

## Quick start

1. **Register the app** with the labels `app.client: app-<slug>` (your repository name), `app.client.secret`,
   `app.client.kafka` and `app.client.inbox` on your backend container. When your package is installed you get the
   Keycloak client `app-<slug>`, your inbox `ekkodale.gaeco.graph.inbox.app-<slug>` and your ACLs. See
   [2](#2-onboarding).
2. **Log in** to Kafka with SASL/OAUTHBEARER, using the OIDC client credentials grant with scope
   `kafka` and the client from `KEYCLOAK_CLIENT_ID` and `KEYCLOAK_CLIENT_SECRET`. See
   [2](#2-onboarding).
3. **Write to your inbox:** a batch in one transaction ending with `BatchCompleted`, or single
   changes. See [4](#4-message-format) and [5](#5-writing-graph-changes); bodies in `schemas/inbox/`.
4. **Read a state topic** `ekkodale.gaeco.graph.public.<useCaseId>.current` with
   `isolation.level=read_committed`. See [6](#6-reading); bodies in `schemas/state/`.
5. **Read the service topics** you need: guidelines, access rights, user groups, use cases,
   ontologies. See [3](#3-topics) and the [reading profiles](#reading-profiles); bodies in
   `schemas/access/`, `schemas/guideline/`, `schemas/ontology/` and `schemas/use-case/`.

## 1. Overview

```
Module A ─▶ ekkodale.gaeco.graph.inbox.app-a ─┐                ┌─▶ ekkodale.gaeco.graph.public.<uc1>.current
Module B ─▶ ekkodale.gaeco.graph.inbox.app-b ─┼─▶ Event Router ─┼─▶ ekkodale.gaeco.graph.public.<uc2>.current
Instance ─▶ ekkodale.gaeco.graph.inbox.core-instance ┘   ▲     └─▶ ...
                                          │
     Access, Guideline, Ontology, UseCase services ─▶ ekkodale.gaeco.core-<service>.public.<x>
```

- **One graph.** The event router keeps one graph of nodes and relations, shared by all use cases.
  It is the only writer of the graph state topics.
- **Modules write into their inbox.** Each module writes what its sources and users say into its
  own inbox topic. The router checks every change against the rights of the use case it comes
  through. It applies the change, keeps a version per node and merges concurrent changes like git.
  It writes nothing back to the module.
- **A use case is a view.** The state topic of a use case gets every node whose classification the
  use case may read, with only the properties it may read. A relation goes to the topic only when
  the use case may read both ends. The rights come from the Access service.
- **What an external module typically does:**
  - it writes graph changes into its inbox;
  - it reads the state topic of one or more use cases;
  - it reads the service topics it needs: guidelines (classifications and properties), access
    rights, use cases and ontologies (allowed relations).

## 2. Onboarding

1. **Register the app with labels.** Your app has one name, its repository name `app-<slug>`: the package id,
   the label `app.client` and the Keycloak client id. Your backend container carries `app.client: app-<slug>`,
   `app.client.secret: ${KEYCLOAK_CLIENT_SECRET}`, `app.client.kafka: "true"` and, if it writes graph
   changes, `app.client.inbox: "true"`; a micro-frontend of the same app carries the same
   `app.client: app-<slug>`. `KEYCLOAK_CLIENT_SECRET` is a field of your package (`secret: true`,
   `generate: true`), so the AppOrchestrator generates it. When it installs your package, the platform
   host creates the Keycloak client `app-<slug>` with that secret, a service account and the client
   scope `kafka`, sets your ACLs and, with `app.client.inbox`, creates your inbox. The value of `app.client` matches
   `^(core|app)-[a-z][a-z0-9]*(-[a-z0-9]+)*$`; the `app.client` value of a registered app is a module, and this full
   id `app-<slug>` names your inbox and your topics, so an app never reaches the topics of a platform service
   `core-<slug>` (e.g. `core-use-case`). Further clients of your app are `app-<slug>-<part>` and get no module
   rights. Slugs are unique across `core-` and `app-`; the AppRegistry reserves yours for your package when you
   publish it, and `graph` and `debug` are reserved.
   Locally, set `KEYCLOAK_CLIENT_SECRET` to your dev secret in `.env`. The client may appear only after your service started: keep requesting the token until it
   works (librdkafka's OIDC login retries by itself) instead of giving up at the start.
2. **Log in to Kafka with SASL/OAUTHBEARER.** Use the OIDC client credentials grant:
   - client id and secret from the env vars `KEYCLOAK_CLIENT_ID` and `KEYCLOAK_CLIENT_SECRET`, which
     your compose file sets in your backend container (`app-<slug>` fixed, the secret from the field
     of the same name);
   - token endpoint `<keycloak>/realms/<realm>/protocol/openid-connect/token`;
   - scope `kafka`.

   The broker checks that the token's audience is `kafka`. It takes your principal from the
   `client_id` claim, so you are `User:app-<slug>`.
3. **You get these ACLs:**

| Resource | Pattern | Operations | Use |
|---|---|---|---|
| Topic `ekkodale.gaeco.graph.inbox.app-<slug>` | literal | Write, Read (only with `app.client.inbox`) | Your graph changes. You cannot create the inbox or change its config. |
| Topic `ekkodale.gaeco.app-<slug>.` | prefixed | Create, Write, Describe, DescribeConfigs, AlterConfigs | Your own topics, owned by you. |
| TransactionalId `app-<slug>.` | prefixed | Write, Describe | Transactional producers. |
| Group `app-<slug>.` | prefixed | Read, Describe | Your consumer groups, e.g. `app-<slug>.state`. |
| Topic `ekkodale.gaeco.<client id>.` for every module with Kafka access | prefixed | Read, Describe, DescribeConfigs (`User:*`, every client) | Read the data products of the apps and their settings. |
| Topic `ekkodale.gaeco.graph.public.<useCaseId>.`, or `ekkodale.gaeco.graph.public.` for all | prefixed | Read, Describe, DescribeConfigs | The state topics of the use cases assigned to you. |

The admin assigns your app its use cases in the PlatformConfig (one, several or all). You see the state
topics of your use cases and no others, and the router accepts your changes only for these use cases;
for another it rejects them ("App app-<slug> is not assigned to use case …"). Without an assignment your app
has no use case. You cannot read the inboxes of other apps.

The bootstrap address and the Keycloak URL come from the platform operator. Locally, the
convention is the env var `KAFKA_ADDRESS`.

## 3. Topics

Every topic has **1 partition**.

| Topic | Writer | Key | Cleanup |
|---|---|---|---|
| `ekkodale.gaeco.graph.inbox.<client id>` | the module (any number of producers) | the (sub-)source, see [4](#keys) | `delete`, never compacted, `retention.ms` = 7 days |
| `ekkodale.gaeco.graph.public.<useCaseId>.current` | event router (single writer) | `node/<id>`, `rel/<s>/<p>/<o>`, `batch/<batchId>` | compacted |
| `ekkodale.gaeco.core-access.public.classificationrights` | Access service (single writer) | `<useCaseId>/<userGroupId>/<classification>` | compacted |
| `ekkodale.gaeco.core-access.public.usergroups` | Access service (single writer) | `<userGroupId>` | compacted |
| `ekkodale.gaeco.core-guideline.public.guidelines` | Guideline service (single writer) | `guideline/<guidelineId>`, `classification/<guidelineId>/<identifier>` | compacted |
| `ekkodale.gaeco.core-ontology.public.ontologies` | Ontology service (single writer) | `<ontologyId>` | compacted |
| `ekkodale.gaeco.core-use-case.public.usecases` | Use Case service (single writer) | `<useCaseId>` | compacted |
| `ekkodale.gaeco.<client id>.*` | your module | yours | yours |

**Compacted** means:

| Setting | Value | Why |
|---|---|---|
| `cleanup.policy` | `compact` | Kafka keeps the latest message of every key. |
| `delete.retention.ms` | `604800000` (7 days) | Tombstones stay 7 days, so a reader stopped for less never misses a delete; one that is further behind reads from the start (see [Reading profiles](#reading-profiles)). A tombstone holds only ids. |
| `segment.ms`, `max.compaction.lag.ms` | `3600000` (1 hour) | A replaced or deleted value is physically gone within about two hours, so a reader that reads a topic from its start reads little history. |

- **Every message holds the full state of its key; a delete is a tombstone.** The topic is the
  current state, not a history. The writing service keeps its history in its own database.
- **The writer owns the config.** Each service creates its topics with these settings and corrects
  them when it starts. If its topic is lost or disagrees with its database, it publishes its state
  again, in one transaction per topic: an upsert per key it has, a tombstone per key it no longer has.
  A reader rebuilding from the start thus ends its rebuild with the whole state.

- **The router owns the inboxes.**
  - The PluginHost creates an inbox with the router's settings when it registers an app with
    `app.client.inbox`.
  - The router checks the config when it starts and whenever it discovers an inbox, and corrects
    it if needed.
  - An inbox is never compacted, because a compacted inbox would drop events of a batch.
  - An inbox is a delivery channel, not a history. The router has applied a batch long before the
    7 days are over. The state topics hold the current graph; a history of the graph is not part
    of this contract.
  - An inbox keeps explicit `NodeDeleted`/`RelationDeleted` events, not tombstones: a delete there
    is a command that needs its fields (`UseCaseId`, `Source`, `Actor`, `BasedOn`, `BatchId`).
- **Service topic events.** Each service package README (`Gaeco.Access.Contracts`, `Gaeco.Guideline.Contracts`,
  `Gaeco.Ontology.Contracts`, `Gaeco.UseCase.Contracts`) describes the bodies in full. In short:

| Topic | Upsert (`ce_type`) | Tombstone (`ce_type`) |
|---|---|---|
| rights | `ClassificationRightsUpserted` | `ClassificationRightsDeleted` |
| user groups | `UserGroupUpserted` | `UserGroupDeleted` |
| guidelines, `guideline/…` | `GuidelineUpserted` (the header: name, version, ...) | `GuidelineDeleted` |
| guidelines, `classification/…` | `ClassificationUpserted` (the classification with all its properties and its `GuidelineId`) | `ClassificationDeleted` |
| ontologies | `OntologyUpserted` | `OntologyDeleted` |
| use cases | `UseCaseUpserted` | `UseCaseDeleted` |

  Deleting a guideline writes a tombstone for its header and one for each of its classifications.

## 4. Message format

### Headers

The headers follow **CloudEvents 1.0, Kafka binary content mode**. Every message carries them,
tombstones included. The values are UTF-8 strings. Everything else is in the body.

| Header | Required | Meaning |
|---|---|---|
| `ce_specversion` | yes | `1.0` |
| `ce_type` | yes | The event type, e.g. `NodeUpserted`. It tells the reader how to read the body. Plain names; the topic already says which contract it belongs to. |
| `ce_id` | yes | A unique id of the event; you choose it, e.g. a GUID. On an inbox the router applies an id once, so resending is harmless. |
| `ce_source` | yes | The writer, as its Keycloak client id, e.g. `app-raumbuch`. Informational only: the router takes the module from the topic. |
| `ce_time` | yes | When the event occurred, RFC 3339 in UTC, e.g. `2026-11-10T09:30:00Z`. Informational only. |
| `content-type` | no | `application/json`. Absent on a tombstone. |

Readers skip a message of a newer contract version quietly: a value under an unknown `ce_type`,
and a tombstone whose key has none of the key shapes of its topic. They also ignore unknown headers
and unknown body properties.

**A tombstone is a message with an empty value (`null`).** Writers give it the same headers as
any other message, with `ce_type` = the `…Deleted` type of its key (e.g. `NodeDeleted` on
`node/…`, `BatchDeleted` on `batch/…`), so it is a valid CloudEvent without data. Readers recognize
a delete by the empty value alone and take the ids from the key; they do not depend on the headers
of a tombstone.

### Body: JSON rules

- **One JSON object per message**, UTF-8. Writers keep text readable where their serializer
  allows it: umlauts and other characters of the Basic Multilingual Plane stay as they are. The
  gaeco packages write a character outside it, e.g. an emoji, as the JSON escape of its UTF-16
  surrogate pair. Readers accept any valid JSON escape.
- **Property names are PascalCase.** Write them exactly; the gaeco readers match them case-insensitively.
- **Null properties are omitted.** An absent property means null. Inside a map such as `Values`,
  a `null` entry is written and means "explicitly empty".
- **`false` and `0` are written**, never omitted.
- **Ids are JSON strings.** GUIDs are written lower-case with hyphens
  (`3fa85f64-5717-4562-b3fc-2c963f66afa6`). `Version` and `BasedOn` are JSON integers (64-bit).
- **Property values are strings or `null`**, whatever the guideline's `StorageType` is. The router
  does not check value formats. Recommended: invariant formats, i.e. `.` as the decimal separator,
  `true`/`false` and ISO 8601 dates.
- **Size:** keep a message under 1 MiB; the router rejects larger ones.

### Keys

- **Inbox: the key is the (sub-)source.** Use `Source` when it is set, otherwise the module name.
  - With one partition the key has no effect, and the inbox is not compacted.
  - The key is fixed now so that partitions can be added later without breaking writers. A batch and
    its `BatchCompleted` then stay in one partition.
  - Do not use the `BatchId` as the key: successive batches of a source could then be reordered.
- **State topics:** `node/<nodeId>` and `rel/<subject>/<predicate>/<object>`.
  - `batch/<batchId>` is used by `BatchApplied`, see [6](#6-reading).
- **Service topics:** see [3](#3-topics).
- **Keys with several parts** (state topics, rights, guidelines):
  - Each part is percent-encoded: every byte of its UTF-8 form except `A-Z a-z 0-9 - _ . ~` becomes
    `%XX`, with upper-case hex (Python: `urllib.parse.quote(part, safe="")`).
  - So a predicate URI or an identifier never adds a `/`. Split a key at `/`, then decode each part.
  - A GUID has nothing to encode.

## 5. Writing graph changes

The router takes the **module** from the inbox topic. The ACLs make it unforgeable. The body names
the use case and, optionally, a sub-source.

### Fields of every inbox event

| Field | Type | Required | Meaning |
|---|---|---|---|
| `UseCaseId` | string (GUID) | yes | The use case the change comes through (id of the Use Case service), lower-case with hyphens. Its rights decide whether the change is accepted. |
| `Source` | string | no | A sub-source within the module, e.g. an import source id. The router builds the **effective source** `<client id>/<Source>` from the module of the inbox, or just `<client id>` without it. Existence, values and relations are kept per effective source. |
| `Actor` | string | no | The Keycloak `sub` of the user who made the change. Absent for machine imports. The router records it but does not check it. |
| `BatchId` | string | in a batch | The batch the event belongs to. Absent for a single change. |
| `BasedOn` | integer | no | The `Version` of the node state you saw (for a relation, the version of the subject). The router then checks for conflicts against everything changed since that version. Without it, against what you said yourself last time. |

### Three rules

The same for every writer, an importer as well as an app with users:

1. **A snapshot batch is complete.** What a snapshot batch no longer contains (a node, a relation, a property
   of a node) the source withdraws.
2. **A change contains only what changes**, alone or in a change batch. The properties listed in
   `Values` are set, `null` meaning "the field is empty". A `Status` is a change like a value.
   Everything else stays as it is.
3. **`…Deleted` withdraws your own statement**, like leaving it out of a snapshot batch, for one node or
   relation.

### Event types

| `ce_type` | Fields besides the common ones | Meaning |
|---|---|---|
| `NodeUpserted` | `NodeId`, `Classification` (guideline classification `Identifier`; a node is never reclassified), `Values` (property `Identifier` → string or `null`), `Status` (optional, not in a snapshot batch: `Archived` or `Active`) | Sets the listed values. Without `BasedOn` it also says "this node exists": it creates the node if it is missing and records that you know it. With `BasedOn` it changes an existing node. `Status`: see below. |
| `NodeDeleted` | `NodeId` | Withdraws that you know the node, and your values of it. Once no source knows the node, it is deleted. |
| `RelationUpserted` | `Subject`, `Predicate` (full URI of the ontology object property), `Object`, `Status` (optional, not in a snapshot batch: `Archived` or `Active`) | Asserts the relation. `Status`: see below. |
| `RelationDeleted` | `Subject`, `Predicate`, `Object` | Withdraws your assertion. The relation is gone once nobody asserts it. |
| `BatchCompleted` | `BatchId`, `Mode` (`Snapshot`, the default, or `Changes`), plus the common fields of the batch | Ends a batch. |

### Withdraw or archive

They differ when several sources know a node. Example: room 1.04 comes from an Excel and an IFC
import.

| | Withdraw | Archive |
|---|---|---|
| How | Leave it out of a snapshot batch, or `NodeDeleted` | `NodeUpserted` with `"Status": "Archived"`, normally with `BasedOn` |
| What it says | "My data no longer contains it." A statement of a source about its own data. | "It no longer exists." A decision about the real world, typically a user's. |
| The node afterwards | Stays active while another source knows it. Deleted for good once none does (see [Deleting](#deleting)). | Archived (`Cause: Manual`) for everyone, even while sources still deliver it. |
| Values | The withdrawing source's values go; the values of the others take effect. | All values are kept. |
| Back | A later delivery of the id creates it anew, at version 1. | Only through the archiver, with `"Status": "Active"`. A source that changes an archived node opens a conflict. |

### Deleting

`NodeDeleted`, or leaving the node out of a snapshot batch, withdraws the sender's statement. While
another source still knows the node, only the sender's contribution goes. When no source knows it
any more, it is deleted for good, even if it was archived by hand: the node and every relation from
and to it leave the graph, its open conflicts are closed, and every use case that could read the node
or a relation gets its tombstone (`NodeDeleted`, `RelationDeleted`). A relation that disappears
changes its subject, as always: the subject at the other end gets a new version. A later delivery of
the same id, from any source, creates a new node at version 1. Deleting a use case withdraws every
source that delivered through it, with the same rule: a node no other source knows is deleted for
good, a node another source knows loses only those contributions.

Relations work the same way. Withdraw with `RelationDeleted` or by leaving the relation out of a
snapshot batch: it stays while another source asserts it, and is gone (a tombstone) once none does. Remove it for everyone with
`RelationUpserted` and `"Status": "Archived"`, normally with `BasedOn`: it is gone (a tombstone) even
while sources still assert it; the remover does not assert it with this. Only the remover brings it
back, with `"Status": "Active"`, which also asserts it. Anyone else sending `"Status": "Active"`, or a
source asserting it that did not before, opens a conflict and the relation stays removed; a source that
asserted it already, e.g. a repeated import, changes nothing.

**Two apps can change the same node at the same time.** Conflicts are checked per property. On a
node at version 5, app A sets `Prop1` and app B sets `Prop2`, both with `BasedOn: 5`: both are
applied. If B also sets `Prop1`, that is a conflict: A's value stays, the rest of B's change is
applied, and the router keeps an **open conflict**, which an admin decides in the router UI
([conflicts](#conflicts)).

### Batches

A **batch** is a group of events of one effective source in one use case that the router applies
together. There are two kinds:

| | Snapshot batch (`Mode: Snapshot`, the default) | Change batch (`Mode: Changes`) |
|---|---|---|
| For | Imports | Changes collected by an app, e.g. one value set on 50 selected rooms, or several nodes created at once |
| Contains | The complete state of the source | Only changes, as single changes would; `BasedOn` and `Status` allowed |
| What it leaves out | Withdrawn | Unchanged |
| An empty batch | Removes the source from the use case | Does nothing |

Both kinds:

- **One batch is one Kafka transaction.**
  - Every event of the batch carries the same `BatchId` (a new id per attempt), `UseCaseId` and
    `Source`.
  - The last message is `BatchCompleted` with the `BatchId` and the `Mode`. Then commit.
  - Put exactly one batch into a transaction, nothing else.
- **All or nothing.** If one event of the batch breaks a rule ([below](#what-the-router-rejects)),
  the whole batch is rejected and nothing of it is applied. A conflict does not reject a batch: the
  value in effect stays and the router keeps an open conflict.
- **One fan-out.** The router writes the result of a batch to the state topics in one transaction.
- **To abort a batch, abort the transaction.** Readers with `read_committed` never see it.
- **The router applies a batch only once it has read its `BatchCompleted`.** Do not commit a batch
  without it. (Kafka does not show a reader where a transaction ends, and several producers may
  write into one inbox at the same time.)

In a snapshot batch, for each node its `Values` are the source's complete values; a property left out is
withdrawn, and the value of another source that still has one takes effect.

### Single changes

A **single change** is one event without `BatchId`, e.g. a user's edit. It needs no bracket. The
router applies it at once.

- **How to send it:** either as a one-message transaction, or with a plain idempotent producer
  (`enable.idempotence=true`).
- **Several changes that belong together:** send them as a change batch.

### Producer settings

- **Use one fixed `transactional.id` per writer:** `<client id>.<purpose>`, e.g. `app-excel-import.import`.
  - Two producers with the same id cannot write at the same time: Kafka fences the older one.
  - On a restart, `initTransactions` aborts the batch the crashed instance left open.
  - Do not generate a new id per start. A transaction left open by a crash would otherwise block the
    inbox until it times out.
- **Set `transaction.timeout.ms` for long batches.** The client default is 60 s. The broker allows up
  to 15 minutes (Kafka's default `transaction.max.timeout.ms`). A batch that is not committed in
  that time is aborted by the broker and stays invisible. There is no other deadline: the router
  never waits for a batch.
- **An open transaction holds back everything behind it in your inbox,** single changes included.
  `read_committed` readers stop at the first open transaction. Keep batches as short as possible.

### What the router rejects

- **The body is invalid:**
  - the message is larger than 1 MiB;
  - the body is not valid JSON for its type;
  - an id (`ce_id`, `Source`, `Actor`, `BatchId`, `NodeId`, the relation ends, `Predicate`,
    `Classification`) holds a control character (U+0000 to U+001F) or is longer than 512 bytes
    (UTF-8);
  - a required header or field is empty (`ce_id`, `UseCaseId`, `NodeId`, `Classification`, the
    relation ends, `Predicate`);
  - a `BatchCompleted` has no `BatchId`;
  - an event of a snapshot batch carries `BasedOn` or `Status`. Changes based on a version, and archiving,
    go as single changes or in a change batch.
- **The use case is wrong:**
  - the use case does not exist, e.g. a `UseCaseId` that is no GUID;
  - the use case is not assigned to the sending app (its client may not read the use case's state
    topic). This applies to every event, withdrawals included;
  - the events of one batch differ in `UseCaseId` or `Source`.
- **Unknown model:**
  - no guideline defines the classification;
  - a property in `Values` is not assigned to the classification (unknown property);
  - a relation the ontologies do not allow: its `Predicate` is no object property of any ontology, or
    the classification of its subject is not in the property's domain, or that of its object not in its
    range (the class itself or a subclass). Checked once the router knows both ends: an object your
    batch creates later is checked then; one that arrives with a later unit is not. Withdrawing or
    removing (`Status: Archived`) a relation is not checked against the ontologies. The router waits
    for its ontology projection to catch up, not for a given ontology: while the ontology of a
    predicate is not uploaded (on a new platform, the base models IFC 4.3, IBPDI, Brick and gaeco
    links), every relation with it is refused. An admin uploads them before the first import.
- **Rights of the use case:**
  - `NodeUpserted` needs Write on the classification and on every listed property;
  - `RelationUpserted` needs Read on the classifications of both ends and Write on at least one.

  Withdrawing needs no right: a writer may always take back its own statement while the use case is
  assigned to it. Once the use case is withdrawn from the app, what it wrote there stays until the
  use case is deleted. `Status` needs Write on the classification of a node; on a relation, the
  rights of `RelationUpserted`.
- **Graph rules:**
  - a reclassification;
  - `BasedOn` on an unknown node;
  - `RelationUpserted` with an unknown subject.

A rejected batch is rejected entirely, with up to 50 reasons. A batch whose states the router
cannot store or send for the same lasting reason (e.g. a state larger than the broker accepts) is
rejected after three attempts, with that error as the reason. A message without `ce_type`, or with
an unknown one, is skipped and counted, not rejected.

**Rejections and open conflicts are visible only in the router UI** (batches, rejections, conflicts).
There is no return channel. A single change is echoed on the sender's use case state topic, as the
node state with `CausedBy` = its `ce_id`, also when nothing changed or the change was rejected. A
`NodeDeleted` that deletes the node for good has no node state left to echo: the tombstone
`node/<id>` on that topic confirms it, without `CausedBy`. The sender only learns from this that the
change was handled.

### Conflicts

A change that meets a newer one is not rejected: what is in effect stays, the rest of the change is
applied, and the router keeps an open conflict. It names its kind (a value, the archive of a node, a
relation), what was in effect (`Current`), what the sender wanted (`Other`) and what the change was
based on. An open conflict closes when

- its sender sends what is in effect, withdraws its value or assertion, or sends a new value that is
  applied;
- another change replaces the value, the archive or the relation;
- an admin decides it in the router UI.

**A decision is a change of the router and reaches every module like any change.** The admin picks
which side wins. The router applies it on the node's current version, checked against the rights of
the sender's use case, and publishes it on the state topics: every use case that may read what
changed gets the new state, with `CausedBy` = the id of the decision. There is no separate message
for it, and nothing goes to the sender's inbox.

| Wins | Value | Archive | Relation |
|---|---|---|---|
| `Current` | Nothing changes. | Nothing changes. | Nothing changes. |
| `Other` | The sender's value is set, or withdrawn, as the sender's source, so the sender may withdraw it later. | The node is archived or restored as the sender's source, so the sender may restore what is archived for it. | Asserted, withdrawn or removed as the sender's source. |

When `Current` wins, the sender's use case gets the node's state again (for a relation, its
subject's), as after a single change that changed nothing. For a value the admin may also set a value
of their own, with source `core-event-router`. The decision's actor is the admin's `sub`. Treat a decision as
any state: replace what you hold.

## 6. Reading

### State topic events

| `ce_type` | Key | Body |
|---|---|---|
| `NodeUpserted` | `node/<id>` | `NodeState`: `NodeId`, `Classification`, `Version` (+1 per applied change), `Status` (`Active`/`Archived`), `Archived` (`By` effective source, `At`, `Cause`: `Manual`; only when archived), `Values` (the properties this use case may read: a string, `null` for "explicitly empty", absent when no source sets it), `Sources` (property → effective source of the value), `CausedBy` (batch id or the `ce_id` of a single change) |
| `RelationUpserted` | `rel/<s>/<p>/<o>` | `RelationState`: `Subject`, `Predicate`, `Object`, `Version` (of the subject when the relation last changed), `CausedBy` |
| `NodeDeleted` | `node/<id>` | tombstone (`null`) |
| `RelationDeleted` | `rel/<s>/<p>/<o>` | tombstone (`null`) |
| `BatchApplied` | `batch/<batchId>` | `BatchId`, `App`, `Source`, `Nodes`, `Relations`, `Conflicts`. Written in the same transaction as the batch's fan-out. It tells the writer of a batch that the batch is visible in this use case; other readers can skip it. |
| `BatchDeleted` | `batch/<batchId>` | tombstone (`null`) |

- **When tombstones are written:**
  - a relation gets a tombstone when no source asserts it any more, or when it is removed
    (`"Status": "Archived"`);
  - a node gets one when no source knows it any more, and so does every relation from and to it;
  - every key of a use case gets one when the use case loses the right to read it, or when the use
    case is deleted.

  Archiving a node (`Status: Archived`) does not tombstone it. Take the ids of a tombstone from its
  key. A node id that comes again after its tombstone is a new node, starting at version 1.
- **Relation ends may arrive later than the relation, or in another transaction.** Keep a relation
  until both ends exist, and show it only while both ends are `Active`.
- **The state topics are single-writer.** The router writes them with one fixed `transactional.id`.
  The fan-out of one batch, or of one rights change, is one transaction.

### Compacted topics

Every topic you read is compacted ([3](#3-topics)). That has two consequences:

- **Per key, only the latest message is guaranteed.** Earlier states of a key may be gone.
- **There is no order between keys you can rely on.** After compaction, a message stays where it
  was written. A classification that did not change since version 1 of its guideline comes before
  the header of version 3. A relation may come before its ends. So every message is complete on its
  own: store it by its key, don't require its parent to be there first, and don't use foreign keys
  that assume an order.

### The catch-up rule

On a topic with one writer at a time, every transaction you have seen is complete once you have
read to the end of the committed data. That is the partition EOF under `read_committed`
(position = last stable offset).

- **Before that point,** a poll may have cut a transaction in half. Apply in chunks as you like.
- **Wait until you have caught up** before you do anything that needs completeness, such as
  reporting "up to date", running cross-checks, or recomputing derived data.
- **This applies to the state topics and to the service topics.** It does not apply to the graph
  inboxes, which have several writers; that is why they keep `BatchCompleted`.

### Reading profiles

Always set `isolation.level=read_committed`. Readers never produce to these topics.

**Basic:** Kafka manages the read position.

- Use a consumer group `<client id>.<purpose>` with `auto.offset.reset=earliest`, and commit after
  you have applied the messages.
- Upsert by key, and delete by key on a tombstone.
- **If your own data is lost,** clear your store, reset the group to the earliest offset (or use a
  new group id) and read again.
- Tombstones are kept for the topic's `delete.retention.ms` (7 days). **If your stored position is
  behind the end and older than the topic's `delete.retention.ms` (`offsetsForTimes`), read from
  the start:** clear your store and reset the group to the earliest offset, as above.
- If a topic is recreated, Basic does not notice. Use Robust if that matters.

**Robust reader:** your database manages the read position. The gaeco projection packages follow
these rules, the same in every package; a reader of your own needs rules 1 to 10.

1. **Reading.** `isolation.level=read_committed`, `auto.offset.reset=error` (`none` in the Java
   client), `enable.partition.eof=true`, `enable.auto.offset.store=false`,
   `fetch.queue.backoff.ms=0`, `fetch.wait.max.ms=5000`, `client.id` = your consumer group. Assign
   partition 0 of a service topic yourself. The graph state topics are read by subscribing to
   `GraphTopics.CurrentPattern` in your consumer group (cooperative-sticky): the broker shows you only
   the use cases assigned to you,
   and a use case assigned later appears with the next topic refresh. Send the client's logs and errors to your
   logging. The broker answers a fetch as soon as data arrives, so the long wait only means fewer
   empty answers; you are at the end once your position equals the high watermark of the last fetch
   answer (the end event comes only with the next empty answer). No admin client of its own: take
   offsets from the consumer's own methods (watermarks, `offsetsForTimes`). Only the topic id
   (`DescribeTopics`) and `delete.retention.ms` (`DescribeConfigs`) need the admin API; use it on the
   consumer's own connection (.NET: `DependentAdminClientBuilder(consumer.Handle)`). Such a request
   may wait behind a held fetch, up to `fetch.wait.max.ms`; that is fine, because the reader asks only
   when it starts reading a topic (rule 3). A client without the admin API on the consumer's
   connection (e.g. Python confluent-kafka 2.16: no `describe_topics`/`describe_configs` on a consumer,
   no topic id in its metadata) opens a short-lived admin client when it starts reading a topic,
   before the consumer fetches, and closes it right after.
2. **Position.** Store per topic and partition the next offset, the **topic id**, a generation and a
   rebuild mark, in the same transaction as the data. Save only if the stored offset is still the
   one the batch started from; otherwise roll back and start over. So two readers on one database
   never both apply a batch.
3. **Resume or rebuild.** When you start reading a topic (at start, after a restart, and for a use
   case or a topic that appears later), get its topic id (`DescribeTopics`) and its first and end
   offsets (watermarks), as rule 1 says. Resume only with the same topic id and an offset between
   those two; otherwise rebuild. Do not compare the topic id while you read, and never on a timer: a
   topic recreated empty or shorter than your position fails the next fetch (offset out of range),
   and a deleted topic reaches the client's error handler once the client stops waiting for it
   (`topic.metadata.propagation.max.ms`, 30 s); both restart the reader, which then compares the
   topic id. The gap: a topic deleted and recreated within that time and filled past your position
   is read on at the old offset. A topic that does not exist is looked for again after 1, 2, 4 … up
   to 60 s, only while it is missing.
   **If your stored position is behind the end and older than the topic's `delete.retention.ms`,
   rebuild:** compaction may have removed tombstones you have not read. Read the setting
   (`DescribeConfigs`, as rule 1 says) and ask the consumer's `offsetsForTimes` for the first offset
   at or after now minus that setting; no offset, or one after yours, means unread messages are
   older. A position at the end has missed nothing, however old. Every app has `DescribeConfigs` on
   the platform topics; where it is missing, the packages skip this check and log a warning.
   **Graph state topics** (`Gaeco.Graph.Projection`) take `delete.retention.ms` from the contract
   (7 days, `GraphTopics.StateConfigs`) instead of `DescribeConfigs`, and ask for the topic ids and
   `offsetsForTimes` of all topics assigned together, in one request each. The
   rebuild keeps the rows visible and notifies as it reads (an unchanged row is no change); a
   tombstone read during it deletes nothing but takes the row out of the generation, so deletes come
   only at the end, net (rule 8), and the state before the rebuild needs no table of its own. An
   interrupted rebuild resumes at the stored position. A topic you no longer see (use case withdrawn,
   topic deleted or lost) is revoked: hide its use case and keep its rows and position; when it is
   assigned again, read on by these rules. Delete its rows only once the use case no longer exists:
   the packages take that from the use case projection (`Gaeco.UseCase.Projection`), which has lacked
   it for 5 minutes while caught up; a single tombstone can be missed, the state cannot. A use case
   whose topic you still read is emptied by the router on that topic.
   An interrupted rebuild resumes while it started less than `delete.retention.ms` minus an hour
   ago: compaction keeps a tombstone that long after it removed the key's earlier states, so
   nothing the rebuild has read was removed. An interrupted removal of a use case's data counts as
   no position: rebuild.
4. **Batch.** Apply what you have fetched (the packages: up to 2000 messages or 16 MB) in one
   database transaction over all topics. Per key, the last message of the batch counts.
5. **Decoding.** The type comes before the key: a message of a newer contract version (a value under
   an unknown `ce_type`, or a tombstone whose key is no key of the topic) is skipped quietly, whatever
   its key. A `null` value is a tombstone, whatever its `ce_type`. The key is the identity: an id
   missing from the body comes from the key; a body that names another id than its key, or an upsert
   whose key is no key of its type, is skipped and logged as an error. A body without `ce_type`, or
   under a type of this contract that has no body on the topic (e.g. a tombstone type such as
   `NodeDeleted`), is malformed: skipped and logged as an error. Any failure to decode skips only that
   message; only a failure to write restarts the reader.
6. **Writing.** Upsert by key, set-based. An upsert with unchanged content is no change; it only
   takes the current generation. Compare what you project, not the body as written: the order of the
   body's properties and properties you do not project make no difference. The service projections
   store per row `content_hash`, the SHA-256 of the projected content as JSON, and compare it, also at
   the end of a rebuild; the graph projection compares its columns.
7. **Change notifications** (if you react to changes): once per topic and batch, after saving, in
   the same transaction; no notification without a change. Compare the last message per key with
   what you stored before: an upsert that changes nothing, or a tombstone of a key you don't have,
   is no change. The packages keep one list per kind of change (e.g. upserted nodes, deleted nodes),
   each in message order; the order between kinds within a batch is not kept, and each key appears in
   one list at most, with its last message of the batch. A notification is a fact about its own key.
   A batch may hold part of a transaction, so a question across keys (e.g. does another guideline
   still define this classification identifier, does any classification still use this property) is
   answered once caught up (see [the catch-up rule](#the-catch-up-rule)), against the stored data,
   never per batch; so is anything destructive that follows from it.
8. **Rebuild.** Read the topic from its first offset under a new generation, with no notifications.
   At the end of the committed data, delete what has an older generation (in blocks, e.g. 1000 per
   transaction with keyset paging) and notify, per key, only the **net change** against your state
   before the rebuild. A topic keeps up to an hour of uncompacted history: a key may have been
   deleted and recreated in it. Keep the state before the rebuild in your database, so a crash in
   between loses nothing. **Never apply an empty topic over existing data:** if you reach the end
   without having read a message, keep your data and wait.
9. **Progress.** You are caught up only while your saved position is the end of the topic: before
   saving a batch you are not, and at the end you save the end offset, past the commit marker. Your
   position is the offset saved with your data; pending = end offset minus position. Commit the
   saved position to your consumer group for monitoring only, never to resume
   (`enable.auto.commit=true`, store the offset after each save), so the group lag shows 0 at the end.
10. **Errors.** Restart with a growing delay up to 60 s; show the last error.
11. **Schema** (the packages). Tables `{prefix}{entity}` in snake_case with EF's default constraint
    names. Text keys (URIs, identifiers) in `COLLATE "C"`, GUID ids as `uuid`, JSON as `jsonb`; in
    the service projections `content_hash` not null (rule 6). No foreign keys: there is no order
    between keys. Indexes follow the queries.
12. **Database** (the packages). PostgreSQL only.
13. **API** (the packages). `AddXProjection<TDb>(…)`, `AddXProjectionHandler<H>()`,
    `ApplyXProjection(prefix, schema)`, untracked `IQueryable`s, `IXProjectionProgress`; for tests only,
    `Testing.IXProjector.ApplyAsync(…)`, registered by the tests with `Testing.AddXProjector<TDb>()`
    (a service does not register it), which applies one message as the reader would (with the
    message's ids; the graph projection, which reads a topic per use case, also takes the use case:
    `ApplyAsync(useCaseId, stateEvent)`). `ConfigureKafka` adds the login and may tune buffer sizes; the
    reading settings of rule 1 (isolation level, offset reset, partition EOF, offset store and commit,
    ids, fetch wait and backoff) are applied after it, so it cannot change them. A handler gets
    `OnBatchAppliedAsync` with the changes of rule 7 and `OnCaughtUpAsync` for what needs completeness.
    The service contract packages (`Gaeco.Access.Contracts`, `Gaeco.Guideline.Contracts`, `Gaeco.Ontology.Contracts`, `Gaeco.UseCase.Contracts`)
    share one API: `XEventKeys` builds the keys and reads them with `TryParse…` (never throws),
    `XEventHeaders.Create(type, source, time, tombstone = false)`,
    `XEventJson.Serialize`/`SerializeToUtf8Bytes`, `Deserialize<T>` and `Read(key, type, value)`, which
    applies rule 5 and returns null for a message to skip quietly.
14. **One reader per database.** Rule 2 enforces it.
15. **Documentation.** One README layout per package; it states the current behaviour only.

**Service topics** have no end markers: no `BatchCompleted`, no `GuidelinePublished`.

- One action of a service (e.g. one guideline upload) is one transaction of its single writer.
  Apply it per the catch-up rule: once you have caught up, you hold the whole action.

### Reader rules per topic

What a reader does beyond the rules above, the same way the gaeco packages do it:

- **Graph state topics.** One per use case, `GraphTopics.Current(useCaseId)`. Subscribe to
  `GraphTopics.CurrentPattern`: the topics you see are the use cases assigned to you, and a use case
  assigned later appears with the next topic refresh. A topic you no longer see (use case withdrawn,
  topic deleted or lost) is revoked: hide the use case (stop showing and writing it) and keep what you
  hold of it; read on when it is assigned again. Delete what you hold of a hidden use case, with the
  deletes notified, only once the use case no longer exists on the use case topic (for some minutes,
  while you are caught up there). `batch/…` keys are
  for the writer of the batch. A `NodeState` with a missing or empty `Classification` or `Status` is
  skipped.
- **Access rights.** Leave out an entry without a property identifier, or with a right other than
  `Read` or `Write` (it belongs to a newer contract version). Within one message, the strongest
  right per property counts (`Write` over `Read`). An upsert with no right left is a delete of its
  key. A user's right on a property is the strongest right of any of their groups.
- **Ontologies.** An empty `Name` is the ontology id. A class or predicate listed twice keeps its
  first entry, and so does a predicate's relation.
- **Guidelines.** A `ClassificationUpserted` with `ReferencedOnly` (the guideline does not list the
  classification in its domain) is not projected; it removes the classification like a tombstone.
  Every classification embeds the property and property-set definitions it uses; a reader that stores
  each definition once per guideline keeps the last copy written. That is correct once caught up: the
  Guideline service sends every classification that uses a changed definition again, in the same
  transaction. Whether a classification identifier is still defined by another guideline, or a
  property still used by any classification, is a question across keys (rule 7).

## 7. Limits

1. **No error channel back to the modules.** Rejections and open conflicts are visible only in the
   router's debug plugin; a decided conflict reaches the modules on the state topics
   ([conflicts](#conflicts)).
2. **No history.** The state topics hold the current graph; who changed what and when is not part of
   this contract.
3. **Inboxes are readable by every app.** The Read ACL on `ekkodale.gaeco.` lets every app with Kafka
   access read every inbox: unfiltered changes, outside any use case's rights.
4. **One partition per topic.** The inbox key is the (sub-)source, so more partitions would not change
   what writers send.
