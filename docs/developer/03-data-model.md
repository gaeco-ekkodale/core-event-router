# Data model

## Graph

One graph for all use cases; a node's identity is its `NodeId`. Per node: classification, version
(+1 per applied event that changes something), status (`Active`/`Archived` with who, when, why), the
sources that claim it (since when), their provenance, and per property the current value,
`lastChangedVersion`, who set it, and per source its last delivered value with the node version of
the delivery. Per relation the sources that claim it, their provenance, who removed it by hand and
when, and the subject's version when it last appeared or disappeared. Plus the open conflicts.

The graph lives in Postgres. The router holds only what a step is working on (see [Memory](07-memory.md)).

### Provenance

Per source the router records through which use case it claimed a node or relation (column
`provenance`, tokens `{useCase}␟{source}` with a GIN index, the use case lower case with hyphens; the
last delivery counts), and in `source_use_case` through which use cases a source delivered at all.
This serves two things only: a snapshot replaces what its source delivered through its use case, and
a deleted use case withdraws its sources. Provenance never decides who sees a node. A
`NodeUpserted` with `BasedOn` does not claim the node and leaves no provenance, only its values.

### Existence and archive

- **Existence** comes from `NodeUpserted` without `BasedOn`: the source joins the existence, a new
  node gets version 1.
- `NodeDeleted` and a snapshot that leaves the node out take the source out of the existence and
  withdraw all its values, also with `BasedOn`. If no source is left, the node is deleted (see
  [Deleting](#deleting)).
- `Status: Archived` archives by hand (`Manual`), for everyone, even while sources deliver it. With
  `BasedOn` it is checked like a value: if a property changed after it, an `archive` conflict arises
  and the node stays active.
- `Status: Active` restores a node archived by hand, but only by whoever archived it. If someone else
  restores it or changes values of a node archived by hand, it stays archived and an `archive`
  conflict arises (one per node and sender).
- Archived nodes keep values and contributions. Nothing cascades along a structure.
- A relation exists while a source claims it and nobody removed it by hand. `RelationDeleted` and a
  snapshot that leaves it out withdraw only the source's claim; once no source claims it, it is gone
  (tombstone).
- `RelationUpserted` with `Status: Archived` removes an existing relation by hand, for everyone, even
  while sources claim it; the sender does not claim it by that. The claims stay.
- `RelationUpserted` with `Status: Active` brings it back, but only by whoever removed it, and claims
  it. Otherwise it stays removed: the claim is recorded, and a `relation` conflict arises (one per
  relation and sender) when someone else sends `Status: Active` or a source claims it that did not
  claim it before. A source that already claimed it (a repeated import, say) changes nothing.
- When a relation appears or disappears, its subject changes (version +1).

### Deleting

When, after a `NodeDeleted`, a snapshot or the deletion of a use case (see
[Deleted use cases](01-architecture.md#deleted-use-cases)), no source knows a node any more, it is deleted for good,
even if it was archived by hand. While another source knows it, only the sender's contribution goes.

- Its open conflicts are closed, every relation from and to it leaves the graph, then the node
  itself; saving deletes their rows. A relation that disappears changes its subject as always: the
  subject at the other end gets a new version.
- Every use case that could read the node or one of the relations gets a tombstone (`NodeDeleted`,
  `RelationDeleted`), before the unit's states.
- What deleting reads (all relations at the node, their subjects, the classifications of their
  objects) the router loads beforehand.
- A later delivery of the same id, from any source, creates a new node with version 1.

### Merging

With `BasedOn`, per property: `lastChangedVersion <= BasedOn` → apply; changed after it with the same
value → nothing to do; changed after it with another value → **open conflict**, the current value
stays. The other properties of the change are applied: if A sets `Prop1` on version 5 and B sets
`Prop2` on version 5, both apply. Likewise:

- `Status: Archived` with `BasedOn`, when a property changed after it → `archive` conflict.
- `RelationDeleted` or `Status: Archived` against a relation that (re)appeared after `BasedOn`, and
  `RelationUpserted` against one that disappeared after `BasedOn` → `relation` conflict, the
  relation stays as it is.
- `NodeDeleted` with `BasedOn` against an own value that changed after it → `value` conflict, marked
  as removed; the value stays.

Without `BasedOn` the base is the source's own last delivery:

- If the source delivers the same value as last time, everything stays.
- If another source set the current value after that delivery (or there is no delivery and another
  current value), and the new value differs, an **open conflict** arises. The current value stays;
  the delivery is recorded as the source's last value.
- Otherwise it is applied.

If a source withdraws its value (property missing in the snapshot, `NodeDeleted`) and it had set the
current value, the most recent remaining contribution of another source (by delivery version)
applies; otherwise the value disappears. The same value as the current one changes nothing and
raises no version.

### Open conflicts

All conflicts are in the table `conflict` (kind `value`, `archive`, `relation`; status `open`,
`resolved`, `superseded`; `caused_by` = batch or event). Conflicts are global: two writers of
different use cases changing the same property on an outdated version conflict just like two of the
same one. `use_case_id` is the sender's use case. Nothing goes back into the sender's inbox. An open
conflict closes when

- its sender now delivers the current value, withdraws its value or its claim of a removed relation,
  or delivers a new value that is applied (`resolved`, by actor or sender);
- an admin decides it in the debug UI (`resolved`, by the admin's `sub`, see below);
- another change changes the property, archives or restores the node, or makes the relation appear
  or disappear (`superseded`).

**Deciding.** The admin chooses which side wins: `current` (what applies) or `other` (what the sender
wanted), for values also a value of their own. The decision is a single change of the router (module
and source `core-event-router`, type `Resolve`, actor the admin's `sub`) on the node's current
version, checked against the rights of the sender's use case, and goes like any change onto the state
topics, to every use case that may read what changed, with `CausedBy` = its id; so the sender sees it
too. `other` writes what the sender wanted (value, removal, status, relation) as the sender's source,
without claiming the node, so it stays theirs. An admin's own value applies with source
`core-event-router`. `current` changes nothing and raises no version; the sender's use case gets the
node's state (for a relation, its subject's) once more.

## Database

PostgreSQL, database `eventrouter_v3`, migrated at start (EF Core migrations in
`Server/Api/Data/Migrations`). The migrations create the whole schema, including the tables of the
projections (`usecase_*`, `guideline_*`, `access_*`, `ontology_*`).

Use case ids are `Guid` in the router and `uuid` in all tables (`use_case_id` in `batch`, `conflict`,
`outbox`, `use_case_deletion`, `source_use_case`, `published_right`, `fanout_task`; `batch.use_cases`
as `uuid[]`), as in the projections' tables. A use case is text only at the edges: in the state
topic's name, in the provenance tokens and in query parameters of the debug API, where an id that is
no GUID finds nothing.
