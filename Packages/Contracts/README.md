# Gaeco.Graph.Contracts

The Kafka contract of the gaeco graph as .NET types: what a module writes into its inbox, and what
the event router writes on the state topic of each use case. The rules are in the
[event contract](https://github.com/gaeco-ekkodale/core-event-router/blob/main/docs/developer/06-contract.md) (`docs/developer/06-contract.md` in the core-event-router repository); the JSON Schemas of every
body are in `docs/developer/schemas/`. Any Kafka client in any language works with the same JSON.

| Type | What |
|---|---|
| `GraphTopics` | Inbox `ekkodale.gaeco.graph.inbox.{module}` and state topic `ekkodale.gaeco.graph.public.{useCaseId}.current` (`Current(Guid)`; `TryParseCurrent` reads the use case back), patterns that match their names (`InboxPattern`, `CurrentPattern`) and their settings (`InboxConfigs`, `StateConfigs`, `Partitions`). A reader subscribes to `CurrentPattern`: the broker shows a client only the state topics of the use cases assigned to it. |
| `GraphHeaders` | The CloudEvents headers (`ce_specversion`, `ce_type`, `ce_id`, `ce_source`, `ce_time`, `content-type`): `Create` writes them, `TypeOf`, `IdOf`, ... read them. |
| `GraphEventTypes` | The values of `ce_type`. A tombstone carries the `…Deleted` type of its key: `NodeDeleted`, `RelationDeleted`, `BatchDeleted`. |
| `GraphKeys` | Inbox key (`ForInbox`: the sub-source, or the module) and state keys `node/…`, `rel/…`, `batch/…` with percent-encoded parts; `TryParse` for tombstones. |
| `GraphSources` | The effective source `{module}/{Source}`. |
| `GraphJson` | The JSON options (PascalCase, nulls omitted, case-insensitive reading; text of the Basic Multilingual Plane unescaped, other characters such as emoji as the escape of their surrogate pair), `ReadState` for a state message with the key rule, and readers by event type. |
| Inbox bodies | `NodeUpserted`, `NodeDeleted`, `RelationUpserted`, `RelationDeleted`, `BatchCompleted` (`BatchMode`); `UseCaseId` is a `Guid`. |
| State messages | `NodeState` (`NodeStatus`, `ArchiveInfo`, `ArchiveCause`), `RelationState`, `BatchApplied`; the tombstones `NodeStateDeleted`, `RelationStateDeleted`, `BatchAppliedDeleted`. |

## Writing a batch

```csharp
var batchId = Guid.NewGuid().ToString();
producer.InitTransactions(timeout);            // transactional.id "<client id>.<purpose>", fixed per writer
producer.BeginTransaction();
foreach (var change in changes)                // every event: the same BatchId, UseCaseId and Source
    Produce(change with { BatchId = batchId });
Produce(new BatchCompleted { UseCaseId = useCaseId, Source = sourceId, BatchId = batchId, Mode = BatchMode.Snapshot });
producer.CommitTransaction();

void Produce(InboxEvent body)
{
    var headers = new Headers();
    foreach (var (name, value) in GraphHeaders.Create(GraphEventTypes.Of(body), "app-excel-importer"))
        headers.Add(name, Encoding.UTF8.GetBytes(value));
    producer.Produce(GraphTopics.Inbox("app-excel-importer"), new Message<string, byte[]>
    {
        Key = GraphKeys.ForInbox("app-excel-importer", body),
        Value = GraphJson.SerializeToUtf8Bytes(body),
        Headers = headers,
    });
}
```

A single change is one event without `BatchId`, sent with an idempotent producer or as a
one-message transaction.

## Deleting

`NodeDeleted`, or leaving a node out of a snapshot batch, withdraws the writer's own statement. Once
no source knows the node any more, the router deletes it for good, with every relation from and to
it; readers get tombstones. A later `NodeUpserted` of the id creates a new node at version 1.
Deleting a use case withdraws every source that delivered through it the same way.

Ids on the wire are JSON strings. `UseCaseId` is the id of the Use Case service, a `Guid` written lower-case
with hyphens; a body whose `UseCaseId` is no GUID does not deserialize (`JsonException`). Node ids,
batch ids, sources and actors are strings the writer chooses: GUIDs are usual, not required.

## Reading a state topic

```csharp
// isolation.level=read_committed
var type = message.Headers.TryGetLastBytes(GraphHeaders.Type, out var bytes) ? Encoding.UTF8.GetString(bytes) : null;
try
{
    switch (GraphJson.ReadState(message.Key, type, message.Value))
    {
        case NodeState node: /* upsert by node.NodeId */ break;
        case RelationState relation: /* keep until both ends exist */ break;
        case NodeStateDeleted node: /* delete by node.NodeId */ break;
        case RelationStateDeleted relation: /* delete by its key */ break;
        case BatchApplied or BatchAppliedDeleted: /* for the writer of the batch */ break;
        case null: /* a newer contract version: skip quietly */ break;
    }
}
catch (Exception ex) when (ex is FormatException or JsonException)
{
    // Skip this message only, and log it.
}
```

`ReadState` applies the reading rules of the contract: a null value is a tombstone, whatever its
`ce_type`; an id missing from the body comes from the key; a body that names another key than its
message key throws. A body without `ce_type`, or under a type without a state body (`NodeDeleted`,
`RelationDeleted`, `BatchDeleted`, `BatchCompleted`), and a `NodeState` with an empty
`Classification` or `Status` throw as well (`FormatException`), as do a missing key and a body under a
key that is no state key: skip and log them. The type comes before the key: a message of a newer
contract version returns null whatever its key, i.e. a body under an unknown type and a tombstone
whose key is no state key.
