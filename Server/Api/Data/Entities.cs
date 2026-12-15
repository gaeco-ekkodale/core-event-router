// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

namespace Gaeco.EventRouter.Api.Data;

/// <summary>
/// The saved row of a node of the one graph all use cases share (<see cref="Graph.GraphStore"/>); a
/// step reads what it needs from here.
/// </summary>
public class StoredNode
{
    public string Id { get; set; } = string.Empty;
    public string Classification { get; set; } = string.Empty;
    public long Version { get; set; }
    public string Status { get; set; } = string.Empty;

    /// <summary>Existence, archive and the properties with their contributions, as JSON (<see cref="Graph.NodeDocument"/>).</summary>
    public string State { get; set; } = "{}";

    /// <summary>
    /// Per source that delivered the node, the use case it came through, as tokens
    /// (<see cref="Graph.ProvenanceTokens"/>); a source's snapshot batch and a deleted use case find the node by it.
    /// </summary>
    public List<string> Provenance { get; set; } = [];

    public DateTimeOffset UpdatedAt { get; set; }
}

/// <summary>
/// The saved row of a relation. Kept while no source asserts it or after it was removed by hand, so a
/// later assertion can be checked against the withdrawal or the removal.
/// </summary>
public class StoredRelation
{
    public string SubjectId { get; set; } = string.Empty;
    public string Predicate { get; set; } = string.Empty;
    public string ObjectId { get; set; } = string.Empty;
    public List<string> Sources { get; set; } = [];

    /// <summary>Per source that asserted it as a source, the use case it came through (<see cref="StoredNode.Provenance"/>).</summary>
    public List<string> Provenance { get; set; } = [];

    /// <summary>The version of the subject when the relation last appeared or disappeared.</summary>
    public long Version { get; set; }

    public DateTimeOffset UpdatedAt { get; set; }

    /// <summary>The effective source that removed the relation for everyone; null unless removed.</summary>
    public string? RemovedBy { get; set; }

    public DateTimeOffset? RemovedAt { get; set; }
}

/// <summary>An open conflict of a source, and what became of it; the debug API reads it from here.</summary>
public class StoredConflict
{
    public string Id { get; set; } = string.Empty;

    /// <summary>The number in the id, so the next id follows the highest one after a restart.</summary>
    public long Seq { get; set; }

    public Guid UseCaseId { get; set; }
    public string NodeId { get; set; } = string.Empty;
    public string Status { get; set; } = string.Empty;

    /// <summary>One of <see cref="Graph.ConflictKind"/>.</summary>
    public string Kind { get; set; } = Graph.ConflictKind.Value;

    /// <summary>The batch id or event id of the change that opened it.</summary>
    public string? CausedBy { get; set; }

    /// <summary>The <see cref="Graph.Conflict"/> as JSON (<see cref="Graph.ConflictJson"/>).</summary>
    public string Body { get; set; } = "{}";

    public DateTimeOffset CreatedAt { get; set; }
}

/// <summary>A batch of a module, or a single change (<see cref="Single"/>), and how it ended.</summary>
public class BatchRecord
{
    public string Module { get; set; } = string.Empty;
    public string BatchId { get; set; } = string.Empty;

    /// <summary>A single change: a batch of one, keyed by its event id.</summary>
    public bool Single { get; set; }

    /// <summary>The effective source: <c>{module}/{Source}</c>, or the module.</summary>
    public string Source { get; set; } = string.Empty;

    /// <summary>The use case its first event named; <see cref="Guid.Empty"/> when that named none that is a GUID.</summary>
    public Guid UseCaseId { get; set; }
    public string? Actor { get; set; }

    /// <summary>One of <see cref="Batches.BatchStatus"/>.</summary>
    public string Status { get; set; } = string.Empty;

    /// <summary>The <c>Mode</c> of <c>BatchCompleted</c>; null until it has arrived.</summary>
    public string? Mode { get; set; }

    public long Staged { get; set; }
    public DateTimeOffset StartedAt { get; set; }
    public DateTimeOffset? LastEventAt { get; set; }
    public DateTimeOffset? ClosedAt { get; set; }
    public int Nodes { get; set; }
    public int Relations { get; set; }
    public int Conflicts { get; set; }

    /// <summary>Why it was rejected, as a JSON array; while staging, what its <c>BatchCompleted</c> already broke.</summary>
    public string Reasons { get; set; } = "[]";

    /// <summary>The time a batch was applied at, set when it starts sending; applying it again uses the same.</summary>
    public DateTimeOffset? DecidedAt { get; set; }

    /// <summary>The number of the next conflict id when the batch was applied, set with <see cref="DecidedAt"/>.</summary>
    public long? ConflictSeed { get; set; }

    /// <summary>The order in which batches got their <c>BatchCompleted</c>, which they are applied in; null until then.</summary>
    public long? CompletedSeq { get; set; }

    /// <summary>The use cases whose state topic got the batch's <c>BatchApplied</c>, and with it its key.</summary>
    public List<Guid> UseCases { get; set; } = [];
}

/// <summary>An event of a batch that is not applied yet, as it arrived.</summary>
public class StagedEvent
{
    public string Module { get; set; } = string.Empty;
    public string BatchId { get; set; } = string.Empty;

    /// <summary>The <c>ce_id</c> header.</summary>
    public string EventId { get; set; } = string.Empty;

    /// <summary>Arrival order, which the batch is applied in.</summary>
    public long Seq { get; set; }

    /// <summary>The <c>ce_type</c> header it arrived with; empty when it had none.</summary>
    public string EventType { get; set; } = string.Empty;

    public string Body { get; set; } = string.Empty;
}

/// <summary>
/// A message saved with the change that caused it and sent afterwards. A node or relation state keeps
/// only its key and is rebuilt from the graph.
/// </summary>
public class OutboxMessage
{
    public long Id { get; set; }

    /// <summary>The transaction that wrote it, so the sender can delete what it sent.</summary>
    public Guid Batch { get; set; }

    public string Topic { get; set; } = string.Empty;

    public string Key { get; set; } = string.Empty;

    /// <summary>The body; null for a tombstone and for a state.</summary>
    public string? Value { get; set; }

    /// <summary>A node or relation state, rebuilt from the graph when it is sent.</summary>
    public bool IsState { get; set; }

    /// <summary>The <c>ce_type</c> header.</summary>
    public string EventType { get; set; } = string.Empty;

    public Guid UseCaseId { get; set; }
    public string CausedBy { get; set; } = string.Empty;
    public string Origin { get; set; } = string.Empty;
}

/// <summary>A single change the router has processed, so a redelivery of it is dropped. An event id counts per module.</summary>
public class SeenEvent
{
    public string Module { get; set; } = string.Empty;
    public string EventId { get; set; } = string.Empty;
    public DateTimeOffset SeenAt { get; set; }
}

/// <summary>Where the router stands in an inbox; written in the transaction of what it read.</summary>
public class InboxCheckpoint
{
    public string Topic { get; set; } = string.Empty;
    public int Partition { get; set; }
    public long NextOffset { get; set; }

    /// <summary>The id of the topic the offset belongs to; a recreated inbox has another and is read from its start.</summary>
    public string? TopicId { get; set; }

    public DateTimeOffset UpdatedAt { get; set; }
}

/// <summary>
/// A use case the UseCase projection deleted, and how far the routing loop has removed its data
/// (<see cref="Routing.UseCaseDeletionStatus"/>).
/// </summary>
public class UseCaseDeletion
{
    public long Id { get; set; }
    public Guid UseCaseId { get; set; }

    /// <summary>One of <see cref="Routing.UseCaseDeletionStatus"/>.</summary>
    public string Status { get; set; } = string.Empty;

    public DateTimeOffset RequestedAt { get; set; }

    /// <summary>When its data was removed and its tombstones went into the outbox.</summary>
    public DateTimeOffset? ClearedAt { get; set; }

    public DateTimeOffset? DoneAt { get; set; }
    public int Nodes { get; set; }
    public int Relations { get; set; }
    public int Conflicts { get; set; }

    /// <summary>The batch keys its state topic got a tombstone for.</summary>
    public int Batches { get; set; }

    /// <summary>Staging batches closed as rejected.</summary>
    public int RejectedBatches { get; set; }

    public int Tombstones { get; set; }
    public bool TopicDeleted { get; set; }

    /// <summary>The time the withdrawal of the use case's sources is applied at; applying it again uses the same.</summary>
    public DateTimeOffset? DecidedAt { get; set; }

    /// <summary>Where clearing the state topic stands: the last key sent.</summary>
    public string? Cursor { get; set; }
}

/// <summary>A source that delivered through a use case; deleting the use case withdraws it there.</summary>
public class SourceUseCase
{
    public Guid UseCaseId { get; set; }
    public string Source { get; set; } = string.Empty;
}

/// <summary>
/// What the state topic of a use case holds of a classification: the properties it was sent with
/// (<c>*</c>: all, as before use cases shared the graph). A change of the access rights is the
/// difference between this and the rights now (<see cref="Routing.RightsFanout"/>).
/// </summary>
public class PublishedRight
{
    public Guid UseCaseId { get; set; }
    public string Classification { get; set; } = string.Empty;
    public List<string> Properties { get; set; } = [];
}

/// <summary>
/// A classification whose access rights changed (<c>*</c>: any), written in the transaction of the
/// projection that changed them; the routing loop takes it up once the projection has caught up.
/// </summary>
public class RightsChange
{
    public long Id { get; set; }
    public string Classification { get; set; } = string.Empty;
    public DateTimeOffset CreatedAt { get; set; }
}

/// <summary>
/// A recorded fan-out after a change of the access rights: what each use case's state topic gets for
/// each classification (<see cref="FanoutTask"/>), first the nodes, then the relations, in one Kafka
/// transaction. Done again from its start after a restart.
/// </summary>
public class FanoutJob
{
    public long Id { get; set; }

    /// <summary>One of <see cref="Routing.FanoutStage"/>.</summary>
    public string Stage { get; set; } = string.Empty;

    public DateTimeOffset CreatedAt { get; set; }
    public DateTimeOffset? DoneAt { get; set; }
    public int Tasks { get; set; }

    /// <summary>Messages sent, once it is done.</summary>
    public long Sent { get; set; }
}

/// <summary>What one use case's state topic gets for one classification in a <see cref="FanoutJob"/>.</summary>
public class FanoutTask
{
    public long JobId { get; set; }
    public int Seq { get; set; }
    public Guid UseCaseId { get; set; }
    public string Classification { get; set; } = string.Empty;

    /// <summary>One of <see cref="Routing.FanoutAction"/>.</summary>
    public string Action { get; set; } = string.Empty;

    /// <summary>The properties the use case may read now; null when it may read none.</summary>
    public List<string>? Properties { get; set; }
}
