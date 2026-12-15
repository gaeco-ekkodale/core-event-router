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
using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using Gaeco.Graph.Contracts;

namespace Gaeco.Graph.Projection.Internal;

/// <summary>The key of a relation.</summary>
internal readonly record struct RelationKey(string Subject, string Predicate, string Object);

/// <summary>A decoded message: a node, relation or batch and its new state, or a null state for a tombstone.</summary>
internal abstract record GraphMessage
{
    /// <summary>The log message of a skipped message.</summary>
    internal const string SkipMessage = "Skipping {TopicPartitionOffset} ({EventType}, key {Key}): {Reason}";

    /// <summary>The message of a state event.</summary>
    /// <exception cref="FormatException">The event lacks an id, or a node its classification or status.</exception>
    public static GraphMessage From(StateEvent stateEvent) => stateEvent switch
    {
        NodeState { NodeId: null or "" } or NodeStateDeleted { NodeId: null or "" } => throw new FormatException("A node without a NodeId."),
        NodeState { Classification: null or "" } => throw new FormatException($"{nameof(NodeState)} without a Classification."),
        NodeState { Status: null or "" } => throw new FormatException($"{nameof(NodeState)} without a Status."),
        NodeState node => new NodeMessage(node.NodeId, node),
        NodeStateDeleted node => new NodeMessage(node.NodeId, null),
        IRelation { Subject: null or "" } or IRelation { Predicate: null or "" } or IRelation { Object: null or "" } =>
            throw new FormatException("A relation without its Subject, Predicate or Object."),
        RelationState relation => new RelationMessage(new(relation.Subject, relation.Predicate, relation.Object), relation),
        RelationStateDeleted relation => new RelationMessage(new(relation.Subject, relation.Predicate, relation.Object), null),
        BatchApplied { BatchId: null or "" } or BatchAppliedDeleted { BatchId: null or "" } => throw new FormatException("A batch without a BatchId."),
        BatchApplied batch => new BatchMessage(batch.BatchId, batch),
        BatchAppliedDeleted batch => new BatchMessage(batch.BatchId, null),
        _ => throw new FormatException($"{stateEvent.GetType().Name} is no message of a state topic."),
    };

    /// <summary>
    /// The Kafka message as a graph change, or null for one to skip: a malformed one is logged as an error,
    /// one of a newer contract version at debug. Never throws.
    /// </summary>
    public static GraphMessage? Decode(ConsumeResult<string?, byte[]?> result, ILogger logger)
    {
        var message = result.Message;
        var eventType = message.Headers?.TryGetLastBytes(GraphHeaders.Type, out var type) == true && type is not null
            ? Encoding.UTF8.GetString(type)
            : null;
        try
        {
            if (GraphJson.ReadState(message.Key, eventType, message.Value) is { } stateEvent)
                return From(stateEvent);
            logger.LogDebug(SkipMessage, result.TopicPartitionOffset, eventType, message.Key, "not of this contract version");
        }
        catch (Exception ex)
        {
            // Malformed: no type, a body under a tombstone type, no key, a body under no state key, a body that does not fit.
            logger.LogError(SkipMessage, result.TopicPartitionOffset, eventType ?? "no ce_type", message.Key, ex.Message);
        }
        return null;
    }
}

internal sealed record NodeMessage(string NodeId, NodeState? State) : GraphMessage;

internal sealed record RelationMessage(RelationKey Key, RelationState? State) : GraphMessage;

internal sealed record BatchMessage(string BatchId, BatchApplied? State) : GraphMessage;

/// <summary>The decoded messages of one topic in a polled batch, and the read position before and after them.</summary>
internal sealed record TopicBatch(string Topic, long From, long Next, IReadOnlyList<GraphMessage> Messages);
