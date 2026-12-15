// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Collections;
using System.Collections.Concurrent;
using System.Text;
using Gaeco.EventRouter.Api.Graph;
using Gaeco.Graph.Contracts;

namespace Gaeco.EventRouter.Api.Routing;

/// <summary>A message read from an inbox, or sent by the debug UI (then without topic and offset).</summary>
/// <param name="Module">The module whose inbox it came from.</param>
public sealed record InboxMessage(
    string Module,
    string? Topic,
    int Partition,
    long Offset,
    string? Key,
    string Value,
    IReadOnlyDictionary<string, string> Headers)
{
    /// <summary>The id of the inbox topic, saved with the position.</summary>
    public string? TopicId { get; init; }

    /// <summary>The headers of a Kafka message as text.</summary>
    public static IReadOnlyDictionary<string, string> ReadHeaders(Confluent.Kafka.Headers? headers)
    {
        var result = new Dictionary<string, string>(StringComparer.Ordinal);
        if (headers is null)
            return result;
        foreach (var header in headers)
        {
            var bytes = header.GetValueBytes();
            if (bytes is not null)
                result[header.Key] = Encoding.UTF8.GetString(bytes);
        }
        return result;
    }

    /// <summary>The <c>ce_type</c> header; null when it is missing.</summary>
    public string? EventType => GraphHeaders.TypeOf(Headers);

    /// <summary>The <c>ce_id</c> header; null when it is missing.</summary>
    public string? EventId => GraphHeaders.IdOf(Headers);
}

/// <summary>A message the router sends, with the CloudEvents headers; <see cref="EventType"/> is its <c>ce_type</c>.</summary>
/// <param name="Value">Null for a tombstone.</param>
/// <param name="UseCase">The use case it is about.</param>
/// <param name="CausedBy">The batch id or event id that caused it.</param>
/// <param name="Origin">The module that caused it, or <see cref="RouterMessages.EventRouterOrigin"/>.</param>
/// <param name="IsState">
/// The current state of a node or relation. The outbox keeps only its key and rebuilds it from the
/// graph, which holds that state or a newer one.
/// </param>
public sealed record OutgoingMessage(
    string Topic,
    string Key,
    string? Value,
    string EventType,
    Guid UseCase,
    string CausedBy,
    string Origin = RouterMessages.EventRouterOrigin,
    bool IsState = false);

/// <summary>What became of a batch, a single change or a skipped message.</summary>
public enum DecisionOutcome
{
    /// <summary>Applied, without conflict.</summary>
    Accepted,

    /// <summary>Valid, but it changed nothing; or an event type the router does not know.</summary>
    Ignored,

    /// <summary>A redelivery of a single change already processed.</summary>
    Duplicate,

    /// <summary>Invalid; nothing was applied.</summary>
    Rejected,

    /// <summary>Applied, but some of it met a newer change and became an open conflict.</summary>
    Conflict,
}

/// <summary>One decision of the router, for the debug UI: per batch, single change or skipped message.</summary>
/// <param name="Events">How many inbox events it covers: the events of a batch, otherwise one.</param>
public sealed record Decision(
    DateTimeOffset At,
    string Module,
    string? Topic,
    long Offset,
    string? EventType,
    string? EventId,
    Guid? UseCase,
    string? Key,
    DecisionOutcome Outcome,
    string? Reason,
    int Published,
    string Body,
    long Events = 1);

/// <summary>Builds the messages the router sends.</summary>
public static class RouterMessages
{
    /// <summary>The origin of what the router causes itself, e.g. a fan-out after a change of rights.</summary>
    public const string EventRouterOrigin = "core-event-router";

    // One name per use case: a large batch sends hundreds of thousands of states to the same topics.
    private static readonly ConcurrentDictionary<Guid, string> Topics = new();

    public static string StateTopic(Guid useCase) => Topics.GetOrAdd(useCase, GraphTopics.Current);

    /// <summary>The state of a node on the state topic of a use case that may read it, with the properties it may read.</summary>
    public static OutgoingMessage NodeState(GraphNode node, Reader reader, string causedBy, string origin) =>
        new(StateTopic(reader.UseCase), GraphKeys.Node(node.Id), GraphJson.Serialize(ToState(node, causedBy, reader.Properties)),
            GraphEventTypes.NodeUpserted, reader.UseCase, causedBy, origin, IsState: true);

    /// <summary>The state of a relation on the state topic of a use case, or a tombstone once no source asserts it.</summary>
    public static OutgoingMessage RelationState(GraphRelation relation, Guid useCase, string causedBy, string origin) =>
        new(StateTopic(useCase), relation.Key.Key,
            relation.Exists ? GraphJson.Serialize(ToState(relation, causedBy)) : null,
            relation.Exists ? GraphEventTypes.RelationUpserted : GraphEventTypes.RelationDeleted,
            useCase, causedBy, origin, IsState: true);

    /// <summary>A tombstone for a key of a use case's state topic, with the type the key carries.</summary>
    public static OutgoingMessage Tombstone(Guid useCase, string key, string eventType, string causedBy, string origin = EventRouterOrigin) =>
        new(StateTopic(useCase), key, null, eventType, useCase, causedBy, origin);

    /// <summary>The closing message of an applied batch on a state topic.</summary>
    public static OutgoingMessage BatchApplied(BatchApplied batch, Guid useCase) =>
        new(StateTopic(useCase), GraphKeys.Batch(batch.BatchId), GraphJson.Serialize(batch),
            GraphEventTypes.BatchApplied, useCase, batch.BatchId, batch.App);

    /// <summary>The node as readers see it; with <paramref name="readable"/> only those values.</summary>
    public static NodeState ToState(GraphNode node, string causedBy, IReadOnlySet<string>? readable = null) => new()
    {
        NodeId = node.Id,
        Classification = node.Classification,
        Version = node.Version,
        Status = node.Status,
        Archived = node.Archived is { } archived ? new ArchiveInfo { By = archived.By, At = archived.At, Cause = archived.Cause } : null,
        Values = node.Properties
            .Where(p => p.Value.HasValue && (readable is null || readable.Contains(p.Key)))
            .ToDictionary(p => p.Key, p => p.Value.Value, StringComparer.Ordinal),
        Sources = node.Properties
            .Where(p => p.Value is { HasValue: true, SetBy: not null } && (readable is null || readable.Contains(p.Key)))
            .ToDictionary(p => p.Key, p => p.Value.SetBy!.Source, StringComparer.Ordinal),
        CausedBy = causedBy,
    };

    public static RelationState ToState(GraphRelation relation, string causedBy) => new()
    {
        Subject = relation.Key.Subject,
        Predicate = relation.Key.Predicate,
        Object = relation.Key.Object,
        Version = relation.Version,
        CausedBy = causedBy,
    };

    /// <summary>
    /// The use cases a relation goes to: those that may read the classifications of both ends. An end
    /// the graph does not know restricts nothing; with neither end known it goes nowhere.
    /// </summary>
    public static IEnumerable<Guid> RelationReaders(GraphStore graph, IGraphRules rules, RelationKey key) =>
        RelationReaders(rules, graph.ClassificationOf(key.Subject), graph.ClassificationOf(key.Object));

    /// <summary>The use cases a relation between nodes of these classifications goes to; null for an end the graph does not know.</summary>
    public static IEnumerable<Guid> RelationReaders(IGraphRules rules, string? subject, string? @object)
    {
        if (subject is null && @object is null)
            return [];
        var readers = rules.ReadersOf(subject ?? @object!).Select(r => r.UseCase);
        return subject is not null && @object is not null && @object != subject
            ? readers.Where(useCase => rules.RightsOf(useCase, @object) is not null)
            : readers;
    }

    /// <summary>
    /// A message as the outbox saved it: a state is built anew from the graph with what its use case
    /// may read now (null if the graph does not hold it or the use case may no longer read it), any
    /// other message from its value.
    /// </summary>
    public static OutgoingMessage? Rebuild(
        GraphStore graph, IGraphRules rules, string topic, string key, string? value, bool isState,
        string eventType, Guid useCase, string causedBy, string origin)
    {
        if (!isState)
            return new OutgoingMessage(topic, key, value, eventType, useCase, causedBy, origin);
        if (!GraphKeys.TryParse(key, out var parsed))
            return null;
        return parsed.Kind switch
        {
            GraphKeys.NodeKind when graph.Node(parsed.Parts[0]) is { } node && rules.RightsOf(useCase, node.Classification) is { } rights
                => NodeState(node, new Reader(useCase, rights.Read), causedBy, origin),
            GraphKeys.RelationKind when graph.Relation(new RelationKey(parsed.Parts[0], parsed.Parts[1], parsed.Parts[2])) is { } relation
                                        && RelationReaders(graph, rules, relation.Key).Contains(useCase)
                => RelationState(relation, useCase, causedBy, origin),
            _ => null,
        };
    }
}

/// <summary>
/// The messages a unit publishes: first the messages it holds to go ahead (the tombstones of what it
/// deleted); the state of each node it changed to every use case that may read the node's
/// classification, with the properties that use case may read; then the state of each relation to
/// every use case that may read both ends; then the messages it holds itself (an echo) and, for a
/// batch, <c>BatchApplied</c> to every state topic it wrote and to its own use case's. Per topic that
/// keeps the order tombstones, nodes, relations, <c>BatchApplied</c>. Every use case gets the node's one version.
/// </summary>
/// <remarks>
/// The states are built from the graph a chunk at a time while they are read: a large batch publishes
/// hundreds of thousands of them, and built at once they took as much memory as its nodes. Each read
/// builds them anew, so the graph must hold them: read them before the step forgets the graph, or copy
/// them (<c>ToList</c>). Who gets what is decided when the list is made, from the rights of the rules;
/// how many go where is known without building them.
/// </remarks>
public sealed class StateMessages : IReadOnlyList<OutgoingMessage>
{
    private const int ChunkSize = 5000;

    private readonly GraphStore _graph;
    private readonly IReadOnlyList<string> _nodes;
    private readonly IReadOnlyList<RelationKey> _relations;
    private readonly string _causedBy;
    private readonly string _origin;
    private readonly IReadOnlyList<OutgoingMessage> _first;
    private readonly IReadOnlyList<OutgoingMessage> _after;

    // Who reads each node and relation, as an index into the lists of readers (shared by classification).
    private readonly List<Reader[]> _readerLists = [];
    private readonly int[] _nodeReaders;
    private readonly int[] _relationReaders;

    // Where the messages of each node and relation start, for the indexer.
    private readonly int[] _nodeStarts;
    private readonly int[] _relationStarts;
    private readonly int _nodeMessages;
    private readonly int _relationMessages;

    public StateMessages(
        GraphStore graph, IGraphRules rules, IReadOnlyList<string> nodes, IReadOnlyList<RelationKey> relations, string causedBy, string origin,
        IReadOnlyList<OutgoingMessage> before, BatchApplied? batch, Guid ownUseCase, IReadOnlyList<OutgoingMessage>? first = null)
    {
        (_graph, _nodes, _relations, _causedBy, _origin) = (graph, nodes, relations, causedBy, origin);
        _first = first ?? [];
        // Guids order as their lower-case text does.
        var touched = new SortedSet<Guid>(_first.Select(m => m.UseCase));
        var counts = new Dictionary<Guid, int>();

        var byClassification = new Dictionary<string, int>(StringComparer.Ordinal);
        (_nodeReaders, _nodeStarts) = (new int[nodes.Count], new int[nodes.Count]);
        for (var i = 0; i < nodes.Count; i++)
        {
            var classification = graph.Node(nodes[i])!.Classification;
            if (!byClassification.TryGetValue(classification, out var list))
                byClassification[classification] = list = Add([.. rules.ReadersOf(classification)]);
            (_nodeReaders[i], _nodeStarts[i]) = (list, _nodeMessages);
            _nodeMessages += Tally(list, touched, counts);
        }

        var byEnds = new Dictionary<(string?, string?), int>();
        (_relationReaders, _relationStarts) = (new int[relations.Count], new int[relations.Count]);
        for (var i = 0; i < relations.Count; i++)
        {
            var key = relations[i];
            var ends = (graph.ClassificationOf(key.Subject), graph.ClassificationOf(key.Object));
            if (!byEnds.TryGetValue(ends, out var list))
                byEnds[ends] = list = Add(RouterMessages.RelationReaders(graph, rules, key).Select(u => new Reader(u, EmptySet)).ToArray());
            (_relationReaders[i], _relationStarts[i]) = (list, _relationMessages);
            _relationMessages += Tally(list, touched, counts);
        }

        var after = new List<OutgoingMessage>(before);
        if (batch is not null)
        {
            touched.Add(ownUseCase);
            after.AddRange(touched.Select(useCase => RouterMessages.BatchApplied(batch, useCase)));
            BatchAppliedTo = [.. touched];
        }
        _after = after;
        Outputs = _first.GroupBy(m => (m.Origin, m.Topic)).Select(g => (g.Key.Origin, g.Key.Topic, g.Count()))
            .Concat(counts.Select(c => (origin, RouterMessages.StateTopic(c.Key), c.Value)))
            .Concat(after.GroupBy(m => (m.Origin, m.Topic)).Select(g => (g.Key.Origin, g.Key.Topic, g.Count())))
            .ToList();
    }

    private static readonly IReadOnlySet<string> EmptySet = new HashSet<string>();

    private int Add(Reader[] readers)
    {
        _readerLists.Add(readers);
        return _readerLists.Count - 1;
    }

    private int Tally(int list, SortedSet<Guid> touched, Dictionary<Guid, int> counts)
    {
        var readers = _readerLists[list];
        foreach (var reader in readers)
        {
            touched.Add(reader.UseCase);
            counts[reader.UseCase] = counts.GetValueOrDefault(reader.UseCase) + 1;
        }
        return readers.Length;
    }

    /// <summary>How many messages go to which topic, from which origin.</summary>
    public IReadOnlyList<(string Origin, string Topic, int Count)> Outputs { get; }

    /// <summary>The use cases that get the batch's <c>BatchApplied</c>: every one it wrote to, and its own.</summary>
    public IReadOnlyList<Guid> BatchAppliedTo { get; } = [];

    public int Count => _first.Count + _nodeMessages + _relationMessages + _after.Count;

    public OutgoingMessage this[int index]
    {
        get
        {
            if (index < _first.Count)
                return _first[index];
            index -= _first.Count;
            if (index < _nodeMessages)
            {
                var node = Find(_nodeStarts, index);
                return NodeState(node, _readerLists[_nodeReaders[node]][index - _nodeStarts[node]]);
            }
            index -= _nodeMessages;
            if (index < _relationMessages)
            {
                var relation = Find(_relationStarts, index);
                return RelationState(relation, _readerLists[_relationReaders[relation]][index - _relationStarts[relation]]);
            }
            return _after[index - _relationMessages];
        }
    }

    /// <summary>The last element whose messages start at or before <paramref name="index"/>; one without readers takes none.</summary>
    private static int Find(int[] starts, int index)
    {
        var at = Array.BinarySearch(starts, index);
        if (at < 0)
            return ~at - 1;
        // Elements without readers start where the next one does.
        while (at + 1 < starts.Length && starts[at + 1] == index)
            at++;
        return at;
    }

    public IEnumerator<OutgoingMessage> GetEnumerator()
    {
        foreach (var message in _first)
            yield return message;
        foreach (var message in Chunks(_nodes.Count, _nodeReaders, i => _nodeStarts[i], (i, reader) => NodeState(i, reader)))
            yield return message;
        foreach (var message in Chunks(_relations.Count, _relationReaders, i => _relationStarts[i], (i, reader) => RelationState(i, reader)))
            yield return message;
        foreach (var message in _after)
            yield return message;
    }

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

    private OutgoingMessage NodeState(int i, Reader reader) => RouterMessages.NodeState(_graph.Node(_nodes[i])!, reader, _causedBy, _origin);

    private OutgoingMessage RelationState(int i, Reader reader) =>
        RouterMessages.RelationState(_graph.Relation(_relations[i])!, reader.UseCase, _causedBy, _origin);

    /// <summary>
    /// Builds the messages of a chunk of elements in parallel, as the graph only reads meanwhile, and
    /// hands them out in order: per element, one message per reader.
    /// </summary>
    private IEnumerable<OutgoingMessage> Chunks(int count, int[] readers, Func<int, int> start, Func<int, Reader, OutgoingMessage> build)
    {
        for (var first = 0; first < count; first += ChunkSize)
        {
            var last = Math.Min(first + ChunkSize, count);
            var offset = start(first);
            var size = (last < count ? start(last) : Total(readers, count, start)) - offset;
            var chunk = new OutgoingMessage[size];
            void Build(int i)
            {
                var list = _readerLists[readers[i]];
                for (var r = 0; r < list.Length; r++)
                    chunk[start(i) - offset + r] = build(i, list[r]);
            }
            if (last - first < 1000)
            {
                for (var i = first; i < last; i++)
                    Build(i);
            }
            else
                Parallel.For(first, last, Build);
            foreach (var message in chunk)
                yield return message;
        }
    }

    private int Total(int[] readers, int count, Func<int, int> start) =>
        count == 0 ? 0 : start(count - 1) + _readerLists[readers[count - 1]].Length;
}
