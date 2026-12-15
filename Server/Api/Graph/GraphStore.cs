// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Globalization;
using Gaeco.Graph.Contracts;

namespace Gaeco.EventRouter.Api.Graph;

/// <summary>
/// The part of the graph a step works on: the nodes, relations and open conflicts it read from the
/// database (<see cref="GraphPersistence"/>), and what it changed. Changes happen in units (a batch or a
/// single change) between <see cref="Begin"/> and <see cref="Commit"/>; <see cref="Rollback"/> puts
/// back everything the unit touched, so a rejected batch leaves no trace.
/// </summary>
/// <remarks>
/// <para>
/// Before a step reads an element, it loads it (or learns it does not exist, <see cref="Knows(string)"/>);
/// once the step is saved, <see cref="Evict"/> forgets everything but the conflict counter. Between
/// steps the store is empty, and the database holds the graph.
/// </para>
/// <para>
/// One writer, the routing loop, which holds <see cref="Write"/> while it changes the graph. What
/// committed units changed is collected in <see cref="Changes"/> until it is saved.
/// </para>
/// </remarks>
public sealed class GraphStore
{
    public const string ConflictPrefix = "c-";

    // Not bound to a thread: the loop holds it across awaits while it reads a batch in blocks.
    private readonly SemaphoreSlim _lock = new(1, 1);
    private readonly Dictionary<string, GraphNode> _nodes = new(StringComparer.Ordinal);
    private readonly Dictionary<RelationKey, GraphRelation> _relations = [];
    private readonly Dictionary<string, HashSet<RelationKey>> _out = new(StringComparer.Ordinal);
    private readonly Dictionary<string, HashSet<RelationKey>> _in = new(StringComparer.Ordinal);
    private readonly Dictionary<string, Conflict> _conflicts = new(StringComparer.Ordinal);
    private readonly Dictionary<string, List<string>> _conflictsByNode = new(StringComparer.Ordinal);

    // What the database was asked for and does not hold; a unit may create it.
    private readonly HashSet<string> _absentNodes = new(StringComparer.Ordinal);
    private readonly HashSet<RelationKey> _absentRelations = [];

    // The classification of nodes the step reads only for it: the other end of a relation.
    private readonly Dictionary<string, string> _classifications = new(StringComparer.Ordinal);

    // The classifications of the nodes the step deleted: who gets their tombstones.
    private readonly HashSet<string> _deletedClassifications = new(StringComparer.Ordinal);

    // Property names, sources and ids repeat across hundreds of thousands of entries.
    private readonly Dictionary<string, string> _strings = new(StringComparer.Ordinal);

    private long _nextConflict = 1;
    private Journal? _journal;

    public GraphChanges Changes { get; private set; } = new();

    /// <summary>Whether a unit is open.</summary>
    public bool InUnit => _journal is not null;

    /// <summary>
    /// A unit past its copy limit was rolled back: the store holds part of it and must be evicted
    /// (<see cref="Evict"/>) before anything reads it.
    /// </summary>
    public bool Stale { get; private set; }

    /// <summary>The nodes held, not the graph's.</summary>
    public int NodeCount => _nodes.Count;

    /// <summary>The relations held that a source asserts.</summary>
    public int RelationCount => _relations.Values.Count(r => r.Exists);

    public int OpenConflictCount => _conflicts.Values.Count(c => c.Status == ConflictStatus.Open);

    /// <summary>Whether the store holds the node or knows the database has no such node.</summary>
    public bool Knows(string id) => _nodes.ContainsKey(id) || _absentNodes.Contains(id);

    /// <inheritdoc cref="Knows(string)"/>
    public bool Knows(RelationKey key) => _relations.ContainsKey(key) || _absentRelations.Contains(key);

    /// <summary>The database holds no such node.</summary>
    public void Absent(string id) => _absentNodes.Add(id);

    /// <summary>The database holds no such relation.</summary>
    public void Absent(RelationKey key) => _absentRelations.Add(key);

    /// <summary>Holds the graph still for another thread.</summary>
    public Lease Read() => new(_lock);

    /// <inheritdoc cref="Read"/>
    public Lease Write() => new(_lock);

    public GraphNode? Node(string id) => _nodes.GetValueOrDefault(id);

    /// <summary>
    /// The classification of a node the store holds or was told about
    /// (<see cref="KnowClassification"/>); null when it does not know the node.
    /// </summary>
    public string? ClassificationOf(string id) =>
        _nodes.TryGetValue(id, out var node) ? node.Classification : _classifications.GetValueOrDefault(id);

    /// <summary>Remembers a node's classification without loading the node.</summary>
    public void KnowClassification(string id, string classification) => _classifications[Pool(id)] = Pool(classification);

    /// <summary>Whether the store can tell the node's classification or knows the database has no such node.</summary>
    public bool KnowsClassification(string id) => _nodes.ContainsKey(id) || _classifications.ContainsKey(id) || _absentNodes.Contains(id);

    /// <summary>The classifications of everything the store holds or knows a classification of, and of the nodes it deleted.</summary>
    public IEnumerable<string> HeldClassifications() =>
        _nodes.Values.Select(n => n.Classification).Concat(_classifications.Values).Concat(_deletedClassifications).Distinct(StringComparer.Ordinal);
    public IEnumerable<GraphNode> Nodes => _nodes.Values;
    public GraphRelation? Relation(RelationKey key) => _relations.GetValueOrDefault(key);
    public IEnumerable<GraphRelation> Relations => _relations.Values;
    public Conflict? Conflict(string id) => _conflicts.GetValueOrDefault(id);
    public IEnumerable<Conflict> Conflicts => _conflicts.Values;

    /// <summary>The relations at a node, outgoing and incoming, withdrawn ones included.</summary>
    public IEnumerable<GraphRelation> RelationsAt(string id) =>
        (_out.GetValueOrDefault(id) ?? []).Concat(_in.GetValueOrDefault(id) ?? []).Distinct().Select(k => _relations[k]);

    /// <summary>The relations a node is the subject of, withdrawn ones included.</summary>
    public IEnumerable<GraphRelation> RelationsFrom(string id) =>
        (_out.GetValueOrDefault(id) ?? []).Select(k => _relations[k]);

    public IEnumerable<Conflict> ConflictsOf(string nodeId) =>
        (_conflictsByNode.GetValueOrDefault(nodeId) ?? []).Select(id => _conflicts[id]);

    public bool HasConflicts(string nodeId) => _conflictsByNode.ContainsKey(nodeId);

    // ── units ──────────────────────────────────────────────────────────────────

    /// <summary>Starts a unit; every change until <see cref="Commit"/> can be undone.</summary>
    /// <param name="copyLimit">
    /// How many nodes and relations the unit copies before it changes them, for <see cref="Rollback"/>.
    /// A large batch touches most of the graph, and the copies would double it: past the limit the unit
    /// drops its copies, and its rollback leaves the store <see cref="Stale"/>.
    /// </param>
    public void Begin(int copyLimit = int.MaxValue)
    {
        if (_journal is not null)
            throw new InvalidOperationException("A unit is already open.");
        if (Stale)
            throw new InvalidOperationException("The graph must be loaded again first.");
        _journal = new Journal(_nextConflict, copyLimit);
    }

    /// <summary>Keeps the unit's changes and says what it touched.</summary>
    public UnitChanges Commit()
    {
        var journal = _journal ?? throw new InvalidOperationException("No unit is open.");
        _journal = null;
        Changes.Nodes.UnionWith(journal.Nodes.Keys);
        Changes.Relations.UnionWith(journal.Relations.Keys);
        Changes.Conflicts.UnionWith(journal.Conflicts.Keys);
        return new UnitChanges(
            [.. journal.Nodes.Keys],
            [.. journal.VisibleNodes],
            [.. journal.VisibleRelations],
            [.. journal.Conflicts.Keys]);
    }

    /// <summary>Puts back everything the unit touched; for a unit without copies, marks the store <see cref="Stale"/>.</summary>
    public void Rollback()
    {
        var journal = _journal ?? throw new InvalidOperationException("No unit is open.");
        _journal = null;
        if (!journal.KeepBefore)
        {
            Stale = true;
            _nextConflict = journal.NextConflict;
            return;
        }

        foreach (var (id, before) in journal.Nodes)
        {
            if (before is null)
                _nodes.Remove(id);
            else
                _nodes[id] = before;
        }
        foreach (var (key, before) in journal.Relations)
        {
            if (before is null)
            {
                _relations.Remove(key);
                Detach(_out, key.Subject, key);
                Detach(_in, key.Object, key);
            }
            else
            {
                _relations[key] = before;
                Adjacent(_out, key.Subject).Add(key);
                Adjacent(_in, key.Object).Add(key);
            }
        }
        foreach (var (id, before) in journal.Conflicts)
        {
            if (before is null)
            {
                var node = _conflicts[id].Node;
                _conflicts.Remove(id);
                if (_conflictsByNode.TryGetValue(node, out var ids) && ids.Remove(id) && ids.Count == 0)
                    _conflictsByNode.Remove(node);
            }
            else
                _conflicts[id] = before;
        }
        _nextConflict = journal.NextConflict;
    }

    // ── changes ────────────────────────────────────────────────────────────────

    /// <summary>Creates a node with version 0; the caller bumps it.</summary>
    public GraphNode AddNode(string id, string classification, DateTimeOffset at)
    {
        var node = new GraphNode
        {
            Id = Pool(id),
            Classification = Pool(classification),
            UpdatedAt = at,
        };
        Track(node.Id, null);
        _nodes[node.Id] = node;
        return node;
    }

    /// <summary>The node to change; its state before is kept for a rollback.</summary>
    public GraphNode EditNode(string id)
    {
        var node = _nodes[id];
        Track(id, node);
        return node;
    }

    /// <summary>The relation to change, created without sources if it is new.</summary>
    public GraphRelation EditRelation(RelationKey key, DateTimeOffset at)
    {
        if (_relations.TryGetValue(key, out var relation))
        {
            if (_journal is null)
                Changes.Relations.Add(key);
            else if (!_journal.Relations.ContainsKey(key))
                _journal.Relations[key] = _journal.Copy() ? relation.Clone() : null;
            return relation;
        }

        key = new RelationKey(Pool(key.Subject), Pool(key.Predicate), Pool(key.Object));
        relation = new GraphRelation { Key = key, UpdatedAt = at };
        if (_journal is null)
            Changes.Relations.Add(key);
        else
            _journal.Relations.TryAdd(key, null);
        _relations[key] = relation;
        Adjacent(_out, key.Subject).Add(key);
        Adjacent(_in, key.Object).Add(key);
        return relation;
    }

    /// <summary>
    /// Deletes a node for good: the store no longer holds it, and saving deletes its row. Its relations
    /// go first (<see cref="RemoveRelation"/>).
    /// </summary>
    public void RemoveNode(string id)
    {
        var node = _nodes[id];
        Track(id, node);
        _nodes.Remove(id);
        // The database still has the row until the step is saved: nothing may load it again.
        _absentNodes.Add(id);
        _classifications.Remove(id);
        _deletedClassifications.Add(node.Classification);
        _journal?.VisibleNodes.Remove(id);
    }

    /// <summary>Deletes a relation for good: the store no longer holds it, and saving deletes its row.</summary>
    public void RemoveRelation(RelationKey key)
    {
        var relation = _relations[key];
        if (_journal is null)
            Changes.Relations.Add(key);
        else if (!_journal.Relations.ContainsKey(key))
            _journal.Relations[key] = _journal.Copy() ? relation.Clone() : null;
        _relations.Remove(key);
        Detach(_out, key.Subject, key);
        Detach(_in, key.Object, key);
        _absentRelations.Add(key);
        _journal?.VisibleRelations.Remove(key);
    }

    /// <summary>Adds or replaces a conflict.</summary>
    public void PutConflict(Conflict conflict)
    {
        var existing = _conflicts.GetValueOrDefault(conflict.Id);
        if (_journal is null)
            Changes.Conflicts.Add(conflict.Id);
        else if (!_journal.Conflicts.ContainsKey(conflict.Id))
            _journal.Conflicts[conflict.Id] = existing;
        _conflicts[conflict.Id] = conflict;
        if (existing is null)
        {
            if (!_conflictsByNode.TryGetValue(conflict.Node, out var ids))
                _conflictsByNode[conflict.Node] = ids = [];
            ids.Add(conflict.Id);
        }
    }

    public string NextConflictId() => ConflictPrefix + (_nextConflict++).ToString(CultureInfo.InvariantCulture);

    /// <summary>The number of the next conflict id; a unit applied again sets it to what it started with.</summary>
    public long ConflictSeed
    {
        get => _nextConflict;
        set => _nextConflict = value;
    }

    /// <summary>The node's published state changed.</summary>
    public void MarkVisible(string nodeId)
    {
        if (_nodes.ContainsKey(nodeId))
            _journal?.VisibleNodes.Add(nodeId);
    }

    /// <summary>The relation's published state changed.</summary>
    public void MarkVisible(RelationKey key) => _journal?.VisibleRelations.Add(key);

    public string Pool(string value)
    {
        if (_strings.TryGetValue(value, out var pooled))
            return pooled;
        _strings[value] = value;
        return value;
    }

    // ── loading and saving ─────────────────────────────────────────────────────

    /// <summary>Adds a saved node, without recording a change.</summary>
    public void Load(GraphNode node) => _nodes[node.Id] = node;

    /// <summary>Adds a saved relation, without recording a change.</summary>
    public void Load(GraphRelation relation)
    {
        _relations[relation.Key] = relation;
        Adjacent(_out, relation.Key.Subject).Add(relation.Key);
        Adjacent(_in, relation.Key.Object).Add(relation.Key);
    }

    /// <summary>Continues the conflict ids after <paramref name="highestSeq"/>, the highest number ever given.</summary>
    public void ContinueConflictIds(long highestSeq) => _nextConflict = Math.Max(_nextConflict, highestSeq + 1);

    /// <summary>Adds a saved conflict, without recording a change.</summary>
    public void Load(Conflict conflict)
    {
        _conflicts[conflict.Id] = conflict;
        if (!_conflictsByNode.TryGetValue(conflict.Node, out var ids))
            _conflictsByNode[conflict.Node] = ids = [];
        ids.Add(conflict.Id);
        _nextConflict = Math.Max(_nextConflict, SeqOf(conflict.Id) + 1);
    }

    /// <summary>The number in a conflict id of this store.</summary>
    public static long SeqOf(string conflictId) =>
        conflictId.StartsWith(ConflictPrefix, StringComparison.Ordinal)
        && long.TryParse(conflictId.AsSpan(ConflictPrefix.Length), NumberStyles.None, CultureInfo.InvariantCulture, out var seq)
            ? seq
            : 0;

    /// <summary>Hands over what committed units changed and starts collecting anew.</summary>
    public GraphChanges TakeChanges()
    {
        var changes = Changes;
        Changes = new GraphChanges();
        return changes;
    }

    /// <summary>
    /// Forgets the nodes, relations and conflicts it holds, and what was not saved; keeps the conflict
    /// counter. The next step reads what it needs from the database again.
    /// </summary>
    public void Evict()
    {
        if (_journal is not null)
            throw new InvalidOperationException("A unit is open.");
        var next = _nextConflict;
        Clear();
        _nextConflict = next;
    }

    /// <summary>Forgets everything, the conflict counter included.</summary>
    public void Clear()
    {
        // Cleared and trimmed: after a large batch the tables would keep their size.
        _nodes.Clear();
        _nodes.TrimExcess();
        _relations.Clear();
        _relations.TrimExcess();
        _out.Clear();
        _out.TrimExcess();
        _in.Clear();
        _in.TrimExcess();
        _conflicts.Clear();
        _conflicts.TrimExcess();
        _conflictsByNode.Clear();
        _conflictsByNode.TrimExcess();
        _absentNodes.Clear();
        _absentNodes.TrimExcess();
        _absentRelations.Clear();
        _absentRelations.TrimExcess();
        _classifications.Clear();
        _classifications.TrimExcess();
        _deletedClassifications.Clear();
        _strings.Clear();
        _strings.TrimExcess();
        _nextConflict = 1;
        _journal = null;
        Stale = false;
        Changes = new GraphChanges();
    }

    private void Track(string id, GraphNode? current)
    {
        if (_journal is null)
            Changes.Nodes.Add(id);
        else if (!_journal.Nodes.ContainsKey(id))
            _journal.Nodes[id] = _journal.Copy() ? current?.Clone() : null;
    }

    private static HashSet<RelationKey> Adjacent(Dictionary<string, HashSet<RelationKey>> index, string id)
    {
        if (!index.TryGetValue(id, out var set))
            index[id] = set = [];
        return set;
    }

    private static void Detach(Dictionary<string, HashSet<RelationKey>> index, string id, RelationKey key)
    {
        if (index.TryGetValue(id, out var set) && set.Remove(key) && set.Count == 0)
            index.Remove(id);
    }

    /// <summary>A held lock, released on dispose.</summary>
    public readonly struct Lease : IDisposable
    {
        private readonly SemaphoreSlim _lock;

        public Lease(SemaphoreSlim @lock)
        {
            _lock = @lock;
            @lock.Wait();
        }

        public void Dispose() => _lock.Release();
    }

    /// <summary>
    /// The state before a unit of everything it touched; null for what it created. Once it touched more
    /// than its copy limit, only what it touched (<see cref="KeepBefore"/> false).
    /// </summary>
    private sealed class Journal(long nextConflict, int copyLimit)
    {
        public long NextConflict { get; } = nextConflict;
        public bool KeepBefore { get; private set; } = true;

        /// <summary>Whether to copy the next element it touches; past the limit it drops the copies it has.</summary>
        public bool Copy()
        {
            if (KeepBefore && Nodes.Count + Relations.Count >= copyLimit)
            {
                KeepBefore = false;
                foreach (var id in Nodes.Keys.ToList())
                    Nodes[id] = null;
                foreach (var key in Relations.Keys.ToList())
                    Relations[key] = null;
            }
            return KeepBefore;
        }

        public Dictionary<string, GraphNode?> Nodes { get; } = new(StringComparer.Ordinal);
        public Dictionary<RelationKey, GraphRelation?> Relations { get; } = [];
        public Dictionary<string, Conflict?> Conflicts { get; } = new(StringComparer.Ordinal);
        public HashSet<string> VisibleNodes { get; } = new(StringComparer.Ordinal);
        public HashSet<RelationKey> VisibleRelations { get; } = [];
    }
}

/// <summary>
/// What changed since the last save: the ids and keys whose saved row is stale. One the store no
/// longer holds was deleted, and so is its row.
/// </summary>
public sealed class GraphChanges
{
    public HashSet<string> Nodes { get; } = new(StringComparer.Ordinal);
    public HashSet<RelationKey> Relations { get; } = [];
    public HashSet<string> Conflicts { get; } = new(StringComparer.Ordinal);

    public bool IsEmpty => Nodes.Count == 0 && Relations.Count == 0 && Conflicts.Count == 0;
}

/// <summary>What a committed unit touched, and of that what readers see changed.</summary>
public sealed record UnitChanges(
    IReadOnlyList<string> Nodes,
    IReadOnlyList<string> VisibleNodes,
    IReadOnlyList<RelationKey> VisibleRelations,
    IReadOnlyList<string> Conflicts);
