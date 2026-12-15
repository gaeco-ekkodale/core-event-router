// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Gaeco.EventRouter.Api.Batches;
using Gaeco.EventRouter.Api.Graph;
using Gaeco.Graph.Contracts;

namespace Gaeco.EventRouter.Api.Routing;

/// <summary>What a unit is: a batch, or a single change (a batch of one, keyed by its event id).</summary>
/// <param name="Module">The module whose inbox it came from.</param>
/// <param name="Source">The effective source.</param>
/// <param name="Mode">For a batch, the <see cref="BatchMode"/> of its <c>BatchCompleted</c>.</param>
public sealed record UnitInfo(string Module, string? BatchId, string? EventId, string Source, Guid UseCase, string? Actor = null, string? Mode = null)
{
    public bool IsBatch => BatchId is not null;

    /// <summary>A snapshot batch: the source's complete state, which withdraws what it leaves out.</summary>
    public bool IsSnapshot => IsBatch && Mode == BatchMode.Snapshot;

    public string CausedBy => BatchId ?? EventId ?? string.Empty;
}

/// <summary>How a unit ended and everything to publish.</summary>
/// <param name="Outcome">Accepted, Ignored, Conflict (applied, with open conflicts) or Rejected.</param>
/// <param name="BatchStatus">One of <see cref="Batches.BatchStatus"/> for the batch row.</param>
/// <param name="Conflicts">The open conflicts the unit created.</param>
/// <param name="Reasons">Why it was rejected.</param>
public sealed record UnitResult(
    UnitInfo Unit,
    DecisionOutcome Outcome,
    string BatchStatus,
    IReadOnlyList<OutgoingMessage> Messages,
    int Nodes,
    int Relations,
    int Conflicts,
    long Events,
    IReadOnlyList<string> Reasons)
{
    /// <summary>The use cases whose state topic got the batch's <c>BatchApplied</c>.</summary>
    public IReadOnlyList<Guid> BatchAppliedTo { get; init; } = [];
}

/// <summary>
/// The router's rules: checks changes against the projections and the graph, and applies them to the
/// graph with existence, archive and the git-like merge.
/// </summary>
/// <remarks>
/// <para>
/// A unit is validated first (<see cref="Validate"/>, every change against the rules), then applied
/// between <see cref="Begin"/> and <see cref="Finish"/>. A violation found while applying (a stale
/// conflict decision from the router UI) rolls the whole unit back.
/// </para>
/// <para>
/// The same rules hold for every writer. A change states only what changes: a <see cref="NodeUpserted"/>
/// sets the listed values, and without <c>BasedOn</c> also asserts the node. <see cref="NodeDeleted"/>
/// withdraws the source's statement: its existence claim and its values. A snapshot batch is the
/// source's complete state in the use case: what it leaves out (a node, a relation, a property) is
/// withdrawn. <c>BasedOn</c> only decides what conflicts are checked against: everything changed
/// since that version; without it, what the source said itself last time. What meets a newer change
/// becomes an open conflict, the rest is applied; every conflict stays in the router.
/// </para>
/// <para>
/// Once no source knows a node any more, it is deleted for good (<see cref="Delete"/>): the node and
/// every relation at it leave the graph, and their readers get tombstones.
/// </para>
/// </remarks>
/// <param name="relations">What a relation the ontologies do not allow comes to; rejected when null.</param>
public sealed class ChangeEngine(GraphStore graph, IGraphRules rules, TimeProvider clock, RelationCheck? relations = null)
{
    public const int MaxReasons = 50;

    private ValueSetter? _setter;
    private readonly RelationCheck _relations = relations ?? RelationCheck.Rejecting;

    // ── validation ─────────────────────────────────────────────────────────────

    /// <summary>
    /// The use cases and classifications validating and publishing these changes looks up, to read the
    /// rules ahead: the classifications of the changed nodes, of both ends of a relation, and of both
    /// ends of every relation at a withdrawn node, which may be deleted.
    /// </summary>
    public (IReadOnlyCollection<Guid> UseCases, IReadOnlyCollection<string> Classifications) Needs(IEnumerable<GraphChange> changes)
    {
        var useCases = new HashSet<Guid>();
        var classifications = new HashSet<string>(StringComparer.Ordinal);
        foreach (var change in changes)
        {
            useCases.Add(change.UseCase);
            if (change.Classification is { } classification)
                classifications.Add(classification);
            if (graph.ClassificationOf(change.NodeId) is { } held)
                classifications.Add(held);
            if (change.Relation is { } relation && graph.ClassificationOf(relation.Object) is { } other)
                classifications.Add(other);
            if (change.Kind == ChangeKind.Withdraw)
            {
                foreach (var key in graph.RelationsAt(change.NodeId).Select(r => r.Key))
                    classifications.UnionWith(new[] { graph.ClassificationOf(key.Subject), graph.ClassificationOf(key.Object) }.OfType<string>());
            }
        }
        return (useCases, classifications);
    }

    /// <summary>
    /// Checks a change against the rules; nodes upserted earlier in the unit count as known. Asserting
    /// needs write rights of the sender's use case: on the classification of the node and every
    /// property it sets, and for a relation on one of its ends while it may read both; so does a
    /// status. An asserted relation must be one the ontologies allow. Withdrawing needs none.
    /// </summary>
    public void Validate(GraphChange change, Validation validation)
    {
        var useCase = change.UseCase;
        if (validation.UseCase is { } batchUseCase && useCase != batchUseCase)
        {
            validation.Fail($"{change.Label}: use case {useCase}, but the batch belongs to {batchUseCase}.");
            return;
        }
        if (validation.Source is { } batchSource && change.Source != batchSource)
        {
            validation.Fail($"{change.Label}: source {change.Source}, but the batch belongs to {batchSource}.");
            return;
        }
        if (validation.Snapshot && change.BasedOn is not null)
            validation.Fail($"{change.Label}: a snapshot batch carries no BasedOn; send changes based on a version as single changes or in a change batch.");
        if (validation.Snapshot && change.Status is not null)
            validation.Fail($"{change.Label}: a snapshot batch carries no Status; archive with a single change or in a change batch.");
        if (!rules.UseCaseExists(useCase))
        {
            validation.Fail($"Use case {useCase} does not exist ({change.Label}).");
            return;
        }
        if (change.Resolves is { } resolves)
        {
            if (graph.Conflict(resolves) is null)
                validation.Fail($"{change.Label} resolves conflict {resolves}, which does not exist.");
            if (change.BasedOn is null)
                validation.Fail($"{change.Label} resolves conflict {resolves} without BasedOn.");
        }

        var id = change.NodeId;
        var known = Known(id, validation);
        if (known is null && change.BasedOn is not null)
        {
            validation.Fail(change.Kind == ChangeKind.Upsert
                ? $"Node {id} does not exist; a new node is sent without BasedOn ({change.Label})."
                : $"Node {id} does not exist; BasedOn needs a known node ({change.Label}).");
            return;
        }
        switch (change.Kind)
        {
            case ChangeKind.Upsert:
                var classification = change.Classification!;
                if (known is { } existing && existing != classification)
                    validation.Fail($"Node {id} is a {existing}, the change says {classification}. A node cannot be reclassified.");
                if (CheckClassification(change, classification, validation))
                    CheckProperties(change, classification, validation);
                if (known is null)
                {
                    validation.Created[id] = classification;
                    CheckHeldRelations(id, classification, validation);
                }
                break;

            case ChangeKind.SetValues:
                if (known is not { } target)
                {
                    validation.Fail($"Node {id} does not exist ({change.Label}).");
                    break;
                }
                if (CheckClassification(change, target, validation))
                    CheckProperties(change, target, validation);
                break;

            case ChangeKind.RelationUpsert:
                CheckRelation(change, known, validation);
                break;

            case ChangeKind.RelationDelete:
                validation.Release(change.Relation!.Value);
                break;

            // Withdrawing needs no right: a writer may always take back its own statement. A node the
            // unit created only its source knows, so withdrawing it deletes it.
            case ChangeKind.Withdraw:
                validation.Created.Remove(id);
                break;
        }
    }

    private string? Known(string id, Validation validation) =>
        graph.ClassificationOf(id) ?? validation.Created.GetValueOrDefault(id);

    /// <summary>A guideline defines the classification and the sender's use case may write it.</summary>
    private bool CheckClassification(GraphChange change, string classification, Validation validation)
    {
        if (!rules.IsDefined(classification))
            validation.Fail($"No guideline defines {classification} ({change.Label}).");
        else if (rules.RightsOf(change.UseCase, classification) is not { CanWrite: true })
            validation.Fail($"Use case {change.UseCase} may not write {classification} ({change.Label}).");
        else
            return true;
        return false;
    }

    /// <summary>Every property set is one of the classification, and the sender's use case may write it.</summary>
    private void CheckProperties(GraphChange change, string classification, Validation validation)
    {
        var properties = (change.Set?.Keys ?? []).Concat(change.Unset ?? []).Distinct().ToList();
        var known = rules.PropertiesOf(classification);
        var unknown = properties.Where(p => !known.Contains(p)).ToList();
        if (unknown.Count > 0)
            validation.Fail($"{classification} has no propert{(unknown.Count == 1 ? "y" : "ies")} {string.Join(", ", unknown)} ({change.Label}).");
        var writable = rules.RightsOf(change.UseCase, classification)?.Write ?? new HashSet<string>();
        var refused = properties.Where(p => known.Contains(p) && !writable.Contains(p)).ToList();
        if (refused.Count > 0)
            validation.Fail($"Use case {change.UseCase} may not write {string.Join(", ", refused)} of {classification} ({change.Label}).");
    }

    /// <summary>
    /// A relation: as in the access rights of the modules, the sender's use case may read both ends and
    /// write at least one. A new relation needs its subject, which carries its version; an end the
    /// graph does not know yet is not checked. Asserted (not removed by <c>Status: Archived</c>), it must
    /// be one the ontologies allow; with an object not known yet, that is checked once the unit creates
    /// the object (<see cref="CheckHeldRelations"/>), or not at all.
    /// </summary>
    private void CheckRelation(GraphChange change, string? subject, Validation validation)
    {
        var key = change.Relation!.Value;
        if (subject is null)
        {
            validation.Fail($"Node {key.Subject} does not exist; a relation needs its subject ({change.Label}).");
            return;
        }
        var @object = Known(key.Object, validation);
        var ends = new[] { subject, @object }.OfType<string>().Distinct(StringComparer.Ordinal).ToList();
        var rights = ends.Select(end => (End: end, Rights: rules.RightsOf(change.UseCase, end))).ToList();
        if (rights.FirstOrDefault(r => r.Rights is null) is { End: { } unreadable })
            validation.Fail($"Use case {change.UseCase} may not read {unreadable} ({change.Label}).");
        else if (!rights.Any(r => r.Rights!.CanWrite))
            validation.Fail($"Use case {change.UseCase} may write neither end of the relation ({change.Label}).");

        if (change.Status == NodeStatus.Archived)
            return;
        if (@object is null)
            validation.Hold(key, subject, change.Module);
        else
            CheckOntology(change.Module, key, subject, @object, change.Label, validation);
    }

    /// <summary>The relations of the unit held until it creates their object, checked now that it does.</summary>
    private void CheckHeldRelations(string id, string classification, Validation validation)
    {
        if (validation.TakeHeld(id) is not { } held)
            return;
        foreach (var relation in held)
            CheckOntology(relation.Module, relation.Key, relation.Subject, classification, $"{GraphEventTypes.RelationUpserted} {relation.Key.Subject} -[{relation.Key.Predicate}]-> {id}", validation);
    }

    /// <summary>The ontologies allow the relation; otherwise it is refused, or in warn mode logged (<see cref="RelationCheck"/>).</summary>
    private void CheckOntology(string module, RelationKey key, string subject, string @object, string label, Validation validation)
    {
        if (rules.RelationRefusal(subject, key.Predicate, @object) is { } reason
            && _relations.Refusal(module, key.Predicate, reason) is { } refusal)
        {
            validation.Fail($"{refusal} ({label})");
        }
    }

    // ── applying ───────────────────────────────────────────────────────────────

    /// <summary>Validates and applies a unit held in memory as a whole: a single change, or a small batch.</summary>
    public UnitResult Process(UnitInfo unit, IReadOnlyList<GraphChange> changes)
    {
        var validation = Validation.For(unit);
        foreach (var change in changes)
            Validate(change, validation);
        if (validation.Failed)
            return Rejected(unit, validation.Reasons, changes.Count, Echo(unit, changes.FirstOrDefault()?.NodeId));

        var application = Begin(unit);
        try
        {
            foreach (var change in changes)
                Apply(change, application);
            return Finish(application);
        }
        catch
        {
            if (graph.InUnit)
                graph.Rollback();
            throw;
        }
    }

    /// <summary>Starts applying a validated unit.</summary>
    /// <param name="at">
    /// The time every step of the unit is applied at, in whole milliseconds; the clock per step when
    /// null. Applying a unit again on the same graph with the same time gives the same result.
    /// </param>
    /// <param name="copyLimit">See <see cref="GraphStore.Begin"/>.</param>
    public Application Begin(UnitInfo unit, DateTimeOffset? at = null, int copyLimit = int.MaxValue)
    {
        graph.Begin(copyLimit);
        return new Application(unit) { At = at };
    }

    /// <summary>The current time in whole milliseconds, as the node rows keep it.</summary>
    public DateTimeOffset Now() => DateTimeOffset.FromUnixTimeMilliseconds(clock.GetUtcNow().ToUnixTimeMilliseconds());

    /// <summary>Applies one change of the unit in order.</summary>
    public void Apply(GraphChange change, Application application)
    {
        application.Events++;
        var violations = application.Violations.Count;
        var now = Step(application);

        if (change.Resolves is { } resolves && !CanResolve(change, resolves, application))
            return;

        switch (change.Kind)
        {
            case ChangeKind.Upsert:
                NodeUpserted(change, application, now);
                break;
            case ChangeKind.SetValues:
                if (EditNode(change, application) is { } changed)
                    Change(changed, change, application, now);
                break;
            case ChangeKind.Withdraw:
                application.NodeId = change.NodeId;
                application.Upserted.Remove(change.NodeId);
                if (graph.Node(change.NodeId) is not null)
                    NodeWithdrawn(graph.EditNode(change.NodeId), change, application, now);
                break;
            case ChangeKind.RelationUpsert when change.Status == NodeStatus.Archived:
                RelationRemoved(change, application, now);
                break;
            case ChangeKind.RelationUpsert:
                application.Asserted.Add(change.Relation!.Value);
                RelationAsserted(change, application, now);
                break;
            case ChangeKind.RelationDelete:
                application.Asserted.Remove(change.Relation!.Value);
                RelationWithdrawn(change, change.Relation!.Value, application, now);
                break;
        }
        EndStep(application);

        if (change.Resolves is { } resolved
            && application.Violations.Count == violations
            && graph.Conflict(resolved) is { Status: ConflictStatus.Open } conflict)
        {
            Close(conflict, ConflictStatus.Resolved, change.Actor ?? change.Source, application, now);
        }
    }

    /// <summary>
    /// Marks a conflict resolved without changing anything: what is in effect stays. As for a single
    /// change that changed nothing, <see cref="Finish"/> echoes the node's state to the unit's use case.
    /// </summary>
    public void KeepCurrent(string conflictId, string closedBy, Application application)
    {
        if (graph.Conflict(conflictId) is not { } conflict)
            application.Violations.Add($"Conflict {conflictId} does not exist.");
        else if (conflict.Status != ConflictStatus.Open)
            application.Violations.Add($"Conflict {conflictId} is {conflict.Status}, not open.");
        else
        {
            application.NodeId = conflict.Node;
            Close(conflict, ConflictStatus.Resolved, closedBy, application, clock.GetUtcNow());
        }
    }

    /// <summary>
    /// Ends the unit: rolls it back on a violation, otherwise withdraws, for a snapshot batch, what the
    /// source delivered before through its use case and the batch left out, and keeps the unit.
    /// Publishes node states, relation states and, for a batch, <see cref="Gaeco.Graph.Contracts.BatchApplied"/>
    /// to every use case that may read them (<see cref="StateMessages"/>), after the tombstones of what it
    /// deleted; the states are built from the graph as they are read. A single change that did not change
    /// its node (the subject of a relation) publishes the node's state to its sender's use case anyway, so
    /// the sender sees it was handled.
    /// </summary>
    /// <remarks>The rules must hold the rights on the classifications of everything the unit touched.</remarks>
    public UnitResult Finish(Application application)
    {
        var unit = application.Unit;
        if (application.Violations.Count > 0)
        {
            graph.Rollback();
            return Rejected(unit, application.Violations, application.Events, Echo(unit, application.NodeId));
        }
        if (unit.IsSnapshot)
            ReplaceSource(application);

        var changes = graph.Commit();
        var echo = !unit.IsBatch && application.NodeId is { } nodeId && !changes.VisibleNodes.Contains(nodeId)
            ? Echo(unit, nodeId)
            : [];

        var opened = application.Opened.Count;
        // A node or relation deleted and created again counts once.
        var nodes = changes.VisibleNodes.Count + application.DeletedNodes.Select(p => p.Id).Except(changes.VisibleNodes, StringComparer.Ordinal).Count();
        var relations = changes.VisibleRelations.Count + application.DeletedRelations.Select(p => p.Key).Except(changes.VisibleRelations).Count();
        var batch = unit.IsBatch
            ? new BatchApplied
            {
                BatchId = unit.BatchId!,
                App = unit.Module,
                Source = unit.Source,
                Nodes = nodes,
                Relations = relations,
                Conflicts = opened,
            }
            : null;

        var outcome = opened > 0 ? DecisionOutcome.Conflict
            : nodes == 0 && relations == 0 && application.Closed.Count == 0 ? DecisionOutcome.Ignored
            : DecisionOutcome.Accepted;
        var messages = new StateMessages(graph, rules, changes.VisibleNodes, changes.VisibleRelations, unit.CausedBy, unit.Module, echo, batch, unit.UseCase,
            Tombstones(application));
        return new UnitResult(unit, outcome, BatchStatus.Applied, messages,
            nodes, relations, opened, application.Events, [])
        {
            BatchAppliedTo = messages.BatchAppliedTo,
        };
    }

    /// <summary>
    /// The tombstones of what the unit deleted, for every use case that may read it: a relation that
    /// existed to those that may read both its ends, then a node to those that may read its
    /// classification. They go ahead of the states, so a node the unit created again ends with its new state.
    /// </summary>
    private List<OutgoingMessage> Tombstones(Application application)
    {
        var unit = application.Unit;
        var tombstones = new List<OutgoingMessage>();
        foreach (var (key, subject, @object) in application.DeletedRelations)
        {
            foreach (var useCase in RouterMessages.RelationReaders(rules, subject, @object))
                tombstones.Add(RouterMessages.Tombstone(useCase, key.Key, GraphEventTypes.RelationDeleted, unit.CausedBy, unit.Module));
        }
        foreach (var (id, classification) in application.DeletedNodes)
        {
            foreach (var reader in rules.ReadersOf(classification))
                tombstones.Add(RouterMessages.Tombstone(reader.UseCase, GraphKeys.Node(id), GraphEventTypes.NodeDeleted, unit.CausedBy, unit.Module));
        }
        return tombstones.DistinctBy(m => (m.Topic, m.Key)).ToList();
    }

    /// <summary>A unit rejected as a whole, with at most <see cref="MaxReasons"/> reasons.</summary>
    /// <param name="echo">For a single change: its node's state again (<see cref="Echo"/>).</param>
    public static UnitResult Rejected(UnitInfo unit, IReadOnlyCollection<string> reasons, long events, IReadOnlyList<OutgoingMessage>? echo = null) =>
        new(unit, DecisionOutcome.Rejected, BatchStatus.Rejected, echo ?? [], 0, 0, 0, events, reasons.Take(MaxReasons).ToList());

    /// <summary>
    /// For a single change: the state of its node (the subject of a relation) as it is, caused by the
    /// change, on the state topic of the sender's use case, so the sender sees the change was handled.
    /// A removed relation is only a tombstone, so this is how its sender learns of it. Nothing for a
    /// batch, or for a node the sender's use case may not read.
    /// </summary>
    public IReadOnlyList<OutgoingMessage> Echo(UnitInfo unit, string? nodeId) =>
        !unit.IsBatch && nodeId is not null && graph.Node(nodeId) is { } node && rules.RightsOf(unit.UseCase, node.Classification) is { } rights
            ? [RouterMessages.NodeState(node, new Reader(unit.UseCase, rights.Read), unit.CausedBy, unit.Module)]
            : [];

    private bool CanResolve(GraphChange change, string resolves, Application application)
    {
        var conflict = graph.Conflict(resolves);
        if (conflict is null || conflict.Status != ConflictStatus.Open)
            application.Violations.Add($"Conflict {resolves} is {conflict?.Status ?? "unknown"}, not open.");
        else if (conflict.Node != change.NodeId)
            application.Violations.Add($"Conflict {resolves} is about node {conflict.Node}, not {change.NodeId}.");
        else if (graph.Node(conflict.Node) is { } node && change.BasedOn != node.Version)
            application.Violations.Add($"Resolving conflict {resolves} needs the current version {node.Version} of node {node.Id}, not {change.BasedOn}.");
        else
            return true;
        return false;
    }

    /// <summary>Starts one step of the unit (an event, or the withdrawal of a source); returns its time.</summary>
    private DateTimeOffset Step(Application application)
    {
        application.Bumped.Clear();
        application.Delivered.Clear();
        return application.At ?? Now();
    }

    /// <summary>A contribution records the node version after the step that delivered it.</summary>
    private static void EndStep(Application application)
    {
        foreach (var (node, property, source) in application.Delivered)
        {
            if (property.Contributions.TryGetValue(source, out var contribution) && contribution.Version != node.Version)
                property.Contributions[source] = contribution with { Version = node.Version };
        }
    }

    /// <summary>
    /// A snapshot batch is its source's complete state: what the source delivered before through the
    /// batch's use case and the batch does not hold any more is withdrawn, nodes with their values and
    /// relations. What it delivered through another use case stays. The source is always the batch's
    /// module or one of its sub-sources, so a module never withdraws another module's statements.
    /// </summary>
    private void ReplaceSource(Application application)
    {
        var unit = application.Unit;
        if (!GraphSources.BelongsTo(unit.Source, unit.Module))
            throw new InvalidOperationException($"Source {unit.Source} does not belong to module {unit.Module}.");
        var now = Step(application);
        WithdrawSource(application, unit.Source, unit.UseCase,
            n => !application.Upserted.Contains(n.Id), r => !application.Asserted.Contains(r.Key), now);
        EndStep(application);
    }

    /// <summary>
    /// The nodes a snapshot batch deletes when it ends (<see cref="Finish"/>): those its source delivered
    /// through the batch's use case, the batch left out, and no other source knows. What deleting them
    /// reads must be held before.
    /// </summary>
    public IReadOnlyList<string> SnapshotDeletes(Application application)
    {
        var unit = application.Unit;
        if (!unit.IsSnapshot)
            return [];
        return graph.Nodes
            .Where(n => n.Provenance.GetValueOrDefault(unit.Source) == unit.UseCase && !application.Upserted.Contains(n.Id)
                        && n.Existence.Keys.All(s => s == unit.Source))
            .Select(n => n.Id)
            .ToList();
    }

    /// <summary>
    /// Withdraws every source that delivered through <paramref name="useCase"/> from the nodes and
    /// relations of a page, as if each had sent an empty snapshot batch: a deleted use case. A node no
    /// other source knows is deleted (<see cref="Delete"/>), so what deleting it reads must be held
    /// before (<see cref="UseCaseDeletes"/>); values set without asserting a node stay. What the graph
    /// holds beyond the page, e.g. the subjects of relations at a deleted node, stays as it is.
    /// </summary>
    public void WithdrawUseCase(Application application, Guid useCase, IReadOnlySet<string> nodes, IReadOnlySet<RelationKey> relations)
    {
        var now = Step(application);
        var sources = graph.Nodes.Where(n => nodes.Contains(n.Id)).SelectMany(n => n.Provenance)
            .Concat(graph.Relations.Where(r => relations.Contains(r.Key)).SelectMany(r => r.Provenance))
            .Where(p => p.Value == useCase)
            .Select(p => p.Key)
            .Distinct(StringComparer.Ordinal)
            .Order(StringComparer.Ordinal)
            .ToList();
        foreach (var source in sources)
            WithdrawSource(application, source, useCase, n => nodes.Contains(n.Id), r => relations.Contains(r.Key), now);
        EndStep(application);
    }

    /// <summary>
    /// The nodes of a page <see cref="WithdrawUseCase"/> deletes: those every source that knows them
    /// delivered through the use case.
    /// </summary>
    public IReadOnlyList<string> UseCaseDeletes(Guid useCase, IEnumerable<string> nodes) =>
        nodes.Select(graph.Node).OfType<GraphNode>()
            .Where(n => n.Existence.Count > 0 && n.Existence.Keys.All(s => n.Provenance.GetValueOrDefault(s) == useCase))
            .Select(n => n.Id)
            .ToList();

    /// <summary>Withdraws the source from the nodes, then the relations, it delivered through the use case and that are in scope.</summary>
    private void WithdrawSource(
        Application application, string source, Guid useCase, Func<GraphNode, bool> nodesInScope, Func<GraphRelation, bool> relationsInScope,
        DateTimeOffset now)
    {
        var unit = application.Unit;
        var withdraw = new GraphChange
        {
            Module = unit.Module,
            Kind = ChangeKind.Withdraw,
            EventType = GraphEventTypes.BatchCompleted,
            EventId = unit.CausedBy,
            UseCase = useCase,
            Source = source,
            Actor = unit.Actor,
            BatchId = unit.BatchId,
            NodeId = string.Empty,
        };

        var nodes = graph.Nodes
            .Where(n => n.Provenance.GetValueOrDefault(source) == useCase && nodesInScope(n))
            .Select(n => n.Id)
            .ToList();
        foreach (var id in nodes)
            NodeWithdrawn(graph.EditNode(id), withdraw with { NodeId = id }, application, now);

        var relations = graph.Relations
            .Where(r => r.Provenance.GetValueOrDefault(source) == useCase && relationsInScope(r))
            .Select(r => r.Key)
            .ToList();
        foreach (var key in relations)
            RelationWithdrawn(withdraw with { Kind = ChangeKind.RelationDelete, NodeId = key.Subject, Relation = key }, key, application, now);
    }

    // ── nodes ──────────────────────────────────────────────────────────────────

    private GraphNode? EditNode(GraphChange change, Application application)
    {
        application.NodeId = change.NodeId;
        if (graph.Node(change.NodeId) is null)
        {
            application.Violations.Add($"Node {change.NodeId} does not exist ({change.Label}).");
            return null;
        }
        return graph.EditNode(change.NodeId);
    }

    /// <summary>
    /// Without <c>BasedOn</c> the source asserts the node: it is created if missing. Then the change's
    /// values and status.
    /// </summary>
    private void NodeUpserted(GraphChange change, Application application, DateTimeOffset now)
    {
        var id = change.NodeId;
        application.NodeId = id;
        var asserts = change.BasedOn is null;
        GraphNode node;
        if (graph.Node(id) is null)
        {
            if (!asserts)
            {
                application.Violations.Add($"Node {id} does not exist; a new node is sent without BasedOn.");
                return;
            }
            node = graph.AddNode(id, change.Classification!, now);
            Bump(node, application, now);
        }
        else
            node = graph.EditNode(id);

        if (asserts)
        {
            application.Upserted.Add(id);
            node.Existence.TryAdd(graph.Pool(change.Source), now);
            // The use case it came through; the latest delivery decides.
            if (node.Provenance.GetValueOrDefault(change.Source) != change.UseCase)
                node.Provenance[graph.Pool(change.Source)] = change.UseCase;
        }
        Change(node, change, application, now);
    }

    /// <summary>
    /// The values and the status a change states. In a snapshot batch the values are the source's
    /// complete values of the node; otherwise only the listed ones change. An archive is checked
    /// against <c>BasedOn</c> before the change's own values move the node on.
    /// </summary>
    private void Change(GraphNode node, GraphChange change, Application application, DateTimeOffset now)
    {
        var archive = change.Status == NodeStatus.Archived && !ArchiveMeetsNewerChange(node, change, application, now);
        if (change.Status == NodeStatus.Active)
            Restore(node, change, application, now);

        var changed = application.ValueChanges;
        if (application.Unit.IsSnapshot)
            ReplaceValues(node, change, application, now);
        else
            SetValues(node, change, application, now);

        if (archive)
            Archive(node, change, application, now);
        else if (change.Status is null && application.ValueChanges > changed
                 && node.Archived is { Cause: ArchiveCause.Manual } archived && archived.By != change.Source)
            OpenArchivedConflict(node, archived, change, application, now);
    }

    /// <summary>A snapshot batch's values of a node are exactly what the source has: a property it leaves out is withdrawn.</summary>
    private void ReplaceValues(GraphNode node, GraphChange change, Application application, DateTimeOffset now)
    {
        var values = change.Set ?? new Dictionary<string, string?>();
        foreach (var (property, value) in values)
            SetValue(node, property, value, change, application, now);
        foreach (var property in node.Properties.Where(p => p.Value.Contributions.ContainsKey(change.Source) && !values.ContainsKey(p.Key)).Select(p => p.Key).ToList())
            Unset(node, property, change, application, now);
    }

    private void SetValues(GraphNode node, GraphChange change, Application application, DateTimeOffset now)
    {
        foreach (var (property, value) in change.Set ?? new Dictionary<string, string?>())
            SetValue(node, property, value, change, application, now);
        foreach (var property in change.Unset ?? [])
            Unset(node, property, change, application, now);
    }

    /// <summary>
    /// The source withdraws its statement: its existence claim and every value it delivered. With
    /// <c>BasedOn</c> a value someone changed since stays, as an open conflict. Once no source knows the
    /// node, it is deleted for good (<see cref="Delete"/>), even if archived by hand.
    /// </summary>
    private void NodeWithdrawn(GraphNode node, GraphChange change, Application application, DateTimeOffset now)
    {
        var source = change.Source;
        var removed = node.Existence.Remove(source);
        node.Provenance.Remove(source);
        if (removed && node.Existence.Count == 0)
        {
            Delete(node, change, application, now);
            return;
        }
        foreach (var property in node.Properties.Where(p => p.Value.Contributions.ContainsKey(source)).Select(p => p.Key).ToList())
            Unset(node, property, change, application, now);
    }

    /// <summary>
    /// An archive based on a version after which a property changed: the node stays as it is, and the
    /// router keeps an open conflict.
    /// </summary>
    private bool ArchiveMeetsNewerChange(GraphNode node, GraphChange change, Application application, DateTimeOffset now)
    {
        if (change.BasedOn is not { } basedOn || change.Resolves is not null
            || node.Properties.Values.Where(p => p.LastChangedVersion > basedOn).OrderByDescending(p => p.LastChangedVersion).FirstOrDefault() is not { } newer)
            return false;
        OpenConflict(ConflictKind.Archive, node, change, application, now,
            @base: new ConflictSide { Source = change.Source, Version = basedOn },
            current: new ConflictSide
            {
                Value = node.Archived is null ? "active" : "archived",
                Source = newer.SetBy?.Source,
                Actor = newer.SetBy?.Actor,
                Version = newer.LastChangedVersion,
                At = newer.SetBy?.At,
            },
            other: Other(change, "archived", now));
        return true;
    }

    /// <summary>Archives the node by hand for everyone, even while sources still deliver it.</summary>
    private void Archive(GraphNode node, GraphChange change, Application application, DateTimeOffset now)
    {
        if (node.Archived is { Cause: ArchiveCause.Manual })
            return;
        Bump(node, application, now);
        node.Archived = new ArchiveState(graph.Pool(change.Source), now, ArchiveCause.Manual);
        CloseArchiveConflicts(node, change, application, now);
    }

    /// <summary>
    /// Restores a node archived by hand; only its archiver may (or a conflict decision in the router UI).
    /// Anyone else opens a conflict. A node no source knows any more is back once a source asserts it.
    /// </summary>
    private void Restore(GraphNode node, GraphChange change, Application application, DateTimeOffset now)
    {
        if (node.Archived is not { Cause: ArchiveCause.Manual } archived)
            return;
        if (archived.By != change.Source && change.Resolves is null)
        {
            OpenArchivedConflict(node, archived, change, application, now);
            return;
        }
        Bump(node, application, now);
        node.Archived = null;
        CloseArchiveConflicts(node, change, application, now);
    }

    /// <summary>
    /// Someone other than the archiver changed or restored a node archived by hand: it stays archived,
    /// and the router keeps an open conflict, one per node and sender.
    /// </summary>
    private void OpenArchivedConflict(GraphNode node, ArchiveState archived, GraphChange change, Application application, DateTimeOffset now)
    {
        if (OpenConflicts(node, c => c.Kind == ConflictKind.Archive && IsOwn(c, change)).Count > 0)
            return;
        OpenConflict(ConflictKind.Archive, node, change, application, now,
            @base: change.BasedOn is { } basedOn ? new ConflictSide { Source = change.Source, Version = basedOn } : null,
            current: new ConflictSide { Value = "archived", Source = archived.By, Version = node.Version, At = archived.At },
            other: Other(change, "active", now));
    }

    /// <summary>
    /// Deletes the node for good: its open conflicts are closed, every relation from and to it leaves
    /// the graph (one that existed changes its subject, as any relation that disappears), and so does
    /// the node. A later delivery of the id creates a new node, at version 1.
    /// </summary>
    private void Delete(GraphNode node, GraphChange change, Application application, DateTimeOffset now)
    {
        var id = node.Id;
        foreach (var conflict in OpenConflicts(node, _ => true))
            CloseBy(conflict, change, application, now);
        foreach (var relation in graph.RelationsAt(id).ToList())
        {
            var key = relation.Key;
            if (relation.Exists)
            {
                application.DeletedRelations.Add((key, graph.ClassificationOf(key.Subject), graph.ClassificationOf(key.Object)));
                if (key.Subject != id)
                    BumpSubject(key.Subject, application, now);
            }
            if (key.Subject != id)
                CloseRelationConflicts(key, change, application, now);
            graph.RemoveRelation(key);
        }
        application.DeletedNodes.Add((id, node.Classification));
        graph.RemoveNode(id);
    }

    // ── values ─────────────────────────────────────────────────────────────────

    private void SetValue(GraphNode node, string property, string? value, GraphChange change, Application application, DateTimeOffset now)
    {
        var state = node.Properties.GetValueOrDefault(property);
        if (change.BasedOn is { } basedOn)
        {
            if (state is not null && state.LastChangedVersion > basedOn && !(state.HasValue && state.Value == value))
            {
                OpenConflict(ConflictKind.Value, node, change, application, now,
                    @base: new ConflictSide { Source = change.Source, Version = basedOn },
                    current: SideOf(state),
                    other: Other(change, value, now),
                    property: property);
                return;
            }
            Write(node, property, value, change, application, now);
            if (node.Properties[property] is { HasValue: true } agreed && agreed.Value == value)
                CloseOwn(node, property, change, application, now);
            return;
        }

        var source = change.Source;
        var mine = state?.Contributions.GetValueOrDefault(source);
        // The source repeats its merge base: whatever is current since then stays.
        if (mine is not null && mine.Value == value)
            return;

        if (state is { HasValue: true, SetBy: { } setter } && setter.Source != source && state.Value != value
            && (mine is null || state.LastChangedVersion > mine.Version))
        {
            OpenConflict(ConflictKind.Value, node, change, application, now,
                @base: mine is null ? null : new ConflictSide { Value = mine.Value, Source = source, Version = mine.Version },
                current: SideOf(state),
                other: Other(change, value, now),
                property: property);
            Deliver(node, state, value, change, application, now);
            return;
        }
        Write(node, property, value, change, application, now);
        // The source now agrees with the value in effect.
        if (node.Properties[property] is { HasValue: true } written && written.Value == value)
            CloseOwn(node, property, change, application, now);
    }

    private void Write(GraphNode node, string property, string? value, GraphChange change, Application application, DateTimeOffset now)
    {
        if (!node.Properties.TryGetValue(property, out var state))
            node.Properties[graph.Pool(property)] = state = new PropertyState();
        Deliver(node, state, value, change, application, now);
        if (state.HasValue && state.Value == value)
            return;

        Bump(node, application, now);
        application.ValueChanges++;
        state.HasValue = true;
        state.Value = value;
        state.LastChangedVersion = node.Version;
        state.SetBy = Setter(change.Source, change.Actor, now);
        Supersede(node, property, change, application, now);
    }

    private void Unset(GraphNode node, string property, GraphChange change, Application application, DateTimeOffset now)
    {
        if (!node.Properties.TryGetValue(property, out var state))
            return;

        var source = change.Source;
        var setterLeaves = state.HasValue && state.SetBy?.Source == source;
        var fallback = setterLeaves
            // The source decides a tie, not the order of the dictionary, which differs after a load.
            ? state.Contributions.Where(c => c.Key != source)
                .OrderByDescending(c => c.Value.Version).ThenByDescending(c => c.Value.At).ThenBy(c => c.Key, StringComparer.Ordinal)
                .FirstOrDefault()
            : default;
        var changesValue = setterLeaves && (fallback.Value is null || fallback.Value.Value != state.Value);

        if (change.BasedOn is { } basedOn && changesValue && state.LastChangedVersion > basedOn)
        {
            OpenConflict(ConflictKind.Value, node, change, application, now,
                @base: new ConflictSide { Source = source, Version = basedOn },
                current: SideOf(state),
                other: Other(change, null, now) with { Removed = true },
                property: property);
            return;
        }

        state.Contributions.Remove(source);
        if (!setterLeaves)
        {
            // The sender withdraws the value it was in conflict with.
            CloseOwn(node, property, change, application, now);
            return;
        }

        if (fallback.Value is null)
        {
            Bump(node, application, now);
            application.ValueChanges++;
            state.HasValue = false;
            state.Value = null;
            state.SetBy = null;
            state.LastChangedVersion = node.Version;
            Supersede(node, property, change, application, now);
        }
        else if (!changesValue)
        {
            state.SetBy = Setter(fallback.Key, fallback.Value.Actor, fallback.Value.At);
            graph.MarkVisible(node.Id);
        }
        else
        {
            Bump(node, application, now);
            application.ValueChanges++;
            state.Value = fallback.Value.Value;
            state.SetBy = Setter(fallback.Key, fallback.Value.Actor, now);
            state.LastChangedVersion = node.Version;
            Supersede(node, property, change, application, now);
        }
    }

    /// <summary>
    /// The setter of a value; the values a step sets share one, as the setters are immutable. Source and
    /// actor are pooled: a large batch sets hundreds of thousands of values.
    /// </summary>
    private ValueSetter Setter(string source, string? actor, DateTimeOffset at)
    {
        if (_setter is not { } last || !last.At.EqualsExact(at) || last.Source != source || last.Actor != actor)
            _setter = new ValueSetter(graph.Pool(source), actor is null ? null : graph.Pool(actor), at);
        return _setter;
    }

    /// <summary>Records the sender's value as its last delivery; the version is set once the step ends.</summary>
    private void Deliver(GraphNode node, PropertyState state, string? value, GraphChange change, Application application, DateTimeOffset now)
    {
        var source = graph.Pool(change.Source);
        state.Contributions[source] = new Contribution(value, node.Version, now, change.Actor is { } actor ? graph.Pool(actor) : null);
        application.Delivered.Add((node, state, source));
    }

    // ── conflicts ──────────────────────────────────────────────────────────────

    private void OpenConflict(
        string kind, GraphNode node, GraphChange change, Application application, DateTimeOffset now,
        ConflictSide? @base, ConflictSide current, ConflictSide other,
        string? property = null, RelationKey? relation = null)
    {
        var conflict = new Conflict
        {
            Id = graph.NextConflictId(),
            Kind = kind,
            // The sender's use case: conflicts are global, this says where the change came from.
            UseCase = change.UseCase,
            App = graph.Pool(change.Module),
            Node = node.Id,
            Property = property is null ? null : graph.Pool(property),
            Predicate = relation?.Predicate,
            Object = relation?.Object,
            Status = ConflictStatus.Open,
            Base = @base,
            Current = current,
            Other = other,
            CausedBy = change.BatchId ?? change.EventId,
            CreatedAt = now,
        };
        graph.PutConflict(conflict);
        application.Opened.Add(conflict.Id);
    }

    private static ConflictSide Other(GraphChange change, string? value, DateTimeOffset now) => new()
    {
        Value = value,
        Source = change.Source,
        Actor = change.Actor,
        BatchId = change.BatchId,
        EventId = change.EventId,
        At = now,
    };

    /// <summary>
    /// Closes the open value conflicts on a property whose value changed: resolved when the change
    /// comes from the conflict's own sender, superseded otherwise.
    /// </summary>
    private void Supersede(GraphNode node, string property, GraphChange change, Application application, DateTimeOffset now)
    {
        foreach (var conflict in OpenConflicts(node, c => c.Kind == ConflictKind.Value && c.Property == property))
            CloseBy(conflict, change, application, now);
    }

    /// <summary>Resolves the sender's own open value conflicts on a property: it agrees with the value in effect, or withdrew its own.</summary>
    private void CloseOwn(GraphNode node, string property, GraphChange change, Application application, DateTimeOffset now)
    {
        foreach (var conflict in OpenConflicts(node, c => c.Kind == ConflictKind.Value && c.Property == property && IsOwn(c, change)))
            Close(conflict, ConflictStatus.Resolved, change.Actor ?? change.Source, application, now);
    }

    /// <summary>An archive or a restore closes the open archive conflicts of the node.</summary>
    private void CloseArchiveConflicts(GraphNode node, GraphChange change, Application application, DateTimeOffset now)
    {
        foreach (var conflict in OpenConflicts(node, c => c.Kind == ConflictKind.Archive))
            CloseBy(conflict, change, application, now);
    }

    /// <summary>A relation appearing or disappearing closes its open relation conflicts.</summary>
    private void CloseRelationConflicts(RelationKey key, GraphChange change, Application application, DateTimeOffset now)
    {
        if (graph.Node(key.Subject) is not { } subject)
            return;
        foreach (var conflict in OpenConflicts(subject, c => IsRelationConflict(c, key)))
            CloseBy(conflict, change, application, now);
    }

    /// <summary>Resolves the sender's own open conflicts on a relation: it withdrew the assertion they stood on.</summary>
    private void CloseOwnRelationConflicts(RelationKey key, GraphChange change, Application application, DateTimeOffset now)
    {
        if (graph.Node(key.Subject) is not { } subject)
            return;
        foreach (var conflict in OpenConflicts(subject, c => IsRelationConflict(c, key) && IsOwn(c, change)))
            Close(conflict, ConflictStatus.Resolved, change.Actor ?? change.Source, application, now);
    }

    private static bool IsRelationConflict(Conflict conflict, RelationKey key) =>
        conflict.Kind == ConflictKind.Relation && conflict.Predicate == key.Predicate && conflict.Object == key.Object;

    private void CloseBy(Conflict conflict, GraphChange change, Application application, DateTimeOffset now)
    {
        if (conflict.Id != change.Resolves)
            Close(conflict, IsOwn(conflict, change) ? ConflictStatus.Resolved : ConflictStatus.Superseded, change.Actor ?? change.Source, application, now);
    }

    private List<Conflict> OpenConflicts(GraphNode node, Func<Conflict, bool> match) =>
        graph.HasConflicts(node.Id)
            ? graph.ConflictsOf(node.Id).Where(c => c.Status == ConflictStatus.Open && match(c)).ToList()
            : [];

    private static bool IsOwn(Conflict conflict, GraphChange change) =>
        conflict.Other.Source == change.Source && conflict.App == change.Module;

    private void Close(Conflict conflict, string status, string closedBy, Application application, DateTimeOffset now)
    {
        var value = conflict.Property is { } property
                    && graph.Node(conflict.Node)?.Properties.GetValueOrDefault(property) is { HasValue: true } state
            ? state.Value
            : null;
        graph.PutConflict(conflict with { Status = status, ClosedAt = now, ClosedBy = closedBy, ResolvedValue = value });
        application.Closed.Add(conflict.Id);
    }

    private static ConflictSide SideOf(PropertyState state) => new()
    {
        Value = state.Value,
        Removed = state.HasValue ? null : true,
        Source = state.SetBy?.Source,
        Actor = state.SetBy?.Actor,
        Version = state.LastChangedVersion,
        At = state.SetBy?.At,
    };

    /// <summary>+1 once per node and step; the node's published state changed.</summary>
    private void Bump(GraphNode node, Application application, DateTimeOffset now)
    {
        if (application.Bumped.Add(node.Id))
            node.Version++;
        node.UpdatedAt = now;
        graph.MarkVisible(node.Id);
    }

    // ── relations ──────────────────────────────────────────────────────────────

    /// <summary>
    /// The source asserts the relation; a relation no source asserted any more is back. On a relation
    /// removed by hand see <see cref="RemovedRelationAsserted"/>.
    /// </summary>
    private void RelationAsserted(GraphChange change, Application application, DateTimeOffset now)
    {
        var key = change.Relation!.Value;
        application.NodeId = key.Subject;
        var relation = graph.Relation(key);
        if (change.BasedOn is { } basedOn && relation is { Exists: false } && relation.Version > basedOn && graph.Node(key.Subject) is { } subject)
        {
            OpenRelationConflict(subject, relation, basedOn, "asserted", change, application, now);
            return;
        }
        if (relation is { Removed: { } removed })
        {
            RemovedRelationAsserted(relation, removed, change, application, now);
            return;
        }
        // A relation has nothing but its existence: with or without BasedOn the source asserts it, so a
        // snapshot batch of the source or the deletion of the use case withdraws it.
        if (relation is not null && relation.Sources.Contains(change.Source))
        {
            // Asserted again by the source through another use case: only where it came from changes.
            if (relation.Provenance.GetValueOrDefault(change.Source) != change.UseCase)
                graph.EditRelation(key, now).Provenance[graph.Pool(change.Source)] = change.UseCase;
            return;
        }

        relation = graph.EditRelation(key, now);
        var appeared = !relation.Exists;
        relation.Sources.Add(graph.Pool(change.Source));
        relation.Provenance[graph.Pool(change.Source)] = change.UseCase;
        relation.UpdatedAt = now;
        graph.MarkVisible(key);
        if (appeared)
        {
            relation.Version = BumpSubject(key.Subject, application, now) ?? relation.Version;
            CloseRelationConflicts(key, change, application, now);
        }
    }

    /// <summary>
    /// A source asserts a relation removed by hand: the assertion is recorded, as an archived node keeps
    /// its sources. <c>Status: Active</c> brings it back, but only from its remover (or a conflict
    /// decision in the router UI). It stays removed and a conflict opens (one per relation and sender) when
    /// anyone else sends <c>Status: Active</c>, or a source asserts it that did not before.
    /// </summary>
    private void RemovedRelationAsserted(GraphRelation relation, RelationRemoval removed, GraphChange change, Application application, DateTimeOffset now)
    {
        var key = relation.Key;
        var source = change.Source;
        var asserted = relation.Sources.Contains(source);
        if (!asserted || relation.Provenance.GetValueOrDefault(source) != change.UseCase)
        {
            relation = graph.EditRelation(key, now);
            relation.Sources.Add(graph.Pool(source));
            relation.Provenance[graph.Pool(source)] = change.UseCase;
        }

        var restores = change.Status == NodeStatus.Active;
        if (restores && (removed.By == source || change.Resolves is not null))
        {
            relation = graph.EditRelation(key, now);
            relation.Removed = null;
            relation.UpdatedAt = now;
            graph.MarkVisible(key);
            relation.Version = BumpSubject(key.Subject, application, now) ?? relation.Version;
            CloseRelationConflicts(key, change, application, now);
        }
        else if ((restores || (!asserted && removed.By != source)) && graph.Node(key.Subject) is { } subject
                 && OpenConflicts(subject, c => IsRelationConflict(c, key) && IsOwn(c, change)).Count == 0)
        {
            OpenRelationConflict(subject, relation, change.BasedOn, "asserted", change, application, now);
        }
    }

    /// <summary>
    /// <c>Status: Archived</c>: removes the relation by hand, for everyone, even while sources still assert
    /// it; the sender does not assert it. With <c>BasedOn</c>, a relation that appeared after it stays, as
    /// a conflict. A relation that does not exist is nothing to do.
    /// </summary>
    private void RelationRemoved(GraphChange change, Application application, DateTimeOffset now)
    {
        var key = change.Relation!.Value;
        application.NodeId = key.Subject;
        if (graph.Relation(key) is not { Exists: true } relation)
            return;
        if (change.BasedOn is { } basedOn && relation.Version > basedOn && graph.Node(key.Subject) is { } subject)
        {
            OpenRelationConflict(subject, relation, basedOn, "removed", change, application, now);
            return;
        }

        relation = graph.EditRelation(key, now);
        relation.Removed = new RelationRemoval(graph.Pool(change.Source), now);
        relation.UpdatedAt = now;
        graph.MarkVisible(key);
        relation.Version = BumpSubject(key.Subject, application, now) ?? relation.Version;
        CloseRelationConflicts(key, change, application, now);
    }

    /// <summary>
    /// The source withdraws its own assertion; once no source asserts the relation, it is gone. On a
    /// relation removed by hand nothing visible changes, and the source's own conflict about it is resolved.
    /// </summary>
    private void RelationWithdrawn(GraphChange change, RelationKey key, Application application, DateTimeOffset now)
    {
        application.NodeId ??= key.Subject;
        var relation = graph.Relation(key);
        if (relation is null || !relation.Sources.Contains(change.Source))
            return;
        if (relation.Exists && change.BasedOn is { } basedOn && relation.Version > basedOn && graph.Node(key.Subject) is { } subject)
        {
            OpenRelationConflict(subject, relation, basedOn, "withdrawn", change, application, now);
            return;
        }

        relation = graph.EditRelation(key, now);
        var existed = relation.Exists;
        relation.Sources.Remove(change.Source);
        relation.Provenance.Remove(change.Source);
        relation.UpdatedAt = now;
        if (!existed)
        {
            CloseOwnRelationConflicts(key, change, application, now);
            return;
        }
        graph.MarkVisible(key);
        if (!relation.Exists)
        {
            relation.Version = BumpSubject(key.Subject, application, now) ?? relation.Version;
            CloseRelationConflicts(key, change, application, now);
        }
    }

    /// <summary>
    /// The relation is not as the writer wants it (<paramref name="wanted"/>: <c>asserted</c>,
    /// <c>withdrawn</c> or <c>removed</c>); it stays as it is.
    /// </summary>
    private void OpenRelationConflict(
        GraphNode subject, GraphRelation relation, long? basedOn, string wanted, GraphChange change, Application application, DateTimeOffset now) =>
        OpenConflict(ConflictKind.Relation, subject, change, application, now,
            @base: basedOn is { } version ? new ConflictSide { Source = change.Source, Version = version } : null,
            current: new ConflictSide
            {
                Value = relation.Removed is not null ? "removed" : relation.Exists ? "asserted" : "withdrawn",
                Source = relation.Removed?.By ?? relation.Sources.Order(StringComparer.Ordinal).FirstOrDefault(),
                Version = relation.Version,
                At = relation.Removed?.At ?? relation.UpdatedAt,
            },
            other: Other(change, wanted, now),
            relation: relation.Key);

    /// <summary>A relation appearing or disappearing changes its subject; returns the subject's new version.</summary>
    private long? BumpSubject(string subject, Application application, DateTimeOffset now)
    {
        if (graph.Node(subject) is null)
            return null;
        var node = graph.EditNode(subject);
        Bump(node, application, now);
        return node.Version;
    }
}

/// <summary>The validation of a unit: what it found wrong, and the nodes it upserts.</summary>
/// <param name="useCase">The use case of the batch; every change must be of it. Null for a single change.</param>
/// <param name="source">The effective source of the batch; every change must be of it. Null for a single change.</param>
/// <param name="snapshot">A snapshot batch: no change may carry <c>BasedOn</c> or <c>Status</c>.</param>
public sealed class Validation(Guid? useCase, string? source = null, bool snapshot = false)
{
    public Guid? UseCase { get; } = useCase;
    public string? Source { get; } = source;
    public bool Snapshot { get; } = snapshot;

    /// <summary>The checks for the changes of <paramref name="unit"/>.</summary>
    public static Validation For(UnitInfo unit) =>
        unit.IsBatch ? new Validation(unit.UseCase, unit.Source, unit.IsSnapshot) : new Validation(null);

    /// <summary>The classification of each node the unit creates.</summary>
    public Dictionary<string, string> Created { get; } = new(StringComparer.Ordinal);
    public List<string> Reasons { get; } = [];

    /// <summary>
    /// Per object not known yet, the relations to it the unit asserted, with the subject's classification:
    /// checked against the ontologies once the unit creates the object.
    /// </summary>
    private readonly Dictionary<string, List<HeldRelation>> _held = new(StringComparer.Ordinal);

    /// <summary>Holds a relation whose object is not known yet.</summary>
    /// <param name="subject">The classification of the subject.</param>
    /// <param name="module">The module whose inbox the relation came from.</param>
    public void Hold(RelationKey key, string subject, string module)
    {
        if (!_held.TryGetValue(key.Object, out var relations))
            _held[key.Object] = relations = [];
        relations.Add(new HeldRelation(key, subject, module));
    }

    /// <summary>The relations held for an object, now forgotten; null without any.</summary>
    public List<HeldRelation>? TakeHeld(string @object) => _held.Remove(@object, out var relations) ? relations : null;

    /// <summary>Forgets a held relation the unit withdrew again.</summary>
    public void Release(RelationKey key)
    {
        if (_held.TryGetValue(key.Object, out var relations))
            relations.RemoveAll(r => r.Key == key);
    }

    /// <summary>All violations, of which the first <see cref="ChangeEngine.MaxReasons"/> are kept.</summary>
    public long Violations { get; private set; }

    public bool Failed => Violations > 0;

    /// <summary>The positions of the projections the rules were first read at for the unit; null without.</summary>
    public RulesVersion? Rules { get; private set; }

    /// <summary>The rules were read at another position since: the unit was checked against two states of them.</summary>
    public bool RulesMoved { get; private set; }

    public void Fail(string reason)
    {
        Violations++;
        if (Reasons.Count < ChangeEngine.MaxReasons)
            Reasons.Add(reason);
    }

    /// <summary>Notes the positions the rules were just read at.</summary>
    public void ReadRules(RulesVersion? version)
    {
        if (version is null)
            return;
        Rules ??= version;
        if (version != Rules)
            RulesMoved = true;
    }
}

/// <summary>A relation of a unit held until the unit creates its object (<see cref="Validation.Hold"/>).</summary>
/// <param name="Subject">The classification of the subject.</param>
/// <param name="Module">The module whose inbox the relation came from.</param>
public sealed record HeldRelation(RelationKey Key, string Subject, string Module);

/// <summary>A unit being applied.</summary>
public sealed class Application(UnitInfo unit)
{
    public UnitInfo Unit { get; } = unit;

    /// <summary>The time of every step; null takes the clock per step.</summary>
    public DateTimeOffset? At { get; init; }

    public List<string> Violations { get; } = [];

    /// <summary>The open conflicts the unit created.</summary>
    public List<string> Opened { get; } = [];

    /// <summary>The open conflicts the unit closed.</summary>
    public HashSet<string> Closed { get; } = new(StringComparer.Ordinal);

    public long Events { get; set; }

    /// <summary>The node of the last change; a single change echoes its state.</summary>
    public string? NodeId { get; set; }

    /// <summary>How many values in effect the unit changed so far.</summary>
    internal long ValueChanges { get; set; }

    /// <summary>The nodes the source asserted and did not withdraw again.</summary>
    internal HashSet<string> Upserted { get; } = new(StringComparer.Ordinal);

    /// <summary>The relations the source asserted and did not withdraw again.</summary>
    internal HashSet<RelationKey> Asserted { get; } = [];

    internal HashSet<string> Bumped { get; } = new(StringComparer.Ordinal);
    internal List<(GraphNode Node, PropertyState Property, string Source)> Delivered { get; } = [];

    /// <summary>The nodes the unit deleted, with their classification: who gets their tombstones.</summary>
    internal List<(string Id, string Classification)> DeletedNodes { get; } = [];

    /// <summary>The relations the unit deleted while they existed, with the classifications of their ends.</summary>
    internal List<(RelationKey Key, string? Subject, string? Object)> DeletedRelations { get; } = [];
}
