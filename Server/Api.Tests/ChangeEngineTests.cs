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
using Gaeco.EventRouter.Api.Routing;
using Gaeco.Graph.Contracts;

namespace Gaeco.EventRouter.Api.Tests;

using static Gaeco.EventRouter.Api.Tests.TestGraph;

/// <summary>
/// The router's rules on the graph in memory: batches as a whole, snapshot and change batches, the
/// three rules for every writer (a change states only what changes, a delete withdraws, a status
/// archives or restores), existence and archive, the merge of concurrent changes and the open
/// conflicts it leaves. The projections are replaced by fixed rules.
/// </summary>
public sealed class ChangeEngineTests
{
    private readonly GraphStore _graph = new();
    private readonly FixedRules _rules = new();
    private readonly ChangeEngine _engine;

    public ChangeEngineTests() => _engine = new ChangeEngine(_graph, _rules, TimeProvider.System);

    private UnitResult Single(InboxEvent body, string source = Excel, long? basedOn = null, string? actor = null, Guid? useCase = null) =>
        Process(Change(body, source, basedOn, actor: actor, useCase: useCase));

    private UnitResult Process(GraphChange change) =>
        _engine.Process(new UnitInfo(change.Module, null, change.EventId, change.Source, change.UseCase, change.Actor), [change]);

    /// <summary>A snapshot batch: the source's complete state in the use case.</summary>
    private UnitResult Batch(string source, params InboxEvent[] bodies) => Batch(BatchMode.Snapshot, source, bodies);

    /// <summary>A change batch: changes only, as single changes would make them.</summary>
    private UnitResult Changes(string source, params InboxEvent[] bodies) => Batch(BatchMode.Changes, source, bodies);

    private UnitResult Batch(string mode, string source, params InboxEvent[] bodies)
    {
        var batchId = "batch-" + Guid.NewGuid().ToString("N")[..8];
        var changes = bodies.Select(b => Change(b, source, batchId: batchId)).ToList();
        return _engine.Process(new UnitInfo(ModuleOf(source), batchId, null, source, UseCase, Mode: mode), changes);
    }

    private GraphNode Node(string id) => _graph.Node(id)!;

    private string? Value(string id, string property) =>
        Node(id).Properties.TryGetValue(property, out var state) && state.HasValue ? state.Value : null;

    private static List<OutgoingMessage> Of(UnitResult result, string eventType) =>
        result.Messages.Where(m => m.EventType == eventType).ToList();

    private static NodeState StateOf(UnitResult result) =>
        GraphJson.Deserialize<NodeState>(Assert.Single(Of(result, GraphEventTypes.NodeUpserted)).Value!)!;

    private Conflict OnlyConflict() => Assert.Single(_graph.Conflicts);

    private List<Conflict> Open() => _graph.Conflicts.Where(c => c.Status == ConflictStatus.Open).ToList();

    // ── batches and single changes ─────────────────────────────────────────────

    [Fact]
    public void ABatch_IsAppliedAsAWhole_AndPublishesNodesThenRelationsThenBatchApplied()
    {
        var result = Batch(Excel,
            Upsert("b1", values: Values((Name, "RIVERSIDE"), (Hoehe, "12"))),
            Relation("b1", "s1"),
            Upsert("s1", Storey));

        Assert.Equal(DecisionOutcome.Accepted, result.Outcome);
        Assert.Equal(BatchStatus.Applied, result.BatchStatus);
        Assert.Equal((2, 1, 0), (result.Nodes, result.Relations, result.Conflicts));
        Assert.Equal(
            [GraphEventTypes.NodeUpserted, GraphEventTypes.NodeUpserted, GraphEventTypes.RelationUpserted, GraphEventTypes.BatchApplied],
            result.Messages.Select(m => m.EventType));
        Assert.All(result.Messages, m => Assert.Equal(GraphTopics.Current(UseCase), m.Topic));

        var relation = GraphJson.Deserialize<RelationState>(result.Messages[2].Value!)!;
        Assert.Equal(GraphKeys.Relation("b1", HasStorey, "s1"), result.Messages[2].Key);
        Assert.Equal(("b1", HasStorey, "s1", result.Unit.BatchId), (relation.Subject, relation.Predicate, relation.Object, relation.CausedBy));

        var applied = GraphJson.Deserialize<BatchApplied>(result.Messages[3].Value!)!;
        Assert.Equal(GraphKeys.Batch(result.Unit.BatchId!), result.Messages[3].Key);
        Assert.Equal((result.Unit.BatchId, ExcelModule, Excel, 2, 1, 0), (applied.BatchId, applied.App, applied.Source, applied.Nodes, applied.Relations, applied.Conflicts));

        // Created at 1, the relation appearing changed the subject once more.
        Assert.Equal(2, Node("b1").Version);
        Assert.Equal(1, Node("s1").Version);
        Assert.Equal("RIVERSIDE", Value("b1", Name));
        Assert.Equal(1, Node("b1").Properties[Name].Contributions[Excel].Version);
    }

    [Fact]
    public void ABatch_WithAnyViolation_IsRejectedAsAWhole_AndChangesNothing()
    {
        Single(Upsert("b0"));

        var result = Batch(Excel,
            Upsert("b1", values: Values((Name, "ok"))),
            Upsert("b0", values: Values((Name, "changed"))),
            Upsert("b2", values: Values(("Farbe", "rot"))),
            Upsert("x1", Secret),
            Upsert("b0", Storey));

        Assert.Equal(DecisionOutcome.Rejected, result.Outcome);
        Assert.Equal(BatchStatus.Rejected, result.BatchStatus);
        Assert.Equal(3, result.Reasons.Count);
        Assert.Contains(result.Reasons, r => r.Contains("Farbe"));
        Assert.Contains(result.Reasons, r => r.Contains("may not write"));
        Assert.Contains(result.Reasons, r => r.Contains("reclassified"));
        Assert.Empty(result.Messages);
        Assert.Null(_graph.Node("b1"));
        Assert.Null(Value("b0", Name));
        Assert.Equal(1, Node("b0").Version);
    }

    [Fact]
    public void ARejectedBatch_KeepsAtMostFiftyReasons()
    {
        var result = Batch(Excel, Enumerable.Range(0, 80).Select(i => (InboxEvent)Upsert($"x{i}", Secret)).ToArray());

        Assert.Equal(ChangeEngine.MaxReasons, result.Reasons.Count);
        Assert.Equal(0, _graph.NodeCount);
    }

    [Fact]
    public void ABatch_OfAnotherUseCase_OrSource_IsRejected()
    {
        Single(Upsert("b1"));
        var changes = new[]
        {
            Change(Upsert("b2"), Excel, batchId: "batch-1"),
            Change(Upsert("b3"), Excel, batchId: "batch-1", useCase: OtherUseCase),
            Change(Upsert("b4"), ExcelB, batchId: "batch-1"),
        };
        var result = _engine.Process(new UnitInfo(ExcelModule, "batch-1", null, Excel, UseCase, Mode: BatchMode.Snapshot), changes);
        Assert.Equal(DecisionOutcome.Rejected, result.Outcome);
        Assert.Contains(result.Reasons, r => r.Contains("the batch belongs to " + UseCase));
        Assert.Contains(result.Reasons, r => r.Contains("the batch belongs to " + Excel));
    }

    [Fact]
    public void ASingleChange_IsABatchOfOne_AndEchoesItsNodeWhenItChangesNothing()
    {
        var result = Single(Upsert("b1", values: Values((Name, "RIVERSIDE"))));

        Assert.Equal(DecisionOutcome.Accepted, result.Outcome);
        Assert.Empty(Of(result, GraphEventTypes.BatchApplied));
        Assert.Equal(result.Unit.EventId, StateOf(result).CausedBy);

        var again = Single(Upsert("b1", values: Values((Name, "RIVERSIDE"))));
        Assert.Equal(DecisionOutcome.Ignored, again.Outcome);
        var echo = StateOf(again);
        Assert.Equal((again.Unit.EventId, 1L), (echo.CausedBy, echo.Version));
    }

    [Fact]
    public void ARejectedSingleChange_EchoesItsNode_IfTheNodeExists()
    {
        Single(Upsert("b1"));

        var rejected = Single(Upsert("b1", values: Values(("Farbe", "rot"))));
        Assert.Equal(DecisionOutcome.Rejected, rejected.Outcome);
        Assert.Equal(rejected.Unit.EventId, StateOf(rejected).CausedBy);

        Assert.Empty(Single(Upsert("x1", Secret)).Messages);
    }

    [Fact]
    public void EverySingleRelationChange_WritesItsSubjectsState()
    {
        Single(Upsert("b1"));
        Single(Upsert("s1", Storey));
        Single(Relation("b1", "s1"));

        // Another source asserts it too: the relation state changes, the subject does not.
        var asserted = Single(Relation("b1", "s1"), ExcelB);
        Assert.Equal(asserted.Unit.EventId, StateOf(asserted).CausedBy);

        var removed = Single(Unrelation("b1", "s1"), ExcelB);
        Assert.Equal(removed.Unit.EventId, StateOf(removed).CausedBy);

        var ignored = Single(Unrelation("b1", "s1"), ExcelB);
        Assert.Equal(DecisionOutcome.Ignored, ignored.Outcome);
        Assert.Equal(ignored.Unit.EventId, StateOf(ignored).CausedBy);

        var foreign = Single(Relation("b1", "s1"), useCase: OtherUseCase);
        Assert.Equal(DecisionOutcome.Rejected, foreign.Outcome);
        Assert.Empty(foreign.Messages);
    }

    [Fact]
    public void TheVersion_GrowsOncePerEventThatChangesSomething()
    {
        Single(Upsert("b1"));
        Single(Upsert("b1", values: Values((Name, "a"), (Hoehe, "1"), (Baujahr, "1999"))));
        Assert.Equal(2, Node("b1").Version);
        Assert.Equal(2, Node("b1").Properties[Hoehe].LastChangedVersion);
        Assert.Equal(2, Node("b1").Properties[Hoehe].Contributions[Excel].Version);

        Single(Upsert("b1", values: Values((Name, "a"), (Hoehe, "1"), (Baujahr, "1999"))));
        Assert.Equal(2, Node("b1").Version);
    }

    // ── effective sources ──────────────────────────────────────────────────────

    [Fact]
    public void TheEffectiveSource_IsTheModule_OrTheModuleAndItsSubSource()
    {
        Assert.Equal("app-excelimport/5d1c9a2e", Change(Upsert("b1"), Excel).Source);
        Assert.Equal("core-instance", Change(Upsert("b1"), Instance).Source);

        Single(Upsert("b1", values: Values((Name, "A"))));
        Assert.Equal([Excel], Node("b1").Existence.Keys);
        Assert.Equal(Excel, Node("b1").Properties[Name].SetBy!.Source);
        Assert.Equal(UseCase, Node("b1").Provenance[Excel]);
    }

    [Fact]
    public void AModule_CannotWithdrawAnotherModulesSource()
    {
        Batch(Excel, Upsert("b1", values: Values((Name, "A"))), Upsert("s1", Storey), Relation("b1", "s1"));

        // The instance module names the Excel source as its sub-source: that is instance/excelimport/5d1c9a2e.
        var foreign = "core-instance/" + Excel;
        Single(Delete("b1"), foreign);
        Single(Unrelation("b1", "s1"), foreign);
        var empty = Batch(foreign);

        Assert.Equal(DecisionOutcome.Ignored, empty.Outcome);
        Assert.Equal((NodeStatus.Active, "A"), (Node("b1").Status, Value("b1", Name)));
        Assert.Equal([Excel], Node("b1").Existence.Keys);
        Assert.True(_graph.Relation(new RelationKey("b1", HasStorey, "s1"))!.Exists);
        Assert.Equal(NodeStatus.Active, Node("s1").Status);
    }

    // ── snapshot and change batches ────────────────────────────────────────────

    [Fact]
    public void ASnapshotBatch_ReplacesEverythingItsSourceDeliveredBefore()
    {
        Batch(Excel,
            Upsert("b1", values: Values((Name, "RIVERSIDE"), (Hoehe, "12"))),
            Upsert("s1", Storey, Values((Name, "EG"))),
            Upsert("s2", Storey),
            Relation("b1", "s1"),
            Relation("b1", "s2"));
        Single(Upsert("b1", values: Values((Baujahr, "1999"))), Instance, basedOn: 3);
        Single(Upsert("b9"), ExcelB);

        var result = Batch(Excel,
            Upsert("b1", values: Values((Name, "RIVERSIDE"))),
            Upsert("s2", Storey),
            Relation("b1", "s2"));

        Assert.Equal(DecisionOutcome.Accepted, result.Outcome);
        Assert.Equal(NodeStatus.Active, Node("b1").Status);
        Assert.Equal(("RIVERSIDE", null, "1999"), (Value("b1", Name), Value("b1", Hoehe), Value("b1", Baujahr)));
        // No other source knows s1: it is deleted, with its relation.
        Assert.Null(_graph.Node("s1"));
        Assert.Equal(NodeStatus.Active, Node("s2").Status);
        Assert.Equal(NodeStatus.Active, Node("b9").Status);
        Assert.Null(_graph.Relation(new RelationKey("b1", HasStorey, "s1")));
        Assert.True(_graph.Relation(new RelationKey("b1", HasStorey, "s2"))!.Exists);
        Assert.Null(Assert.Single(Of(result, GraphEventTypes.RelationDeleted)).Value);
        Assert.Equal(
            [GraphEventTypes.RelationDeleted, GraphEventTypes.NodeDeleted, GraphEventTypes.NodeUpserted, GraphEventTypes.BatchApplied],
            result.Messages.Select(m => m.EventType));
    }

    [Fact]
    public void AnEmptySnapshotBatch_RemovesTheSource_AnEmptyChangeBatchDoesNothing()
    {
        Batch(Excel, Upsert("b1", values: Values((Name, "A"))), Upsert("s1", Storey), Relation("b1", "s1"));
        Single(Upsert("b1"), ExcelB);

        var changes = Changes(Excel);
        Assert.Equal(DecisionOutcome.Ignored, changes.Outcome);
        Assert.Equal(GraphEventTypes.BatchApplied, Assert.Single(changes.Messages).EventType);
        Assert.Equal(("A", NodeStatus.Active), (Value("b1", Name), Node("s1").Status));

        var snapshot = Batch(Excel);
        Assert.Equal(DecisionOutcome.Accepted, snapshot.Outcome);
        Assert.Equal(NodeStatus.Active, Node("b1").Status);
        Assert.Null(Value("b1", Name));
        Assert.Null(_graph.Node("s1"));
        Assert.Null(_graph.Relation(new RelationKey("b1", HasStorey, "s1")));
    }

    [Fact]
    public void ARelationAssertedWithBasedOn_IsWithdrawnByASnapshotBatchOfItsSource()
    {
        Batch(Excel, Upsert("b1"), Upsert("s1", Storey));
        Changes(Excel, Relation("b1", "s1") with { BasedOn = 1 });
        var key = new RelationKey("b1", HasStorey, "s1");
        Assert.Equal(UseCase, _graph.Relation(key)!.Provenance[Excel]);

        Batch(Excel, Upsert("b1"), Upsert("s1", Storey));

        Assert.False(_graph.Relation(key)!.Exists);
    }

    [Fact]
    public void AChangeBatch_SetsOnlyWhatItLists_AndWithdrawsNothing()
    {
        Batch(Excel, Upsert("b1", values: Values((Name, "A"), (Hoehe, "12"))), Upsert("b2"), Upsert("s1", Storey), Relation("b1", "s1"));

        var result = Changes(Excel, Upsert("b1", values: Values((Hoehe, "13"))), Upsert("b3"));

        Assert.Equal(DecisionOutcome.Accepted, result.Outcome);
        Assert.Equal(("A", "13"), (Value("b1", Name), Value("b1", Hoehe)));
        Assert.Equal(NodeStatus.Active, Node("b2").Status);
        Assert.Equal(NodeStatus.Active, Node("b3").Status);
        Assert.True(_graph.Relation(new RelationKey("b1", HasStorey, "s1"))!.Exists);
        var applied = GraphJson.Deserialize<BatchApplied>(Assert.Single(Of(result, GraphEventTypes.BatchApplied)).Value!)!;
        Assert.Equal((2, 0), (applied.Nodes, applied.Relations));
    }

    [Fact]
    public void ASnapshotBatch_WithBasedOnOrStatus_IsRejected_AChangeBatchTakesThem()
    {
        Single(Upsert("b1"), Instance);
        Single(Upsert("b2"), Instance);
        Single(Upsert("b3"), Instance);

        var snapshot = Batch(Instance,
            Upsert("b1", values: Values((Name, "A"))) with { BasedOn = 1 },
            Upsert("b2", status: NodeStatus.Archived));
        Assert.Equal(DecisionOutcome.Rejected, snapshot.Outcome);
        Assert.Contains(snapshot.Reasons, r => r.Contains("snapshot batch carries no BasedOn"));
        Assert.Contains(snapshot.Reasons, r => r.Contains("snapshot batch carries no Status"));
        Assert.Null(Value("b1", Name));

        var changes = Changes(Instance,
            Upsert("b1", values: Values((Name, "A"))) with { BasedOn = 1 },
            Upsert("b2", status: NodeStatus.Archived) with { BasedOn = 1 });
        Assert.Equal(DecisionOutcome.Accepted, changes.Outcome);
        Assert.Equal("A", Value("b1", Name));
        Assert.Equal((Instance, ArchiveCause.Manual), (Node("b2").Archived!.By, Node("b2").Archived!.Cause));
        Assert.Equal(NodeStatus.Active, Node("b3").Status);
    }

    [Fact]
    public void AChangeBatch_IsAllOrNothing_ButAConflictDoesNotRejectIt()
    {
        Single(Upsert("b1", values: Values((Name, "A"), (Hoehe, "12"))));
        Single(Upsert("b1", values: Values((Hoehe, "14"))));

        var broken = Changes(Instance,
            Upsert("b1", values: Values((Name, "B"))) with { BasedOn = 2 },
            Upsert("b2", values: Values(("Farbe", "rot"))));
        Assert.Equal(DecisionOutcome.Rejected, broken.Outcome);
        Assert.Equal(("A", 2L), (Value("b1", Name), Node("b1").Version));
        Assert.Null(_graph.Node("b2"));

        var stale = Changes(Instance,
            Upsert("b1", values: Values((Name, "B"), (Hoehe, "15"))) with { BasedOn = 1 },
            Upsert("b2"));
        Assert.Equal(DecisionOutcome.Conflict, stale.Outcome);
        Assert.Equal(BatchStatus.Applied, stale.BatchStatus);
        Assert.Equal(("B", "14"), (Value("b1", Name), Value("b1", Hoehe)));
        Assert.Equal(NodeStatus.Active, Node("b2").Status);
        Assert.Equal(Hoehe, OnlyConflict().Property);
    }

    // ── rule 1: a single upsert is partial ─────────────────────────────────────

    [Fact]
    public void ASingleUpsert_SetsOnlyTheListedValues_AndStillAssertsTheNode()
    {
        Single(Upsert("b1", values: Values((Name, "A"), (Hoehe, "12"))));
        Single(Upsert("b1", values: Values((Baujahr, "1999"))), ExcelB);

        var result = Single(Upsert("b1", values: Values((Name, "B"))));

        Assert.Equal(("B", "12", "1999"), (Value("b1", Name), Value("b1", Hoehe), Value("b1", Baujahr)));
        Assert.Equal(("B", "12"), (StateOf(result).Values[Name], StateOf(result).Values[Hoehe]));
        Assert.Equal(3, Node("b1").Version);
        Assert.Equal([Excel, ExcelB], Node("b1").Existence.Keys.Order(StringComparer.Ordinal));

        // It creates a node that is missing.
        Single(Upsert("b2", values: Values((Name, "neu"))), Instance);
        Assert.Equal([Instance], Node("b2").Existence.Keys);
        Assert.Equal("neu", Value("b2", Name));
    }

    [Fact]
    public void ASingleSourceUpsert_LeavesTheSourcesOtherNodesAlone()
    {
        Batch(Excel, Upsert("b1", values: Values((Name, "A"))), Upsert("b2", values: Values((Name, "B"))));

        Single(Upsert("b1", values: Values((Name, "A2"))));

        Assert.Equal(("A2", "B"), (Value("b1", Name), Value("b2", Name)));
        Assert.Equal(NodeStatus.Active, Node("b2").Status);
    }

    [Fact]
    public void AnUpsertWithBasedOn_ChangesAnExistingNode_WithoutAssertingIt()
    {
        Single(Upsert("b1"));
        Single(Upsert("b1", values: Values((Hoehe, "14"))), Instance, basedOn: 1);
        Assert.Equal([Excel], Node("b1").Existence.Keys);

        // The only source withdraws the node: nobody knows it, it is deleted with the other value.
        Single(Delete("b1"));
        Assert.Null(_graph.Node("b1"));

        var unknown = Single(Upsert("new"), Instance, basedOn: 1);
        Assert.Equal(DecisionOutcome.Rejected, unknown.Outcome);
        Assert.Contains("sent without BasedOn", Assert.Single(unknown.Reasons));
    }

    // ── rule 2: a delete always withdraws ──────────────────────────────────────

    [Fact]
    public void ANodeDeletedByItsLastSource_IsDeletedForGood_AndALaterDeliveryCreatesItAnewAtVersionOne()
    {
        Single(Upsert("b1", values: Values((Name, "RIVERSIDE"))));
        Single(Upsert("b1", values: Values((Hoehe, "12"))));
        var deleted = Single(Delete("b1"));

        Assert.Null(_graph.Node("b1"));
        var tombstone = Assert.Single(deleted.Messages);
        Assert.Equal((GraphEventTypes.NodeDeleted, GraphKeys.Node("b1"), (string?)null), (tombstone.EventType, tombstone.Key, tombstone.Value));

        var again = Single(Upsert("b1", Storey), ExcelB);
        Assert.Equal(DecisionOutcome.Accepted, again.Outcome);
        Assert.Equal((Storey, 1L, NodeStatus.Active), (Node("b1").Classification, Node("b1").Version, Node("b1").Status));
        Assert.Equal([ExcelB], Node("b1").Existence.Keys);
        Assert.Null(Value("b1", Name));
        Assert.Null(StateOf(again).Archived);

        // Deleted and created again in one unit: the tombstone goes ahead of the new state.
        var unit = Changes(ExcelB, Delete("b1"), Upsert("b1", Storey));
        Assert.Equal(
            [GraphEventTypes.NodeDeleted, GraphEventTypes.NodeUpserted, GraphEventTypes.BatchApplied],
            unit.Messages.Select(m => m.EventType));
        Assert.Equal((1L, 1), (Node("b1").Version, unit.Nodes));
    }

    [Fact]
    public void ANodeDeletedByOneOfTwoSources_StaysActive_AndLosesThatSourcesValues()
    {
        Single(Upsert("b1", values: Values((Name, "A"))));
        Single(Upsert("b1", values: Values((Hoehe, "14"))), ExcelB);

        var deleted = Single(Delete("b1"), ExcelB);
        Assert.Empty(Of(deleted, GraphEventTypes.NodeDeleted));
        Assert.Equal(NodeStatus.Active, Node("b1").Status);
        Assert.Equal([Excel], Node("b1").Existence.Keys);
        Assert.Equal(("A", null), (Value("b1", Name), Value("b1", Hoehe)));
    }

    [Fact]
    public void ADeleteWithBasedOn_StillWithdraws_AndTheValueOfAnotherSourceTakesEffect()
    {
        Single(Upsert("b1", values: Values((Hoehe, "12"))));
        Single(Upsert("b1", values: Values((Hoehe, "14"))), Instance, basedOn: 1);

        var result = Single(Delete("b1"), Instance, basedOn: 2);

        Assert.Equal(DecisionOutcome.Accepted, result.Outcome);
        Assert.Equal(NodeStatus.Active, Node("b1").Status);
        Assert.Null(Node("b1").Archived);
        Assert.Equal(("12", Excel, 3L), (Value("b1", Hoehe), Node("b1").Properties[Hoehe].SetBy!.Source, Node("b1").Properties[Hoehe].LastChangedVersion));
        Assert.Equal(Excel, StateOf(result).Sources[Hoehe]);
        Assert.False(Node("b1").Properties[Hoehe].Contributions.ContainsKey(Instance));

        // A snapshot without the property withdraws the last value.
        Batch(Excel, Upsert("b1"));
        Assert.False(Node("b1").Properties[Hoehe].HasValue);
        Assert.Empty(Node("b1").Properties[Hoehe].Contributions);
    }

    [Fact]
    public void AStaleDelete_KeepsAValueChangedSince_AsAConflictMarkedRemoved()
    {
        Single(Upsert("b1", values: Values((Hoehe, "12"))));
        Single(Upsert("b1", values: Values((Hoehe, "14"))), Instance, basedOn: 1);

        // The writer's own value is newer than the version it withdraws it on.
        Single(Delete("b1"), Instance, basedOn: 1);
        Assert.Equal("14", Value("b1", Hoehe));
        Assert.Equal((true, (string?)null, ConflictKind.Value), (OnlyConflict().Other.Removed, OnlyConflict().Other.Value, OnlyConflict().Kind));
    }

    [Fact]
    public void ADeleteOfAnUnknownNode_IsANoOp_WithBasedOnRejected()
    {
        var withdrawn = Single(Delete("nope"));
        Assert.Equal(DecisionOutcome.Ignored, withdrawn.Outcome);
        Assert.Empty(withdrawn.Messages);

        var based = Single(Delete("nope"), Instance, basedOn: 1);
        Assert.Equal(DecisionOutcome.Rejected, based.Outcome);
        Assert.Contains("does not exist", Assert.Single(based.Reasons));
    }

    [Fact]
    public void Withdrawing_NeedsNoRight()
    {
        Batch(Excel, Upsert("b1", values: Values((Name, "A"))), Upsert("s1", Storey), Relation("b1", "s1"));
        _rules.Rights[(UseCase, Building)] = ([Name, Hoehe, Baujahr], []);
        _rules.Rights[(UseCase, Storey)] = ([Name], []);

        Assert.Equal(DecisionOutcome.Rejected, Single(Upsert("b1", values: Values((Name, "B")))).Outcome);
        Assert.Equal(DecisionOutcome.Accepted, Single(Unrelation("b1", "s1")).Outcome);
        Assert.Equal(DecisionOutcome.Accepted, Single(Delete("b1")).Outcome);
        Assert.Null(_graph.Node("b1"));
    }

    // ── rule 3: Status archives and restores ───────────────────────────────────

    [Fact]
    public void StatusArchived_ArchivesByHand_ForEveryone_WhileSourcesStillKnowTheNode()
    {
        Single(Upsert("b1", values: Values((Name, "A"))));

        var result = Single(Upsert("b1", status: NodeStatus.Archived), Instance, basedOn: 1, actor: "sub-bob");

        Assert.Equal(DecisionOutcome.Accepted, result.Outcome);
        Assert.Equal((Instance, ArchiveCause.Manual), (Node("b1").Archived!.By, Node("b1").Archived!.Cause));
        Assert.Equal([Excel], Node("b1").Existence.Keys);
        Assert.Equal("A", Value("b1", Name));
        var state = StateOf(result);
        Assert.Equal((NodeStatus.Archived, ArchiveCause.Manual, 2L), (state.Status, state.Archived!.Cause, state.Version));
    }

    [Fact]
    public void StatusActive_Restores_OnlyByTheArchiver_AnyoneElseOpensAConflict()
    {
        Single(Upsert("b1"));
        Single(Upsert("b1", status: NodeStatus.Archived), Instance, basedOn: 1);

        var other = Single(Upsert("b1", status: NodeStatus.Active), ExcelB);
        Assert.Equal(DecisionOutcome.Conflict, other.Outcome);
        Assert.Equal(NodeStatus.Archived, Node("b1").Status);
        var conflict = OnlyConflict();
        Assert.Equal((ConflictKind.Archive, "archived", Instance, "active", ExcelB),
            (conflict.Kind, conflict.Current.Value, conflict.Current.Source, conflict.Other.Value, conflict.Other.Source));

        var archiver = Single(Upsert("b1", status: NodeStatus.Active), Instance, basedOn: Node("b1").Version);
        Assert.Equal(NodeStatus.Active, Node("b1").Status);
        Assert.Equal(NodeStatus.Active, StateOf(archiver).Status);
        Assert.DoesNotContain(Instance, Node("b1").Existence.Keys);
        Assert.Equal((ConflictStatus.Superseded, Instance), (OnlyConflict().Status, OnlyConflict().ClosedBy));
    }

    [Fact]
    public void AnotherSourceChangingAManualArchive_OpensOneConflict_AndTheNodeStaysArchived()
    {
        Single(Upsert("b1"), Instance);
        Single(Upsert("b1", status: NodeStatus.Archived), Instance, basedOn: 1);

        Assert.Equal(DecisionOutcome.Conflict, Single(Upsert("b1", values: Values((Name, "RIVERSIDE")))).Outcome);
        Single(Upsert("b1", values: Values((Name, "RIVERSIDE 2"))));
        // Asserting the node again changes no value: no conflict.
        Single(Upsert("b1"), ExcelB);

        Assert.Equal(NodeStatus.Archived, Node("b1").Status);
        Assert.Contains(Excel, Node("b1").Existence.Keys);
        Assert.Equal("RIVERSIDE 2", Value("b1", Name));
        var conflict = OnlyConflict();
        Assert.Equal((ConflictKind.Archive, "active", Excel, ConflictStatus.Open), (conflict.Kind, conflict.Other.Value, conflict.Other.Source, conflict.Status));
    }

    [Fact]
    public void AStaleArchive_IsAnArchiveConflict_AndTheNodeStaysActive()
    {
        Single(Upsert("b1", values: Values((Hoehe, "12"))));
        Single(Upsert("b1", values: Values((Hoehe, "13"))));

        var result = Single(Upsert("b1", status: NodeStatus.Archived), Instance, basedOn: 1);
        Assert.Equal(DecisionOutcome.Conflict, result.Outcome);
        Assert.Equal(NodeStatus.Active, Node("b1").Status);
        var conflict = OnlyConflict();
        Assert.Equal((ConflictKind.Archive, (string?)null, "active", "archived"), (conflict.Kind, conflict.Property, conflict.Current.Value, conflict.Other.Value));

        Single(Upsert("b1", status: NodeStatus.Archived), Instance, basedOn: 2);
        Assert.Equal(NodeStatus.Archived, Node("b1").Status);
        Assert.Equal((ConflictStatus.Resolved, Instance), (OnlyConflict().Status, OnlyConflict().ClosedBy));
    }

    [Fact]
    public void AStatus_NeedsWriteOnTheClassification()
    {
        Single(Upsert("b1"));
        _rules.Rights[(UseCase, Building)] = ([Name, Hoehe, Baujahr], []);

        var result = Single(Upsert("b1", status: NodeStatus.Archived), Instance, basedOn: 1);
        Assert.Equal(DecisionOutcome.Rejected, result.Outcome);
        Assert.Contains("may not write", Assert.Single(result.Reasons));
        Assert.Equal(NodeStatus.Active, Node("b1").Status);
    }

    // ── rule 3 for relations: Status removes and brings back ──────────────────

    private static readonly RelationKey Storey1 = new("b1", HasStorey, "s1");

    private GraphRelation Rel() => _graph.Relation(Storey1)!;

    /// <summary>b1 -hasStorey-> s1 from an Excel import, removed in the Instance UI.</summary>
    private UnitResult ImportAndRemove()
    {
        Batch(Excel, Upsert("b1"), Upsert("s1", Storey), Relation("b1", "s1"));
        return Single(Relation("b1", "s1", NodeStatus.Archived), Instance, basedOn: Node("b1").Version, actor: "sub-bob");
    }

    [Fact]
    public void StatusArchived_RemovesARelationForEveryone_WhileSourcesStillAssertIt()
    {
        var removed = ImportAndRemove();

        Assert.Equal(DecisionOutcome.Accepted, removed.Outcome);
        Assert.False(Rel().Exists);
        Assert.Equal(Instance, Rel().Removed!.By);
        Assert.Equal([Excel], Rel().Sources);
        var tombstone = Assert.Single(Of(removed, GraphEventTypes.RelationDeleted));
        Assert.Equal((GraphKeys.Relation("b1", HasStorey, "s1"), (string?)null), (tombstone.Key, tombstone.Value));
        // The subject changed: created at 1, the relation appeared at 2, removed at 3.
        Assert.Equal((3L, 3L), (StateOf(removed).Version, Rel().Version));

        // Removing it again, or withdrawing an assertion the sender never made, does nothing.
        Assert.Equal(DecisionOutcome.Ignored, Single(Relation("b1", "s1", NodeStatus.Archived), Instance).Outcome);
        Assert.Equal(DecisionOutcome.Ignored, Single(Unrelation("b1", "s1"), Instance).Outcome);
    }

    [Fact]
    public void RemovingARelation_NeedsTheRightsOfAssertingIt_AndNoSnapshotBatchCarriesIt()
    {
        Batch(Excel, Upsert("b1"), Upsert("s1", Storey), Relation("b1", "s1"));
        _rules.Rights[(UseCase, Building)] = ([Name], []);
        _rules.Rights[(UseCase, Storey)] = ([Name], []);

        var refused = Single(Relation("b1", "s1", NodeStatus.Archived), Instance);
        Assert.Equal(DecisionOutcome.Rejected, refused.Outcome);
        Assert.Contains("may write neither end", Assert.Single(refused.Reasons));
        Assert.True(Rel().Exists);

        _rules.Rights.Clear();
        var snapshot = Batch(Excel, Upsert("b1"), Upsert("s1", Storey), Relation("b1", "s1", NodeStatus.Archived));
        Assert.Equal(DecisionOutcome.Rejected, snapshot.Outcome);
        Assert.Contains("carries no Status", Assert.Single(snapshot.Reasons));
        Assert.True(Rel().Exists);
    }

    [Fact]
    public void ARelationDeleted_StillWithdrawsOnlyTheSendersOwnAssertion()
    {
        Batch(Excel, Upsert("b1"), Upsert("s1", Storey), Relation("b1", "s1"));
        Single(Relation("b1", "s1"), ExcelB);

        Assert.Equal(DecisionOutcome.Ignored, Single(Unrelation("b1", "s1"), Instance).Outcome);
        Single(Unrelation("b1", "s1"), ExcelB);
        // A snapshot batch of the other import leaves it out: the same withdrawal.
        Batch(Excel, Upsert("b1"), Upsert("s1", Storey));

        Assert.False(Rel().Exists);
        Assert.Null(Rel().Removed);
        Assert.Equal(DecisionOutcome.Accepted, Single(Relation("b1", "s1"), ExcelB).Outcome);
        Assert.True(Rel().Exists);
    }

    [Fact]
    public void ARemovedRelation_ComesBackOnlyThroughItsRemover_AnotherSourceOpensAConflict()
    {
        ImportAndRemove();

        // The import delivers it again: it asserted it before, so nothing changes.
        var reimport = Batch(Excel, Upsert("b1"), Upsert("s1", Storey), Relation("b1", "s1"));
        Assert.Equal((DecisionOutcome.Ignored, 0), (reimport.Outcome, reimport.Relations));
        Assert.False(Rel().Exists);
        Assert.Empty(_graph.Conflicts);

        // Another source asserts it, or wants it back: it stays removed, with one conflict for that source.
        Assert.Equal(DecisionOutcome.Conflict, Single(Relation("b1", "s1"), ExcelB).Outcome);
        Single(Relation("b1", "s1"), ExcelB);
        Single(Relation("b1", "s1", NodeStatus.Active), ExcelB);
        Assert.False(Rel().Exists);
        Assert.Equal([Excel, ExcelB], Rel().Sources.Order());
        var conflict = OnlyConflict();
        Assert.Equal((ConflictKind.Relation, "removed", Instance, "asserted", ExcelB, ConflictStatus.Open),
            (conflict.Kind, conflict.Current.Value, conflict.Current.Source, conflict.Other.Value, conflict.Other.Source, conflict.Status));

        // The remover asserting it without Status leaves it removed; with Status Active it is back.
        Single(Relation("b1", "s1"), Instance);
        Assert.False(Rel().Exists);
        var back = Single(Relation("b1", "s1", NodeStatus.Active), Instance, basedOn: Node("b1").Version);
        Assert.Equal(DecisionOutcome.Accepted, back.Outcome);
        Assert.True(Rel().Exists);
        Assert.Null(Rel().Removed);
        Assert.Equal([Excel, ExcelB, Instance], Rel().Sources.Order());
        Assert.NotNull(Assert.Single(Of(back, GraphEventTypes.RelationUpserted)).Value);
        Assert.Equal((ConflictStatus.Superseded, Instance), (OnlyConflict().Status, OnlyConflict().ClosedBy));
    }

    [Fact]
    public void RemovingAgain_AfterTheRemoverBroughtItBack_RemovesItForEveryone()
    {
        ImportAndRemove();
        Single(Relation("b1", "s1", NodeStatus.Active), Instance, basedOn: Node("b1").Version);
        Assert.Equal([Excel, Instance], Rel().Sources.Order());

        var again = Single(Relation("b1", "s1", NodeStatus.Archived), Instance, basedOn: Node("b1").Version);

        Assert.Equal(DecisionOutcome.Accepted, again.Outcome);
        Assert.False(Rel().Exists);
        Assert.Null(Assert.Single(Of(again, GraphEventTypes.RelationDeleted)).Value);
    }

    [Fact]
    public void ASourceWithdrawingARemovedRelation_ChangesNothingVisible_AndResolvesItsConflict()
    {
        ImportAndRemove();
        Single(Relation("b1", "s1"), ExcelB);
        var version = Node("b1").Version;

        var withdrawn = Single(Unrelation("b1", "s1"), ExcelB);

        Assert.Equal(DecisionOutcome.Accepted, withdrawn.Outcome);
        Assert.Empty(Of(withdrawn, GraphEventTypes.RelationDeleted));
        Assert.Equal(version, Node("b1").Version);
        Assert.Equal([Excel], Rel().Sources);
        Assert.Equal((ConflictStatus.Resolved, ExcelB), (OnlyConflict().Status, OnlyConflict().ClosedBy));
        Assert.Equal(Instance, Rel().Removed!.By);
    }

    [Fact]
    public void AStaleRemoval_IsARelationConflict_AndTheRouterUiCanRemoveIt()
    {
        Single(Upsert("b1"));
        Single(Upsert("s1", Storey));
        // Appears at version 2, after what the Instance user saw.
        Single(Relation("b1", "s1"));

        var stale = Single(Relation("b1", "s1", NodeStatus.Archived), Instance, basedOn: 1);
        Assert.Equal(DecisionOutcome.Conflict, stale.Outcome);
        Assert.True(Rel().Exists);
        var conflict = OnlyConflict();
        Assert.Equal(("asserted", "removed", 1L), (conflict.Current.Value, conflict.Other.Value, conflict.Base!.Version));

        Assert.Equal(DecisionOutcome.Accepted, DecideInRouterUi(conflict, "other").Outcome);
        Assert.False(Rel().Exists);
        Assert.Equal(Instance, Rel().Removed!.By);
        Assert.Equal(ConflictStatus.Resolved, OnlyConflict().Status);
    }

    [Fact]
    public void ResolvingARemovalConflict_WithTheOtherSide_BringsTheRelationBack()
    {
        ImportAndRemove();
        Single(Relation("b1", "s1"), ExcelB);

        Assert.Equal(DecisionOutcome.Accepted, DecideInRouterUi(OnlyConflict(), "other").Outcome);
        Assert.True(Rel().Exists);
        Assert.Equal((ConflictStatus.Resolved, Admin), (OnlyConflict().Status, OnlyConflict().ClosedBy));
    }

    // ── deleting: no source knows the node any more ────────────────────────────

    private static (string EventType, Guid UseCase, string Key) Sent(OutgoingMessage message) => (message.EventType, message.UseCase, message.Key);

    [Fact]
    public void ANodeDeletedByItsLastSource_IsDeletedWithItsRelations_AndTombstonedWhereTheyWereVisible()
    {
        Single(Upsert("b1", values: Values((Name, "A"))), Instance);
        Single(Upsert("s1", Storey));
        Single(Relation("b1", "s1"), Instance);
        Single(Upsert("b2"));
        Single(Relation("b2", "b1"));
        // A writer without a source claim: b1 stays known by Instance alone, with an open conflict.
        Single(Upsert("b1", values: Values((Name, "B"))), ExcelB, basedOn: 0);
        // The other use case reads buildings, but no storeys.
        _rules.Rights[(OtherUseCase, Building)] = ([Name], []);

        var result = Single(Delete("b1"), Instance, actor: "sub-bob");

        Assert.Equal(DecisionOutcome.Accepted, result.Outcome);
        Assert.Equal((2, 2), (result.Nodes, result.Relations));
        Assert.Null(_graph.Node("b1"));
        Assert.Null(_graph.Relation(new RelationKey("b1", HasStorey, "s1")));
        Assert.Null(_graph.Relation(new RelationKey("b2", HasStorey, "b1")));
        // The relation from b2 disappeared, the one to s1 left with its subject.
        Assert.Equal((3L, 1L), (Node("b2").Version, Node("s1").Version));
        Assert.Equal((ConflictStatus.Superseded, "sub-bob"), (OnlyConflict().Status, OnlyConflict().ClosedBy));

        var b1s1 = GraphKeys.Relation("b1", HasStorey, "s1");
        var b2b1 = GraphKeys.Relation("b2", HasStorey, "b1");
        Assert.Equal(
        [
            (GraphEventTypes.RelationDeleted, UseCase, b1s1),
            (GraphEventTypes.RelationDeleted, UseCase, b2b1),
            (GraphEventTypes.RelationDeleted, OtherUseCase, b2b1),
            (GraphEventTypes.NodeDeleted, UseCase, GraphKeys.Node("b1")),
            (GraphEventTypes.NodeDeleted, OtherUseCase, GraphKeys.Node("b1")),
            (GraphEventTypes.NodeUpserted, UseCase, GraphKeys.Node("b2")),
            (GraphEventTypes.NodeUpserted, OtherUseCase, GraphKeys.Node("b2")),
        ], result.Messages.Select(Sent));
        Assert.All(result.Messages.Take(5), m => Assert.Equal(((string?)null, InstanceModule, result.Unit.CausedBy), (m.Value, m.Origin, m.CausedBy)));
    }

    [Fact]
    public void ANodeArchivedByHand_IsDeleted_OnceNoSourceKnowsItAnyMore()
    {
        Single(Upsert("b1"));
        Single(Upsert("b1", status: NodeStatus.Archived), Instance, basedOn: 1);

        var result = Single(Delete("b1"));

        Assert.Equal(DecisionOutcome.Accepted, result.Outcome);
        Assert.Null(_graph.Node("b1"));
        Assert.Equal((GraphEventTypes.NodeDeleted, UseCase, GraphKeys.Node("b1")), Sent(Assert.Single(result.Messages)));
    }

    [Fact]
    public void ASnapshotBatch_DeletesWhatItLeavesOut_ThatNoOtherSourceKnows()
    {
        Batch(Excel, Upsert("b1"), Upsert("s1", Storey), Upsert("s2", Storey), Relation("b1", "s1"));
        Single(Upsert("s2", Storey), ExcelB);
        Single(Relation("s2", "s1"), ExcelB);

        var result = Batch(Excel, Upsert("b1"));

        Assert.Equal((DecisionOutcome.Accepted, 3, 2), (result.Outcome, result.Nodes, result.Relations));
        Assert.Null(_graph.Node("s1"));
        Assert.Null(_graph.Relation(new RelationKey("b1", HasStorey, "s1")));
        Assert.Null(_graph.Relation(new RelationKey("s2", HasStorey, "s1")));
        Assert.Equal([ExcelB], Node("s2").Existence.Keys);
        Assert.Equal(NodeStatus.Active, Node("s2").Status);
        Assert.Equal(
        [
            (GraphEventTypes.RelationDeleted, UseCase, GraphKeys.Relation("b1", HasStorey, "s1")),
            (GraphEventTypes.RelationDeleted, UseCase, GraphKeys.Relation("s2", HasStorey, "s1")),
            (GraphEventTypes.NodeDeleted, UseCase, GraphKeys.Node("s1")),
            (GraphEventTypes.NodeUpserted, UseCase, GraphKeys.Node("b1")),
            (GraphEventTypes.NodeUpserted, UseCase, GraphKeys.Node("s2")),
            (GraphEventTypes.BatchApplied, UseCase, GraphKeys.Batch(result.Unit.BatchId!)),
        ], result.Messages.Select(Sent));
    }

    [Fact]
    public void AUnitRejectedAfterADelete_PutsBackTheNodeAndItsRelations()
    {
        Single(Upsert("b1"), Instance);
        Single(Upsert("s1", Storey));
        Single(Relation("b1", "s1"), Instance);

        // The change after the delete finds no node to change: the unit is rolled back as a whole.
        var result = Changes(Instance, Delete("b1"), Upsert("b1", values: Values((Name, "A"))) with { BasedOn = 2 });

        Assert.Equal(DecisionOutcome.Rejected, result.Outcome);
        Assert.Contains("does not exist", Assert.Single(result.Reasons));
        Assert.Equal(2L, Node("b1").Version);
        Assert.Equal([Instance], Node("b1").Existence.Keys);
        Assert.True(_graph.Relation(new RelationKey("b1", HasStorey, "s1"))!.Exists);
        Assert.Equal([new RelationKey("b1", HasStorey, "s1")], _graph.RelationsAt("s1").Select(r => r.Key));
    }

    // ── changes based on a version ─────────────────────────────────────────────

    [Fact]
    public void AChange_OnTheCurrentVersion_FastForwards()
    {
        Single(Upsert("b1", values: Values((Hoehe, "12"))));

        var result = Single(Upsert("b1", values: Values((Hoehe, "14"))), Instance, basedOn: 1, actor: "sub-bob");
        Assert.Equal(DecisionOutcome.Accepted, result.Outcome);
        Assert.Equal("14", Value("b1", Hoehe));
        Assert.Equal(new ValueSetter(Instance, "sub-bob", Node("b1").Properties[Hoehe].SetBy!.At), Node("b1").Properties[Hoehe].SetBy);

        var state = StateOf(result);
        Assert.Equal((2L, "14", Instance, result.Unit.EventId), (state.Version, state.Values[Hoehe], state.Sources[Hoehe], state.CausedBy));
    }

    [Fact]
    public void TwoWritersOnTheSameVersion_ConflictOnlyOnTheSameProperty()
    {
        Single(Upsert("b1", values: Values((Name, "A"), (Hoehe, "12"))));

        // A sets Name, B sets Hoehe, both on version 1: both are applied.
        Assert.Equal(DecisionOutcome.Accepted, Single(Upsert("b1", values: Values((Name, "B"))), Instance, basedOn: 1).Outcome);
        Assert.Equal(DecisionOutcome.Accepted, Single(Upsert("b1", values: Values((Hoehe, "13"))), ExcelB, basedOn: 1).Outcome);
        Assert.Equal(("B", "13"), (Value("b1", Name), Value("b1", Hoehe)));
        Assert.Empty(_graph.Conflicts);

        // B also sets Name on version 1: A's value stays, the rest of B's change is applied.
        var result = Single(Upsert("b1", values: Values((Name, "C"), (Baujahr, "1999"))), ExcelB, basedOn: 1);
        Assert.Equal(DecisionOutcome.Conflict, result.Outcome);
        Assert.Equal(("B", "1999"), (Value("b1", Name), Value("b1", Baujahr)));
        Assert.Equal((Name, "B", "C"), (OnlyConflict().Property, OnlyConflict().Current.Value, OnlyConflict().Other.Value));
    }

    [Fact]
    public void TheSameValue_AfterBasedOn_IsANoOp_AndEchoesTheNode()
    {
        Single(Upsert("b1", values: Values((Hoehe, "12"))));
        Single(Upsert("b1", values: Values((Hoehe, "13"))));

        var result = Single(Upsert("b1", values: Values((Hoehe, "13"))), Instance, basedOn: 1);
        Assert.Equal(DecisionOutcome.Ignored, result.Outcome);
        Assert.Equal(2, Node("b1").Version);
        Assert.Equal(Excel, Node("b1").Properties[Hoehe].SetBy!.Source);
        Assert.Empty(_graph.Conflicts);
        Assert.Equal(result.Unit.EventId, StateOf(result).CausedBy);
    }

    [Fact]
    public void AStaleChange_OpensAConflictPerStaleProperty_AndAppliesTheRest()
    {
        Single(Upsert("b1", values: Values((Name, "A"), (Hoehe, "12"), (Baujahr, "1999"))));
        Single(Upsert("b1", values: Values((Name, "A"), (Hoehe, "14"), (Baujahr, "2000"))));

        var result = Single(Upsert("b1", values: Values((Name, "B"), (Hoehe, "15"), (Baujahr, "2001"))), Instance, basedOn: 1, actor: "sub-bob");

        Assert.Equal(DecisionOutcome.Conflict, result.Outcome);
        Assert.Equal(BatchStatus.Applied, result.BatchStatus);
        Assert.Equal(2, result.Conflicts);
        Assert.Equal(("B", "14", "2000"), (Value("b1", Name), Value("b1", Hoehe), Value("b1", Baujahr)));
        Assert.Equal(result.Unit.EventId, StateOf(result).CausedBy);

        Assert.Equal([Baujahr, Hoehe], Open().Select(c => c.Property).Order());
        var hoehe = Open().Single(c => c.Property == Hoehe);
        Assert.Equal((ConflictKind.Value, InstanceModule, "b1"), (hoehe.Kind, hoehe.App, hoehe.Node));
        Assert.Equal((Instance, 1L), (hoehe.Base!.Source, hoehe.Base.Version));
        Assert.Equal(("14", Excel, 2L), (hoehe.Current.Value, hoehe.Current.Source, hoehe.Current.Version));
        Assert.Equal(("15", Instance, "sub-bob", result.Unit.EventId), (hoehe.Other.Value, hoehe.Other.Source, hoehe.Other.Actor, hoehe.CausedBy));
    }

    [Fact]
    public void AStaleChange_WithNothingElse_LeavesTheNode_AndEchoesIt()
    {
        Single(Upsert("b1", values: Values((Hoehe, "12"))));
        Single(Upsert("b1", values: Values((Hoehe, "14"))));

        var result = Single(Upsert("b1", values: Values((Hoehe, "15"))), Instance, basedOn: 1);
        Assert.Equal(DecisionOutcome.Conflict, result.Outcome);
        Assert.Equal(2, Node("b1").Version);
        var echo = StateOf(result);
        Assert.Equal((2L, "14", result.Unit.EventId), (echo.Version, echo.Values[Hoehe], echo.CausedBy));
    }

    [Fact]
    public void AStaleRelationChange_IsARelationConflict_BothWays()
    {
        Single(Upsert("b1"));
        Single(Upsert("s1", Storey));
        Assert.Equal(DecisionOutcome.Accepted, Single(Relation("b1", "s1"), Instance, basedOn: 1).Outcome);
        Assert.Equal(2, Node("b1").Version);

        // Withdrawn by a view still on version 1: the relation was asserted after it.
        var withdrawn = Single(Unrelation("b1", "s1"), Instance, basedOn: 1);
        Assert.Equal(DecisionOutcome.Conflict, withdrawn.Outcome);
        var conflict = OnlyConflict();
        Assert.Equal((ConflictKind.Relation, HasStorey, "s1", "asserted", "withdrawn"),
            (conflict.Kind, conflict.Predicate, conflict.Object, conflict.Current.Value, conflict.Other.Value));
        Assert.True(_graph.Relation(new RelationKey("b1", HasStorey, "s1"))!.Exists);

        var removed = Single(Unrelation("b1", "s1"), Instance, basedOn: 2);
        Assert.Equal(DecisionOutcome.Accepted, removed.Outcome);
        Assert.Equal((ConflictStatus.Resolved, Instance), (OnlyConflict().Status, OnlyConflict().ClosedBy));
        Assert.Null(Assert.Single(Of(removed, GraphEventTypes.RelationDeleted)).Value);

        // Asserted again by a view still on version 2: the relation was withdrawn after it.
        Assert.Equal(DecisionOutcome.Conflict, Single(Relation("b1", "s1"), Instance, basedOn: 2).Outcome);
        Assert.False(_graph.Relation(new RelationKey("b1", HasStorey, "s1"))!.Exists);
    }

    [Fact]
    public void AWriter_CanSetAValueExplicitlyEmpty()
    {
        Single(Upsert("b1", values: Values((Name, "A"))));
        var state = StateOf(Single(Upsert("b1", values: Values((Name, null))), Instance, basedOn: 1));

        Assert.True(state.Values.ContainsKey(Name));
        Assert.Null(state.Values[Name]);
    }

    // ── changes without a version ──────────────────────────────────────────────

    [Fact]
    public void ASourceChange_AgainstANewerValueOfAnotherSource_OpensAConflict_AndKeepsTheCurrentValue()
    {
        Single(Upsert("b1", values: Values((Hoehe, "12"))));
        Single(Upsert("b1", values: Values((Hoehe, "14"))), Instance, basedOn: 1, actor: "sub-bob");

        var result = Batch(Excel, Upsert("b1", values: Values((Hoehe, "13"))));

        Assert.Equal(DecisionOutcome.Conflict, result.Outcome);
        Assert.Equal("14", Value("b1", Hoehe));
        Assert.Equal("13", Node("b1").Properties[Hoehe].Contributions[Excel].Value);
        Assert.Equal(2, Node("b1").Version);

        var conflict = OnlyConflict();
        Assert.Equal((ConflictStatus.Open, ConflictKind.Value, ExcelModule, "b1", Hoehe, result.Unit.BatchId),
            (conflict.Status, conflict.Kind, conflict.App, conflict.Node, conflict.Property, conflict.CausedBy));
        Assert.Equal(("12", Excel), (conflict.Base!.Value, conflict.Base.Source));
        Assert.Equal(("14", Instance, "sub-bob", 2L), (conflict.Current.Value, conflict.Current.Source, conflict.Current.Actor, conflict.Current.Version));
        Assert.Equal(("13", Excel, result.Unit.BatchId), (conflict.Other.Value, conflict.Other.Source, conflict.Other.BatchId));
        Assert.Equal(1, GraphJson.Deserialize<BatchApplied>(Assert.Single(Of(result, GraphEventTypes.BatchApplied)).Value!)!.Conflicts);
        Assert.Empty(Of(result, GraphEventTypes.NodeUpserted));
    }

    [Fact]
    public void AFirstDelivery_AgainstAnotherSourcesValue_OpensAConflictWithoutBase()
    {
        Single(Upsert("b1", values: Values((Hoehe, "14"))), ExcelB);
        Single(Upsert("b1", values: Values((Hoehe, "13"))));

        Assert.Null(OnlyConflict().Base);
        Assert.Equal("14", Value("b1", Hoehe));
    }

    [Fact]
    public void ASourceRepeatingItsLastDelivery_ChangesNothing()
    {
        Single(Upsert("b1", values: Values((Hoehe, "12"))));
        Single(Upsert("b1", values: Values((Hoehe, "14"))), Instance, basedOn: 1);

        Assert.Equal(DecisionOutcome.Ignored, Single(Upsert("b1", values: Values((Hoehe, "12")))).Outcome);
        Assert.Empty(_graph.Conflicts);
        Assert.Equal("14", Value("b1", Hoehe));
    }

    // ── closing open conflicts ─────────────────────────────────────────────────

    private Conflict OpenASourceConflict()
    {
        Single(Upsert("b1", values: Values((Hoehe, "12"))));
        Single(Upsert("b1", values: Values((Hoehe, "14"))), Instance, basedOn: 1);
        Single(Upsert("b1", values: Values((Hoehe, "13"))));
        return OnlyConflict();
    }

    /// <summary>The <c>sub</c> of the admin who decides conflicts in the router UI.</summary>
    private const string Admin = "sub-admin";

    private UnitResult DecideInRouterUi(Conflict conflict, string choice, string? value = null, long? basedOn = null)
    {
        var change = RouterProcessor.ResolveChange(conflict, Node(conflict.Node), choice, value, Guid.NewGuid().ToString(), Admin);
        return Process(basedOn is null ? change : change with { BasedOn = basedOn });
    }

    private UnitResult KeepCurrentInRouterUi(Conflict conflict)
    {
        var application = _engine.Begin(new UnitInfo(RouterProcessor.DecisionModule, null, "e-decision", RouterProcessor.DecisionSource, conflict.UseCase, Admin));
        _engine.KeepCurrent(conflict.Id, Admin, application);
        return _engine.Finish(application);
    }

    [Fact]
    public void DecidingForTheSender_SetsTheValueAsTheSenders_AndSendsNothingButTheState()
    {
        var conflict = OpenASourceConflict();

        var result = DecideInRouterUi(conflict, "other");
        Assert.Equal(DecisionOutcome.Accepted, result.Outcome);
        Assert.Equal("13", Value("b1", Hoehe));
        Assert.Equal((Excel, Admin), (Node("b1").Properties[Hoehe].SetBy!.Source, Node("b1").Properties[Hoehe].SetBy!.Actor));
        Assert.DoesNotContain(RouterProcessor.DecisionSource, Node("b1").Existence.Keys);
        Assert.Equal((ConflictStatus.Resolved, Admin, "13"), (OnlyConflict().Status, OnlyConflict().ClosedBy, OnlyConflict().ResolvedValue));
        Assert.All(result.Messages, m => Assert.Equal(GraphTopics.Current(UseCase), m.Topic));
    }

    [Fact]
    public void AValueDecidedForTheSender_GoesWhenTheSenderWithdrawsIt()
    {
        DecideInRouterUi(OpenASourceConflict(), "other");

        // A snapshot of the sender without the property withdraws its value.
        Batch(Excel, Upsert("b1"));

        Assert.Equal(("14", Instance), (Value("b1", Hoehe), Node("b1").Properties[Hoehe].SetBy!.Source));
    }

    [Fact]
    public void AValueOfTheAdminsOwn_IsTheRouters()
    {
        DecideInRouterUi(OpenASourceConflict(), "value", "15");

        Assert.Equal(("15", RouterProcessor.DecisionSource), (Value("b1", Hoehe), Node("b1").Properties[Hoehe].SetBy!.Source));
    }

    [Fact]
    public void DecidingOnAnOldVersion_IsRejected()
    {
        var conflict = OpenASourceConflict();

        var result = DecideInRouterUi(conflict, "value", "13", basedOn: 1);
        Assert.Equal(DecisionOutcome.Rejected, result.Outcome);
        Assert.Contains("current version 2", Assert.Single(result.Reasons));
        Assert.Equal(ConflictStatus.Open, OnlyConflict().Status);
    }

    [Fact]
    public void KeepingTheCurrentValue_ChangesNothing_AndEchoesTheStateToTheSender()
    {
        // Excel sends through the other use case, which reads Hoehe too.
        _rules.Rights[(OtherUseCase, Building)] = ([], [Name, Hoehe]);
        Single(Upsert("b1", values: Values((Hoehe, "12"))));
        Single(Upsert("b1", values: Values((Hoehe, "14"))), Instance, basedOn: 1);
        Single(Upsert("b1", values: Values((Hoehe, "13"))), useCase: OtherUseCase);

        var result = KeepCurrentInRouterUi(OnlyConflict());

        Assert.Equal(DecisionOutcome.Accepted, result.Outcome);
        Assert.Equal((ConflictStatus.Resolved, Admin, "14"), (OnlyConflict().Status, OnlyConflict().ClosedBy, OnlyConflict().ResolvedValue));
        Assert.Equal((2L, "14"), (Node("b1").Version, Value("b1", Hoehe)));
        var echo = Assert.Single(result.Messages);
        Assert.Equal((GraphTopics.Current(OtherUseCase), GraphKeys.Node("b1"), RouterMessages.EventRouterOrigin), (echo.Topic, echo.Key, echo.Origin));
        var state = StateOf(result);
        Assert.Equal((2L, "14", "e-decision"), (state.Version, state.Values[Hoehe], state.CausedBy));
    }

    [Fact]
    public void DecidingForTheSender_GoesOutToEveryUseCaseThatReadsTheNode_AsAChangeOfTheRouter()
    {
        _rules.Rights[(OtherUseCase, Building)] = ([], [Name, Hoehe]);
        Single(Upsert("b1", values: Values((Hoehe, "12"))));
        Single(Upsert("b1", values: Values((Hoehe, "14"))), Instance, basedOn: 1);
        Single(Upsert("b1", values: Values((Hoehe, "13"))), useCase: OtherUseCase);

        var result = DecideInRouterUi(OnlyConflict(), "other");

        Assert.Equal(DecisionOutcome.Accepted, result.Outcome);
        Assert.Equal(3L, Node("b1").Version);
        Assert.Equal((Excel, Admin), (Node("b1").Properties[Hoehe].SetBy!.Source, Node("b1").Properties[Hoehe].SetBy!.Actor));
        Assert.Equal(
            [GraphTopics.Current(UseCase), GraphTopics.Current(OtherUseCase)],
            result.Messages.Select(m => m.Topic).Order(StringComparer.Ordinal));
        Assert.All(result.Messages, m => Assert.Equal(RouterMessages.EventRouterOrigin, m.Origin));
        Assert.All(result.Messages, m =>
        {
            var state = GraphJson.Deserialize<NodeState>(m.Value!)!;
            Assert.Equal((3L, "13", Excel), (state.Version, state.Values[Hoehe], state.Sources[Hoehe]));
        });
        Assert.Equal((ConflictStatus.Resolved, Admin, "13"), (OnlyConflict().Status, OnlyConflict().ClosedBy, OnlyConflict().ResolvedValue));
    }

    [Fact]
    public void KeepingTheCurrentRelation_ChangesNothing_AndEchoesItsSubjectToTheSender()
    {
        ImportAndRemove();
        Single(Relation("b1", "s1"), ExcelB);
        var version = Node("b1").Version;

        var result = KeepCurrentInRouterUi(OnlyConflict());

        Assert.False(Rel().Exists);
        Assert.Equal(version, Node("b1").Version);
        Assert.Equal((GraphTopics.Current(UseCase), GraphKeys.Node("b1")), (Assert.Single(result.Messages).Topic, result.Messages[0].Key));
        Assert.Equal((ConflictStatus.Resolved, Admin), (OnlyConflict().Status, OnlyConflict().ClosedBy));
    }

    [Fact]
    public void KeepingTheCurrentArchive_LeavesTheNodeArchived()
    {
        Single(Upsert("b1", status: NodeStatus.Archived), Instance);
        Single(Upsert("b1", status: NodeStatus.Active), ExcelB);
        var version = Node("b1").Version;

        var result = KeepCurrentInRouterUi(OnlyConflict());

        Assert.Equal((NodeStatus.Archived, version), (Node("b1").Status, Node("b1").Version));
        Assert.Equal(NodeStatus.Archived, StateOf(result).Status);
        Assert.Equal((ConflictStatus.Resolved, Admin), (OnlyConflict().Status, OnlyConflict().ClosedBy));
    }

    [Fact]
    public void ResolvingAnArchiveConflict_WithTheOtherSide_ArchivesOrRestores()
    {
        Single(Upsert("b1", values: Values((Hoehe, "12"))));
        Single(Upsert("b1", values: Values((Hoehe, "13"))));
        Single(Upsert("b1", status: NodeStatus.Archived), Instance, basedOn: 1);

        Assert.Equal(DecisionOutcome.Accepted, DecideInRouterUi(OnlyConflict(), "other").Outcome);
        Assert.Equal((Instance, ArchiveCause.Manual), (Node("b1").Archived!.By, Node("b1").Archived!.Cause));
        Assert.Equal((ConflictStatus.Resolved, Admin), (OnlyConflict().Status, OnlyConflict().ClosedBy));

        // Excel restores what Instance archived: a conflict, which the debug UI decides for Excel.
        Single(Upsert("b1", status: NodeStatus.Active), ExcelB);
        var restore = Open().Single();
        Assert.Equal(DecisionOutcome.Accepted, DecideInRouterUi(restore, "other").Outcome);
        Assert.Equal(NodeStatus.Active, Node("b1").Status);
    }

    [Fact]
    public void ResolvingARelationConflict_WithTheOtherSide_AppliesTheRelationChange()
    {
        Single(Upsert("b1"));
        Single(Upsert("s1", Storey));
        Single(Relation("b1", "s1"), Instance, basedOn: 1);
        Single(Unrelation("b1", "s1"), Instance, basedOn: 1);

        Assert.Equal(DecisionOutcome.Accepted, DecideInRouterUi(OnlyConflict(), "other").Outcome);
        Assert.False(_graph.Relation(new RelationKey("b1", HasStorey, "s1"))!.Exists);
        Assert.Equal(ConflictStatus.Resolved, OnlyConflict().Status);
    }

    [Fact]
    public void AChangeOfThePropertyByAnother_SupersedesTheOpenConflict()
    {
        OpenASourceConflict();

        Single(Upsert("b1", values: Values((Hoehe, "15"))), Instance, basedOn: 2, actor: "sub-carol");
        Assert.Equal((ConflictStatus.Superseded, "sub-carol", "15"), (OnlyConflict().Status, OnlyConflict().ClosedBy, OnlyConflict().ResolvedValue));
    }

    [Fact]
    public void TheSourceAgreeingWithTheCurrentValue_ResolvesItsConflict()
    {
        OpenASourceConflict();

        Assert.Equal(DecisionOutcome.Accepted, Single(Upsert("b1", values: Values((Hoehe, "14")))).Outcome);
        Assert.Equal((ConflictStatus.Resolved, Excel), (OnlyConflict().Status, OnlyConflict().ClosedBy));
        Assert.Equal(Instance, Node("b1").Properties[Hoehe].SetBy!.Source);
    }

    [Fact]
    public void TheSourceNoLongerSendingTheProperty_ResolvesItsConflict()
    {
        OpenASourceConflict();

        Batch(Excel, Upsert("b1"));
        Assert.Equal((ConflictStatus.Resolved, "14"), (OnlyConflict().Status, OnlyConflict().ResolvedValue));
    }

    [Fact]
    public void TheSourceDeliveringAgain_AppliesFromItsNewBase_AndResolvesItsConflict()
    {
        OpenASourceConflict();

        // Its last delivery (13) is now its merge base, and nobody changed the value since.
        Single(Upsert("b1", values: Values((Hoehe, "16"))), actor: "sub-importer");
        Assert.Equal("16", Value("b1", Hoehe));
        Assert.Equal((ConflictStatus.Resolved, "sub-importer"), (OnlyConflict().Status, OnlyConflict().ClosedBy));
    }

    [Fact]
    public void TheWriterSendingAgainOnTheCurrentVersion_ResolvesItsConflict()
    {
        Single(Upsert("b1", values: Values((Hoehe, "12"))));
        Single(Upsert("b1", values: Values((Hoehe, "14"))));
        Single(Upsert("b1", values: Values((Hoehe, "15"))), Instance, basedOn: 1);

        Single(Upsert("b1", values: Values((Hoehe, "15"))), Instance, basedOn: 2);
        Assert.Equal(("15", ConflictStatus.Resolved, Instance), (Value("b1", Hoehe), OnlyConflict().Status, OnlyConflict().ClosedBy));
    }

    // ── reading ────────────────────────────────────────────────────────────────

    [Fact]
    public void AnInboxBody_IsReadByItsEventType_AndCheckedForWhatTheSchemaCannot()
    {
        Assert.False(GraphChange.TryParse(ExcelModule, GraphEventTypes.NodeUpserted, "e", "{\"NodeId\":\"b1\"}", out _, out var missing));
        Assert.Contains("not valid", missing);

        var body = GraphJson.Serialize(Stamp(Upsert("b1")));
        Assert.False(GraphChange.TryParse(ExcelModule, GraphEventTypes.NodeUpserted, null, body, out _, out var noId));
        Assert.Contains("without a ce_id", noId);

        var noClassification = Stamp(Upsert("b1") with { Classification = " " });
        Assert.False(GraphChange.TryParse(ExcelModule, GraphEventTypes.NodeUpserted, "e", GraphJson.Serialize(noClassification), out _, out var blank));
        Assert.Contains("without a Classification", blank);

        var badStatus = Stamp(Upsert("b1", status: "Deleted"));
        Assert.False(GraphChange.TryParse(ExcelModule, GraphEventTypes.NodeUpserted, "e", GraphJson.Serialize(badStatus), out _, out var status));
        Assert.Contains("neither Archived nor Active", status);

        // A use case that is no GUID is none the UseCaseService has.
        var otherUseCase = body.Replace(UseCase.ToString(), "uc-1");
        Assert.False(GraphChange.TryParse(ExcelModule, GraphEventTypes.NodeUpserted, "e", otherUseCase, out _, out var noGuid));
        Assert.StartsWith("Use case uc-1 does not exist", noGuid);
        var empty = GraphJson.Serialize(Stamp(Upsert("b1"), useCase: Guid.Empty));
        Assert.False(GraphChange.TryParse(ExcelModule, GraphEventTypes.NodeUpserted, "e", empty, out _, out var noUseCase));
        Assert.Contains("without a UseCaseId", noUseCase);

        Assert.False(GraphChange.TryParse(ExcelModule, GraphEventTypes.BatchCompleted, "e", GraphJson.Serialize(Stamp(Completed("r"))), out _, out var marker));
        Assert.Contains("no change", marker);

        var delete = Change(Delete("b1"), Instance, basedOn: 3, eventId: "e-7");
        Assert.Equal((ChangeKind.Withdraw, 3L, "e-7"), (delete.Kind, delete.BasedOn, delete.EventId));
    }
}
