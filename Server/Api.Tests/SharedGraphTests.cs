// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Gaeco.EventRouter.Api.Graph;
using Gaeco.EventRouter.Api.Routing;
using Gaeco.Graph.Contracts;

namespace Gaeco.EventRouter.Api.Tests;

using static Gaeco.EventRouter.Api.Tests.TestGraph;

/// <summary>
/// One graph for all use cases: what a use case may read decides what its state topic gets, what it
/// may write decides what it may change. <see cref="UseCase"/> (A) imports; <see cref="OtherUseCase"/>
/// (B) is another department with rights of its own.
/// </summary>
public sealed class SharedGraphTests : PostgresTest
{
    private static readonly Guid A = UseCase;
    private static readonly Guid B = OtherUseCase;
    private readonly GraphStore _graph = new();

    private static NodeState State(OutgoingMessage message) => GraphJson.Deserialize<NodeState>(message.Value!)!;

    /// <summary>A imports b1 (Name, Hoehe), s1 and b1→s1 in run r1.</summary>
    private async Task<RouterProcessor> ImportAsync()
    {
        var processor = Processor(_graph);
        await processor.ProcessMessagesAsync(
        [
            Message(Upsert("b1", values: Values((Name, "RIVERSIDE"), (Hoehe, "12"))), batchId: "r1"),
            Message(Upsert("s1", Storey, Values((Name, "EG"))), batchId: "r1"),
            Message(Relation("b1", "s1"), batchId: "r1"),
            Message(Completed("r1")),
        ], CancellationToken.None);
        Assert.Equal(DecisionOutcome.Accepted, Assert.Single(await processor.ProcessReadyBatchesAsync(CancellationToken.None)).Outcome);
        return processor;
    }

    [Fact]
    public async Task AnImportInA_AppearsInBsTopic_WithOnlyWhatBMayRead()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        Rules.Rights[(B, Building)] = ([Name], []);

        await ImportAsync();

        // A gets everything; per topic nodes, then relations, then BatchApplied.
        Assert.Equal(
            [GraphEventTypes.NodeUpserted, GraphEventTypes.NodeUpserted, GraphEventTypes.RelationUpserted, GraphEventTypes.BatchApplied],
            SentTo(A).Select(m => m.EventType));
        var forA = State(SentTo(A).Single(m => m.Key == GraphKeys.Node("b1")));
        Assert.Equal([Hoehe, Name], forA.Values.Keys.Order());

        // B reads Name of buildings, no storeys: b1 with Name only, no relation, and the run's end.
        Assert.Equal([GraphEventTypes.NodeUpserted, GraphEventTypes.BatchApplied], SentTo(B).Select(m => m.EventType));
        var forB = State(SentTo(B)[0]);
        Assert.Equal(("b1", forA.Version), (forB.NodeId, forB.Version));
        Assert.Equal(new Dictionary<string, string?> { [Name] = "RIVERSIDE" }, forB.Values);
        Assert.Equal([Name], forB.Sources.Keys);
        Assert.Equal(GraphKeys.Batch("r1"), SentTo(B)[1].Key);
        Assert.Equal([A, B], (await Scalar<Guid[]>("SELECT use_cases FROM batch WHERE batch_id = 'r1'")).Order());
    }

    [Fact]
    public async Task AChangeFromB_WithoutWriteRights_IsRejected()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        Rules.Rights[(B, Building)] = ([Name, Hoehe], [Name]);
        var processor = await ImportAsync();
        Sender.Sent.Clear();

        var batch = await processor.ProcessMessagesAsync(
        [
            // B may write Name, not Hoehe; all or nothing.
            Message(Upsert("b1", values: Values((Name, "Neu"), (Hoehe, "99"))), Instance, basedOn: 2, eventId: "e-hoehe", useCase: B),
            // B may not write storeys, nor read them.
            Message(Upsert("s1", Storey, Values((Name, "OG"))), Instance, basedOn: 1, eventId: "e-storey", useCase: B),
            // A relation needs both ends readable.
            Message(Relation("b1", "s1"), Instance, basedOn: 2, eventId: "e-relation", useCase: B),
        ], CancellationToken.None);

        Assert.Contains($"may not write {Hoehe} of {Building}", Assert.Single(batch.Results["e-hoehe"].Reasons));
        Assert.Contains($"may not write {Storey}", Assert.Single(batch.Results["e-storey"].Reasons));
        Assert.Contains($"may not read {Storey}", Assert.Single(batch.Results["e-relation"].Reasons));
        var saved = (await SavedAsync()).Node("b1")!;
        Assert.Equal(("RIVERSIDE", "12"), (saved.Properties[Name].Value, saved.Properties[Hoehe].Value));
        // The sender sees its rejected change through its node, as far as it may read it.
        Assert.All(Sender.Sent, m => Assert.Equal(GraphTopics.Current(B), m.Topic));
        Assert.Equal(["e-hoehe", "e-relation"], Sender.Sent.Select(m => State(m).CausedBy).Order());
    }

    [Fact]
    public async Task ADepartmentInB_EditsANodeImportedInA_AndBothGetTheNewState()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        Rules.Rights[(B, Building)] = ([Name, Hoehe], [Name]);
        var processor = await ImportAsync();
        Sender.Sent.Clear();

        var batch = await processor.ProcessMessagesAsync(
            [Message(Upsert("b1", values: Values((Name, "Neu"))), Instance, basedOn: 2, eventId: "e-1", actor: "sub-bob", useCase: B)],
            CancellationToken.None);

        Assert.Equal(DecisionOutcome.Accepted, batch.Results["e-1"].Outcome);
        var forA = State(Assert.Single(SentTo(A)));
        var forB = State(Assert.Single(SentTo(B)));
        Assert.Equal((3L, "Neu", "12", Instance), (forA.Version, forA.Values[Name], forA.Values[Hoehe], forA.Sources[Name]));
        Assert.Equal((3L, "Neu", "12"), (forB.Version, forB.Values[Name], forB.Values[Hoehe]));
        Assert.Equal("e-1", forB.CausedBy);
        // The node has no use case; a change based on a version asserts nothing.
        var b1 = (await SavedAsync()).Node("b1")!;
        Assert.Equal(A, b1.Provenance[Excel]);
        Assert.False(b1.Provenance.ContainsKey(Instance));
        Assert.True(b1.Properties[Name].Contributions.ContainsKey(Instance));
    }

    [Fact]
    public async Task AStaleChangeAcrossUseCases_OpensAConflict_ThatNamesTheSendersUseCase()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        Rules.Rights[(B, Building)] = ([Name, Hoehe], [Hoehe]);
        var processor = await ImportAsync();

        await processor.ProcessMessagesAsync(
        [
            // A's department first, on version 2, then B's on the same version.
            Message(Upsert("b1", values: Values((Hoehe, "14"))), Instance, basedOn: 2, useCase: A),
            Message(Upsert("b1", values: Values((Hoehe, "15"))), Instance, basedOn: 2, eventId: "e-b", useCase: B),
        ], CancellationToken.None);

        var conflict = Assert.Single((await SavedAsync()).Conflicts);
        Assert.Equal((ConflictKind.Value, Hoehe, B, "e-b"), (conflict.Kind, conflict.Property, conflict.UseCase, conflict.CausedBy));
        Assert.Equal(("14", "15"), (conflict.Current.Value, conflict.Other.Value));
        Assert.Equal(B, await Scalar<Guid>("SELECT use_case_id FROM conflict"));
        Assert.Equal("14", (await SavedAsync()).Node("b1")!.Properties[Hoehe].Value);
    }

    [Fact]
    public async Task ASourcesRun_ReplacesOnlyWhatItDeliveredThroughItsUseCase()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        Rules.Released.Add((B, Building));
        var processor = Processor(_graph);
        await processor.ProcessMessagesAsync(
        [
            Message(Upsert("b1"), ExcelB, batchId: "ra"),
            Message(Completed("ra"), ExcelB),
            Message(Upsert("b2"), ExcelB, batchId: "rb", useCase: B),
            Message(Completed("rb"), ExcelB, useCase: B),
        ], CancellationToken.None);
        await processor.ProcessReadyBatchesAsync(CancellationToken.None);

        // An empty run of the source in A.
        await processor.ProcessMessagesAsync([Message(Completed("ra2"), ExcelB)], CancellationToken.None);
        await processor.ProcessReadyBatchesAsync(CancellationToken.None);

        // b1 had no other source, so it is deleted for good; b2, delivered through B, stays.
        var saved = await SavedAsync();
        Assert.Null(saved.Node("b1"));
        Assert.Equal(NodeStatus.Active, saved.Node("b2")!.Status);
        Assert.Equal([ProvenanceTokens.Token(B, ExcelB)], await Scalar<string[]>("SELECT provenance FROM node WHERE id = 'b2'"));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM node WHERE id = 'b1'"));
        Assert.Contains(SentTo(A), m => m.Key == GraphKeys.Node("b1") && m.EventType == GraphEventTypes.NodeDeleted);
        Assert.Equal(2L, await Scalar<long>("SELECT count(*) FROM source_use_case"));
    }
}
