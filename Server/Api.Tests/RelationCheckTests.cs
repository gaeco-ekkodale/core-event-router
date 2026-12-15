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
using Gaeco.EventRouter.Api.Options;
using Gaeco.EventRouter.Api.Routing;
using Gaeco.Graph.Contracts;
using Microsoft.Extensions.Logging;

namespace Gaeco.EventRouter.Api.Tests;

using static Gaeco.EventRouter.Api.Tests.TestGraph;

/// <summary>
/// Relations against the ontologies: the predicate is an object property, the subject's classification
/// is in its domain and the object's in its range, each or a subclass; checked once both ends are known.
/// </summary>
public sealed class RelationCheckTests
{
    private const string Zone = "https://w3id.org/bot#Zone";
    private const string Facility = "https://example.org/ontology#Facility";
    private const string Unknown = "https://example.org/ontology#relatesTo";

    private readonly GraphStore _graph = new();
    private readonly WarningLog _log = new();

    /// <summary>
    /// <c>hasStorey</c> relates a <see cref="Zone"/> to a <see cref="TestGraph.Storey"/>; a
    /// <see cref="TestGraph.Building"/> is a <see cref="Facility"/>, which is a <see cref="Zone"/>.
    /// </summary>
    private readonly FixedRules _rules = new()
    {
        Ontologies = new OntologyRelations(
            [HasStorey],
            [(HasStorey, true, Zone), (HasStorey, false, Storey)],
            [(Building, Facility), (Facility, Zone)]),
    };

    private ChangeEngine Engine(RelationCheckMode mode = RelationCheckMode.Reject) =>
        new(_graph, _rules, TimeProvider.System, new RelationCheck(mode, _log));

    private static UnitResult Single(ChangeEngine engine, InboxEvent body)
    {
        var change = Change(body);
        return engine.Process(new UnitInfo(change.Module, null, change.EventId, change.Source, change.UseCase), [change]);
    }

    private static UnitResult Batch(ChangeEngine engine, params InboxEvent[] bodies)
    {
        var batchId = "batch-" + Guid.NewGuid().ToString("N")[..8];
        var changes = bodies.Select(b => Change(b, batchId: batchId)).ToList();
        return engine.Process(new UnitInfo(ExcelModule, batchId, null, Excel, UseCase, Mode: BatchMode.Changes), changes);
    }

    [Fact]
    public void ARelationInDomainAndRange_IsAccepted_ThroughSubclassesOfTheDomain()
    {
        var result = Batch(Engine(), Upsert("b1"), Upsert("s1", Storey), Relation("b1", "s1"));

        Assert.Equal(DecisionOutcome.Accepted, result.Outcome);
        Assert.True(_graph.Relation(new RelationKey("b1", HasStorey, "s1"))!.Exists);
    }

    [Fact]
    public void APredicateNoOntologyDeclares_IsRefused()
    {
        var result = Batch(Engine(), Upsert("b1"), Upsert("s1", Storey), Relation("b1", "s1") with { Predicate = Unknown });

        Assert.Equal(DecisionOutcome.Rejected, result.Outcome);
        Assert.Equal($"{Unknown} is no object property of any ontology. (RelationUpserted b1 -[{Unknown}]-> s1)", Assert.Single(result.Reasons));
    }

    [Fact]
    public void ASubjectOutsideTheDomain_AndAnObjectOutsideTheRange_AreRefused_NamingTheClasses()
    {
        var result = Batch(Engine(), Upsert("b1"), Upsert("s1", Storey), Relation("s1", "b1"));

        Assert.Equal(DecisionOutcome.Rejected, result.Outcome);
        Assert.Equal(
            $"The subject of {HasStorey} must be a {Zone} or a subclass of it, not a {Storey}. "
            + $"The object of {HasStorey} must be a {Storey} or a subclass of it, not a {Building}. (RelationUpserted s1 -[{HasStorey}]-> b1)",
            Assert.Single(result.Reasons));
    }

    [Fact]
    public void ARelationToAnObjectNotKnownYet_IsHeld_AndCheckedOnceTheUnitCreatesTheObject()
    {
        var engine = Engine();
        Assert.Equal(DecisionOutcome.Accepted, Single(engine, Upsert("b1")).Outcome);
        // Its object may come later, in another unit: not checked.
        Assert.Equal(DecisionOutcome.Accepted, Single(engine, Relation("b1", "later")).Outcome);

        var result = Batch(engine, Relation("b1", "b2"), Upsert("b2"));

        Assert.Equal(DecisionOutcome.Rejected, result.Outcome);
        Assert.Contains($"not a {Building}. (RelationUpserted b1 -[{HasStorey}]-> b2)", Assert.Single(result.Reasons));
        Assert.Null(_graph.Node("b2"));
    }

    [Fact]
    public void WarnMode_AcceptsTheRelation_AndLogsEachViolationOnce()
    {
        var engine = Engine(RelationCheckMode.Warn);

        var first = Batch(engine, Upsert("b1"), Upsert("s1", Storey), Relation("s1", "b1"));
        var again = Batch(engine, Upsert("b2"), Relation("s1", "b2"));

        Assert.Equal((DecisionOutcome.Accepted, DecisionOutcome.Accepted), (first.Outcome, again.Outcome));
        Assert.True(_graph.Relation(new RelationKey("s1", HasStorey, "b2"))!.Exists);
        Assert.Contains($"not a {Storey}.", Assert.Single(_log.Warnings));
    }

    [Fact]
    public void WithdrawingOrRemovingARelation_IsNeverRefused()
    {
        _rules.Ontologies = null;
        Batch(Engine(), Upsert("b1"), Upsert("s1", Storey), Relation("s1", "b1"), Relation("b1", "s1") with { Predicate = Unknown });
        _rules.Ontologies = new OntologyRelations([HasStorey], [(HasStorey, true, Zone), (HasStorey, false, Storey)], [(Building, Zone)]);

        var engine = Engine();
        var withdrawn = Single(engine, Unrelation("s1", "b1"));
        var removed = Single(engine, Relation("b1", "s1", NodeStatus.Archived) with { Predicate = Unknown });

        Assert.Equal((DecisionOutcome.Accepted, DecisionOutcome.Accepted), (withdrawn.Outcome, removed.Outcome));
        Assert.False(_graph.Relation(new RelationKey("s1", HasStorey, "b1"))!.Exists);
        Assert.False(_graph.Relation(new RelationKey("b1", Unknown, "s1"))!.Exists);
    }

    /// <summary>Keeps the warnings logged.</summary>
    private sealed class WarningLog : ILogger
    {
        public List<string> Warnings { get; } = [];

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel == LogLevel.Warning)
                Warnings.Add(formatter(state, exception));
        }
    }
}
