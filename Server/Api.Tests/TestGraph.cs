// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Gaeco.EventRouter.Api.Routing;
using Gaeco.Graph.Contracts;

namespace Gaeco.EventRouter.Api.Tests;

/// <summary>
/// Use cases, classifications, sources and builders the tests share. The tests import it with
/// <c>using static</c> after the namespace: imported at the top of the file, <see cref="UseCase"/>
/// would be hidden by the namespace <c>Gaeco.UseCase</c>.
/// </summary>
internal static class TestGraph
{
    public static readonly Guid UseCase = Guid.Parse("6c0c63c4-3b5d-4b0a-9a39-2d6f7f2e1a01");
    public static readonly Guid OtherUseCase = Guid.Parse("9b7d1e24-6f2a-4d39-8a0e-1c3b5d7f9a02");
    public const string Building = "https://ibpdi.org/ontology/2.0/Building";
    public const string Storey = "https://ibpdi.org/ontology/2.0/Storey";
    public const string Secret = "https://ibpdi.org/ontology/2.0/Secret";
    public const string Name = "Name";
    public const string Hoehe = "Hoehe";
    public const string Baujahr = "Baujahr";
    public const string HasStorey = "https://w3id.org/bot#hasStorey";

    /// <summary>Effective sources: the module, or the module and a sub-source.</summary>
    public const string ExcelModule = "app-excelimport";
    public const string InstanceModule = "core-instance";
    public const string Excel = "app-excelimport/5d1c9a2e";
    public const string ExcelB = "app-excelimport/a07e44b1";
    public const string Instance = "core-instance";

    public static Dictionary<string, string?> Values(params (string Property, string? Value)[] values) =>
        values.ToDictionary(v => v.Property, v => v.Value);

    // The common fields are placeholders here; Stamp sets them per test.

    public static NodeUpserted Upsert(string id, string classification = Building, Dictionary<string, string?>? values = null, string? status = null) =>
        new() { UseCaseId = UseCase, NodeId = id, Classification = classification, Values = values, Status = status };

    public static NodeDeleted Delete(string id) => new() { UseCaseId = UseCase, NodeId = id };

    public static RelationUpserted Relation(string subject, string @object, string? status = null) =>
        new() { UseCaseId = UseCase, Subject = subject, Predicate = HasStorey, Object = @object, Status = status };

    public static RelationDeleted Unrelation(string subject, string @object) =>
        new() { UseCaseId = UseCase, Subject = subject, Predicate = HasStorey, Object = @object };

    public static BatchCompleted Completed(string batchId, string? mode = null) =>
        new() { UseCaseId = UseCase, BatchId = batchId, Mode = mode };

    /// <summary>The module of an effective source.</summary>
    public static string ModuleOf(string source) => source.Split('/')[0];

    /// <summary>The sub-source an event carries for an effective source; null for the module itself.</summary>
    public static string? SubOf(string source) => source.Contains('/') ? source[(source.IndexOf('/') + 1)..] : null;

    /// <summary>The event with its common fields; what the event already says about batch and BasedOn stays.</summary>
    public static InboxEvent Stamp(
        InboxEvent body, string source = Excel, long? basedOn = null, string? batchId = null, string? actor = null, Guid? useCase = null) =>
        body with
        {
            UseCaseId = useCase ?? UseCase,
            Source = SubOf(source),
            BasedOn = basedOn ?? body.BasedOn,
            BatchId = batchId ?? body.BatchId,
            Actor = actor ?? body.Actor,
        };

    public static string TypeOf(InboxEvent body) => GraphEventTypes.Of(body);

    /// <summary>A change, read from its JSON as the router reads the inbox of the source's module.</summary>
    public static GraphChange Change(
        InboxEvent body, string source = Excel, long? basedOn = null, string? batchId = null,
        string? actor = null, Guid? useCase = null, string? eventId = null)
    {
        var stamped = Stamp(body, source, basedOn, batchId, actor, useCase);
        Assert.True(GraphChange.TryParse(ModuleOf(source), TypeOf(stamped), eventId ?? Guid.NewGuid().ToString(), GraphJson.Serialize(stamped), out var change, out var error), error);
        return change;
    }

    /// <summary>The use cases, classifications, properties and access rights the tests run against.</summary>
    internal sealed class FixedRules : IGraphRules, IRulePreparer
    {
        public HashSet<Guid> UseCases { get; } = [UseCase, OtherUseCase];
        public HashSet<string> Defined { get; } = [Building, Storey, Secret];

        /// <summary>Use cases that may read and write every property of a classification.</summary>
        public HashSet<(Guid, string)> Released { get; } = [(UseCase, Building), (UseCase, Storey)];

        /// <summary>Rights per property, ahead of <see cref="Released"/>; write includes read.</summary>
        public Dictionary<(Guid UseCase, string Classification), (string[] Read, string[] Write)> Rights { get; } = [];

        public bool UseCaseExists(Guid useCaseId) => UseCases.Contains(useCaseId);
        public bool IsDefined(string classification) => Defined.Contains(classification);

        public UseCaseRights? RightsOf(Guid useCaseId, string classification)
        {
            if (!UseCases.Contains(useCaseId))
                return null;
            if (Rights.TryGetValue((useCaseId, classification), out var rights))
                return new UseCaseRights(rights.Read.Concat(rights.Write).ToHashSet(), rights.Write.ToHashSet());
            if (!Released.Contains((useCaseId, classification)))
                return null;
            var all = PropertiesOf(classification);
            return new UseCaseRights(all, all);
        }

        public IReadOnlyList<Reader> ReadersOf(string classification) =>
            UseCases.Order()
                .Select(useCase => RightsOf(useCase, classification) is { } rights ? new Reader(useCase, rights.Read) : null)
                .OfType<Reader>()
                .ToList();

        /// <summary>The relations the ontologies allow; every relation without.</summary>
        public OntologyRelations? Ontologies { get; set; }

        public string? RelationRefusal(string subject, string predicate, string @object) =>
            Ontologies?.Refusal(subject, predicate, @object);

        /// <summary>Runs once at the next <see cref="PrepareRightsAsync"/>, e.g. while a fan-out is planned.</summary>
        public Func<Task>? OnPrepareRights { get; set; }

        public Task PrepareRightsAsync(IReadOnlyCollection<string> classifications, CancellationToken cancellationToken)
        {
            var once = OnPrepareRights;
            OnPrepareRights = null;
            return once?.Invoke() ?? Task.CompletedTask;
        }

        public void Forget()
        {
        }

        /// <summary>More classifications with their properties, e.g. for a realistic graph.</summary>
        public Dictionary<string, HashSet<string>> MoreProperties { get; } = new(StringComparer.Ordinal);

        public IReadOnlySet<string> PropertiesOf(string classification) => MoreProperties.TryGetValue(classification, out var more) ? more : classification switch
        {
            Building => new HashSet<string> { Name, Hoehe, Baujahr },
            Storey => new HashSet<string> { Name },
            _ => new HashSet<string>(),
        };

        public Task PrepareAsync(IReadOnlyCollection<Guid> useCases, IReadOnlyCollection<string> classifications, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        /// <summary>False plays a projection that is behind or rebuilding.</summary>
        public bool Ready { get; set; } = true;

        public bool IsReady(out string waitingFor)
        {
            waitingFor = Ready ? string.Empty : "Waiting for the rules: guidelines (rebuilding)";
            return Ready;
        }

        /// <summary>The position in the rights topic the Access projection has caught up at.</summary>
        public long AccessPosition { get; set; }

        public bool AccessCaughtUpAt(long rightsPosition) => Ready && rightsPosition == AccessPosition;

        /// <summary>Fixed rules come from no projection.</summary>
        public RulesVersion? Version => null;
    }
}
