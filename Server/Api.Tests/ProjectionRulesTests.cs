// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Gaeco.EventRouter.Api.Data;
using Gaeco.EventRouter.Api.Graph;
using Gaeco.EventRouter.Api.Routing;
using Gaeco.EventRouter.Api.Batches;
using Gaeco.Access.Contracts;
using Gaeco.Access.Projection;
using Gaeco.Access.Projection.Testing;
using Gaeco.Guideline.Contracts;
using Gaeco.Guideline.Projection;
using Gaeco.Guideline.Projection.Testing;
using Gaeco.Ontology.Contracts;
using Gaeco.Ontology.Projection;
using Gaeco.Ontology.Projection.Testing;
using Gaeco.UseCase.Contracts;
using Gaeco.UseCase.Projection;
using Gaeco.UseCase.Projection.Testing;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;

namespace Gaeco.EventRouter.Api.Tests;

using static Gaeco.EventRouter.Api.Tests.TestGraph;

/// <summary>
/// The rules as the router reads them from the projections in its database: the rights per
/// classification for every use case, the user groups of a use case together; the marks the
/// projections leave; and what was read, kept only while the projections stay at their positions.
/// </summary>
public sealed class ProjectionRulesTests : PostgresTest
{
    private static readonly Guid Planners = Guid.Parse("0f3f9a51-0c35-4c1a-9a4b-2b1d8e7f6a01");
    private static readonly Guid Surveyors = Guid.Parse("0f3f9a51-0c35-4c1a-9a4b-2b1d8e7f6a02");

    private sealed class CaughtUp :
        IUseCaseProjectionProgress, IGuidelineProjectionProgress, IAccessProjectionProgress, IOntologyProjectionProgress
    {
        public AccessProjectionProgress Access { get; set; } = TestProgress.Access();

        UseCaseProjectionProgress IUseCaseProjectionProgress.Current => TestProgress.UseCases();
        GuidelineProjectionProgress IGuidelineProjectionProgress.Current => TestProgress.Guidelines();
        AccessProjectionProgress IAccessProjectionProgress.Current => Access;
        OntologyProjectionProgress IOntologyProjectionProgress.Current => TestProgress.Ontologies();

        public event EventHandler? Changed { add { } remove { } }
    }

    private ServiceProvider Services()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(TimeProvider.System);
        services.AddSingleton(Due);
        services.AddDbContext<RouterDbContext>(o => o.UseNpgsql(ConnectionString));
        services.AddUseCaseProjection<RouterDbContext>(o => (o.ConsumerGroup, o.BootstrapServers) = ("core-event-router.usecase", "localhost:1"));
        services.AddGuidelineProjection<RouterDbContext>(o => (o.ConsumerGroup, o.BootstrapServers) = ("core-event-router.guideline", "localhost:1"));
        services.AddAccessProjection<RouterDbContext>(o => (o.ConsumerGroup, o.BootstrapServers) = ("core-event-router.access", "localhost:1"));
        services.AddOntologyProjection<RouterDbContext>(o => (o.ConsumerGroup, o.BootstrapServers) = ("core-event-router.ontology", "localhost:1"));
        services.AddUseCaseProjectionHandler<RightsChangeHandler>();
        services.AddAccessProjectionHandler<RightsChangeHandler>();
        services.AddUseCaseProjector<RouterDbContext>();
        services.AddGuidelineProjector<RouterDbContext>();
        services.AddAccessProjector<RouterDbContext>();
        services.AddOntologyProjector<RouterDbContext>();
        return services.BuildServiceProvider();
    }

    private static ClassificationRightsUpserted Rights(Guid useCase, Guid group, params (string Property, string Right)[] properties) => new()
    {
        UseCaseId = useCase,
        UserGroupId = group,
        ClassificationIdentifier = Building,
        Properties = [.. properties.Select(p => new PropertyRightContent { PropertyIdentifier = p.Property, Right = p.Right })],
    };

    [Fact]
    public async Task TheRights_AreReadPerClassification_ForEveryUseCase_AndMarkedWhereTheProjectionChangedThem()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        await using var provider = Services();
        await using (var scope = provider.CreateAsyncScope())
        {
            var useCases = scope.ServiceProvider.GetRequiredService<IUseCaseProjector>();
            await useCases.ApplyAsync(new UseCaseUpserted { UseCaseId = UseCase, Name = "A" }, CancellationToken.None);
            var access = scope.ServiceProvider.GetRequiredService<IAccessProjector>();
            await access.ApplyAsync(Rights(UseCase, Planners, (Name, AccessRights.Read)), CancellationToken.None);
            await access.ApplyAsync(Rights(UseCase, Surveyors, (Hoehe, AccessRights.Write), (Name, AccessRights.Read)), CancellationToken.None);
            // B has rights, but the UseCase projection does not know it.
            await access.ApplyAsync(Rights(OtherUseCase, Planners, (Name, AccessRights.Write)), CancellationToken.None);
        }

        var progress = new CaughtUp();
        var rules = new ProjectionRules(provider.GetRequiredService<IServiceScopeFactory>(), progress, progress, progress, progress);
        Assert.True(rules.IsReady(out _));
        await rules.PrepareAsync([], [Building, Storey], CancellationToken.None);

        var reader = Assert.Single(rules.ReadersOf(Building));
        Assert.Equal(UseCase, reader.UseCase);
        Assert.Equal([Hoehe, Name], reader.Properties.Order(StringComparer.Ordinal));
        Assert.Equal([Hoehe], rules.RightsOf(UseCase, Building)!.Write);
        Assert.Null(rules.RightsOf(OtherUseCase, Building));
        Assert.Empty(rules.ReadersOf(Storey));
        Assert.Null(rules.RightsOf(UseCase, Storey));

        // Each change marked its classification in the projection's transaction; a new use case all.
        Assert.Equal(["*", Building], (await Scalar<string[]>("SELECT array_agg(DISTINCT classification) FROM rights_change")).Order());
    }

    [Fact]
    public void TheAccessProjection_IsCaughtUpAtAPosition_OnlyAtTheOneItReportsCaughtUpAt()
    {
        var progress = new CaughtUp { Access = TestProgress.Access(rightsPosition: 17) };
        var rules = new ProjectionRules(null!, progress, progress, progress, progress);
        Assert.True(rules.AccessCaughtUpAt(17));
        // Saved past the end while the progress still says caught up at 17.
        Assert.False(rules.AccessCaughtUpAt(20));

        progress.Access = TestProgress.Access(caughtUp: false, rightsPosition: 20);
        Assert.False(rules.AccessCaughtUpAt(20));
        progress.Access = TestProgress.Access(rebuilding: true, rightsPosition: 20);
        Assert.False(rules.AccessCaughtUpAt(20));
    }

    [Fact]
    public async Task ADeletedUseCase_IsGoneFromTheNextPreparation_ThoughTheProjectionsAppliedCountStaysTheSame()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        await using var provider = Services();
        await using (var scope = provider.CreateAsyncScope())
        {
            await scope.ServiceProvider.GetRequiredService<IUseCaseProjector>()
                .ApplyAsync(new UseCaseUpserted { UseCaseId = UseCase, Name = "A" }, CancellationToken.None);
            await scope.ServiceProvider.GetRequiredService<IAccessProjector>()
                .ApplyAsync(Rights(UseCase, Planners, (Name, AccessRights.Write)), CancellationToken.None);
        }
        // The applied count starts again with each batch: the same before and after the deletion.
        var progress = new CaughtUp();
        var rules = new ProjectionRules(provider.GetRequiredService<IServiceScopeFactory>(), progress, progress, progress, progress);
        await rules.PrepareAsync([UseCase], [Building], CancellationToken.None);
        Assert.True(rules.UseCaseExists(UseCase));
        Assert.Single(rules.ReadersOf(Building));

        await using (var scope = provider.CreateAsyncScope())
        {
            await scope.ServiceProvider.GetRequiredService<IUseCaseProjector>()
                .ApplyAsync(new UseCaseDeleted { UseCaseId = UseCase }, CancellationToken.None);
        }
        await rules.PrepareAsync([UseCase], [Building], CancellationToken.None);

        Assert.False(rules.UseCaseExists(UseCase));
        Assert.Empty(rules.ReadersOf(Building));
        Assert.Null(rules.RightsOf(UseCase, Building));
    }

    // ── guidelines and access rights that change ───────────────────────────────

    private static readonly Guid Guideline = Guid.Parse("4b1c0d2e-5f6a-4b7c-8d9e-0a1b2c3d4e5f");

    private static GuidelineUpserted Header() => new()
    {
        GuidelineId = Guideline,
        Name = "IBPDI",
        Domain = new GuidelineElement { Identifier = "ibpdi", Version = "2.0" },
    };

    private static ClassificationUpserted Classification(string identifier, params string[] properties) => new()
    {
        GuidelineId = Guideline,
        Classification = new ClassificationContent
        {
            Identifier = identifier,
            Properties = [.. properties.Select(p => new ClassificationPropertyContent { Identifier = p, Property = new PropertyContent { Identifier = p } })],
        },
    };

    /// <summary>
    /// Applies the events as the consumers do: each projection that applied something moves its
    /// checkpoint in the same batch. The applied counts stay the same.
    /// </summary>
    private async Task ProjectAsync(ServiceProvider provider, params object[] events)
    {
        await using var scope = provider.CreateAsyncScope();
        var services = scope.ServiceProvider;
        var moved = new HashSet<string>();
        foreach (var projected in events)
        {
            switch (projected)
            {
                case UseCaseEvent useCase:
                    await services.GetRequiredService<IUseCaseProjector>().ApplyAsync(useCase, CancellationToken.None);
                    break;
                case GuidelineEvent guideline:
                    await services.GetRequiredService<IGuidelineProjector>().ApplyAsync(guideline, CancellationToken.None);
                    moved.Add("guideline");
                    break;
                case ClassificationRightsUpserted rights:
                    await services.GetRequiredService<IAccessProjector>().ApplyAsync(rights, CancellationToken.None);
                    moved.Add("access");
                    break;
                case OntologyEvent ontology:
                    await services.GetRequiredService<IOntologyProjector>().ApplyAsync(ontology, CancellationToken.None);
                    moved.Add("ontology");
                    break;
                default:
                    throw new ArgumentException($"No projection for {projected.GetType().Name}.");
            }
        }
        foreach (var projection in moved)
        {
            await using var command = Database.CreateCommand($"""
                INSERT INTO {projection}_checkpoint (topic, "partition", next_offset, topic_id, generation, rebuilding, consumer_group, updated_at)
                VALUES ('{projection}-topic', 0, 1, '{projection}-topic-id', 1, false, 'core-event-router.{projection}', now())
                ON CONFLICT (topic, "partition")
                DO UPDATE SET next_offset = {projection}_checkpoint.next_offset + 1, updated_at = now()
                """);
            await command.ExecuteNonQueryAsync();
        }
    }

    /// <summary>Use case A, a guideline defining buildings with Name and Hoehe, and A may write both.</summary>
    private Task SeedRulesAsync(ServiceProvider provider) => ProjectAsync(provider,
        new UseCaseUpserted { UseCaseId = UseCase, Name = "A" },
        Header(),
        Classification(Building, Name, Hoehe),
        Rights(UseCase, Planners, (Name, AccessRights.Write), (Hoehe, AccessRights.Write)));

    [Fact]
    public async Task GuidelinesAndRights_AreKeptWhileTheProjectionsStay_AndReadAgainOnceTheyMoved_ThoughTheAppliedCountsStayTheSame()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        await using var provider = Services();
        await SeedRulesAsync(provider);
        var progress = new CaughtUp();
        var rules = new ProjectionRules(provider.GetRequiredService<IServiceScopeFactory>(), progress, progress, progress, progress);
        await rules.PrepareAsync([UseCase], [Building], CancellationToken.None);
        Assert.True(rules.IsDefined(Building));
        Assert.Equal([Hoehe, Name], rules.PropertiesOf(Building).Order(StringComparer.Ordinal));
        Assert.Equal([Hoehe, Name], rules.RightsOf(UseCase, Building)!.Write.Order(StringComparer.Ordinal));
        var first = rules.Version;

        await rules.PrepareAsync([UseCase], [Building], CancellationToken.None);
        Assert.Equal(first, rules.Version);

        // The guideline drops Hoehe, and A may only read it now; the routing loop did not forget the rights.
        await ProjectAsync(provider, Classification(Building, Name), Rights(UseCase, Planners, (Name, AccessRights.Write), (Hoehe, AccessRights.Read)));
        await rules.PrepareAsync([UseCase], [Building], CancellationToken.None);
        Assert.NotEqual(first!.Guidelines, rules.Version!.Guidelines);
        Assert.NotEqual(first.Access, rules.Version.Access);
        Assert.Equal([Name], rules.PropertiesOf(Building));
        Assert.Equal([Name], rules.RightsOf(UseCase, Building)!.Write);

        await ProjectAsync(provider, new GuidelineDeleted { GuidelineId = Guideline },
            new ClassificationDeleted { GuidelineId = Guideline, ClassificationIdentifier = Building });
        await rules.PrepareAsync([UseCase], [Building], CancellationToken.None);
        Assert.False(rules.IsDefined(Building));
        Assert.Empty(rules.PropertiesOf(Building));
    }

    [Fact]
    public async Task TheRelationsTheOntologiesAllow_AreKeptWhileTheProjectionStays_AndReadAgainOnceItMoved()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        const string Zone = "https://w3id.org/bot#Zone";
        var ontology = Guid.Parse("0f3f9a51-0c35-4c1a-9a4b-2b1d8e7f6a10");
        OntologyUpserted Ontology(string range) => new()
        {
            OntologyId = ontology,
            Name = "BOT",
            Classes = [new OntologyClassContent { Uri = Building, SubClassOf = [Zone] }],
            Predicates = [new OntologyPredicateContent { Uri = HasStorey }],
            Relations = [new OntologyRelationContent { Subjects = [Zone], PredicateUri = HasStorey, Objects = [range] }],
        };
        await using var provider = Services();
        await ProjectAsync(provider, Ontology(Storey));

        var progress = new CaughtUp();
        var rules = new ProjectionRules(provider.GetRequiredService<IServiceScopeFactory>(), progress, progress, progress, progress);
        await rules.PrepareAsync([], [], CancellationToken.None);
        Assert.Null(rules.RelationRefusal(Building, HasStorey, Storey));
        Assert.NotNull(rules.RelationRefusal(Building, HasStorey, Building));
        var first = rules.Version;

        await rules.PrepareAsync([], [], CancellationToken.None);
        Assert.Equal(first, rules.Version);

        await ProjectAsync(provider, Ontology(Zone));
        await rules.PrepareAsync([], [], CancellationToken.None);

        Assert.NotEqual(first!.Ontologies, rules.Version!.Ontologies);
        Assert.Null(rules.RelationRefusal(Building, HasStorey, Building));
    }

    [Fact]
    public async Task ARebuildBackAtTheSamePosition_OfTheSameTopic_IsReadAgain()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        await using var provider = Services();
        await SeedRulesAsync(provider);
        var progress = new CaughtUp();
        var rules = new ProjectionRules(provider.GetRequiredService<IServiceScopeFactory>(), progress, progress, progress, progress);
        await rules.PrepareAsync([UseCase], [Building], CancellationToken.None);
        Assert.Equal([Hoehe, Name], rules.PropertiesOf(Building).Order(StringComparer.Ordinal));
        Assert.Equal([Hoehe, Name], rules.RightsOf(UseCase, Building)!.Write.Order(StringComparer.Ordinal));

        // Both topics are read anew under the same topic id (e.g. a position the topic no longer
        // held) and end at the offsets saved before, with other content.
        await using (var scope = provider.CreateAsyncScope())
        {
            await scope.ServiceProvider.GetRequiredService<IGuidelineProjector>().ApplyAsync(Classification(Building, Name), CancellationToken.None);
            await scope.ServiceProvider.GetRequiredService<IAccessProjector>()
                .ApplyAsync(Rights(UseCase, Planners, (Name, AccessRights.Write), (Hoehe, AccessRights.Read)), CancellationToken.None);
        }
        await using (var command = Database.CreateCommand(
            "UPDATE guideline_checkpoint SET generation = generation + 1; UPDATE access_checkpoint SET generation = generation + 1"))
            await command.ExecuteNonQueryAsync();

        await rules.PrepareAsync([UseCase], [Building], CancellationToken.None);
        Assert.Equal([Name], rules.PropertiesOf(Building));
        Assert.Equal([Name], rules.RightsOf(UseCase, Building)!.Write);
    }

    /// <summary>Runs a step once, right after the next read of the rights: after a run's last read of the rules, before its decision.</summary>
    private sealed class AfterLastRead(ProjectionRules rules) : IRulePreparer
    {
        public Func<Task>? Then { get; set; }
        public RulesVersion? Version => rules.Version;

        public Task PrepareAsync(IReadOnlyCollection<Guid> useCases, IReadOnlyCollection<string> classifications, CancellationToken cancellationToken) =>
            rules.PrepareAsync(useCases, classifications, cancellationToken);

        public async Task PrepareRightsAsync(IReadOnlyCollection<string> classifications, CancellationToken cancellationToken)
        {
            await rules.PrepareRightsAsync(classifications, cancellationToken);
            if (Then is { } then)
            {
                Then = null;
                await then();
            }
        }

        public void Forget() => rules.Forget();
        public bool IsReady(out string waitingFor) => rules.IsReady(out waitingFor);
        public bool AccessCaughtUpAt(long rightsPosition) => rules.AccessCaughtUpAt(rightsPosition);
    }

    /// <summary>
    /// The router on the projections: the rules are read once by a single change of A, then a run of A
    /// is staged that writes Hoehe of b1.
    /// </summary>
    private async Task<(RouterProcessor Processor, AfterLastRead Preparer)> StageAsync(ServiceProvider provider)
    {
        await SeedRulesAsync(provider);
        var progress = new CaughtUp();
        var rules = new ProjectionRules(provider.GetRequiredService<IServiceScopeFactory>(), progress, progress, progress, progress);
        var preparer = new AfterLastRead(rules);
        var processor = new RouterProcessor(Database, new GraphStore(), rules, preparer, Sender, new TestAssignments(), Activity, Due,
            Microsoft.Extensions.Options.Options.Create(Options), TimeProvider.System, NullLogger<RouterProcessor>.Instance);
        await processor.ResetGraphAsync(CancellationToken.None);
        await processor.ProcessMessagesAsync([Message(Upsert("b0", values: Values((Hoehe, "3"))))], CancellationToken.None);
        Assert.Equal(1L, await Scalar<long>("SELECT count(*) FROM node WHERE id = 'b0'"));
        await processor.ProcessMessagesAsync(
            [Message(Upsert("b1", values: Values((Hoehe, "7"))), batchId: "r1"), Message(Completed("r1"))], CancellationToken.None);
        Sender.Sent.Clear();
        return (processor, preparer);
    }

    private async Task AssertRejectedAsync(RouterProcessor processor, string reason)
    {
        var result = Assert.Single(await processor.ProcessReadyBatchesAsync(CancellationToken.None));
        Assert.Equal(BatchStatus.Rejected, result.BatchStatus);
        Assert.StartsWith(reason, Assert.Single(result.Reasons));
        Assert.Equal(BatchStatus.Rejected, await Scalar<string>("SELECT status FROM batch WHERE batch_id = 'r1'"));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM node WHERE id = 'b1'"));
    }

    [Fact]
    public async Task AGuidelineDeletedBetweenStagingAndDecision_RejectsTheRun_ThoughTheAppliedCountStaysTheSame()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        await using var provider = Services();
        var (processor, _) = await StageAsync(provider);

        await ProjectAsync(provider, new GuidelineDeleted { GuidelineId = Guideline },
            new ClassificationDeleted { GuidelineId = Guideline, ClassificationIdentifier = Building });

        await AssertRejectedAsync(processor, $"No guideline defines {Building}");
    }

    [Fact]
    public async Task AGuidelineChangedBetweenStagingAndDecision_RejectsTheRun_ThoughTheAppliedCountStaysTheSame()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        await using var provider = Services();
        var (processor, _) = await StageAsync(provider);

        await ProjectAsync(provider, Classification(Building, Name));

        await AssertRejectedAsync(processor, $"{Building} has no property {Hoehe}");
    }

    [Fact]
    public async Task ARightChangedBetweenStagingAndDecision_RejectsTheRun_ThoughTheAppliedCountStaysTheSame()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        await using var provider = Services();
        var (processor, _) = await StageAsync(provider);

        await ProjectAsync(provider, Rights(UseCase, Planners, (Name, AccessRights.Write), (Hoehe, AccessRights.Read)));

        await AssertRejectedAsync(processor, $"Use case {UseCase} may not write {Hoehe} of {Building}");
    }

    [Fact]
    public async Task AGuidelineDeletedAfterTheRunWasChecked_BeforeItsDecision_LeavesItStaging_AndTheNextCheckRejectsIt()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        await using var provider = Services();
        var (processor, preparer) = await StageAsync(provider);
        preparer.Then = () => ProjectAsync(provider, new GuidelineDeleted { GuidelineId = Guideline },
            new ClassificationDeleted { GuidelineId = Guideline, ClassificationIdentifier = Building });

        Assert.Empty(await processor.ProcessReadyBatchesAsync(CancellationToken.None));
        Assert.Null(preparer.Then);
        Assert.Equal(BatchStatus.Staging, await Scalar<string>("SELECT status FROM batch WHERE batch_id = 'r1'"));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM node WHERE id = 'b1'"));
        Assert.Empty(Sender.Sent);

        await AssertRejectedAsync(processor, $"No guideline defines {Building}");
    }

    [Fact]
    public async Task ARightChangedAfterTheRunWasChecked_WhichItStillHas_AppliesTheRunOnTheNextCheck()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        await using var provider = Services();
        var (processor, preparer) = await StageAsync(provider);
        // Another group of A gets a right: the access projection moved, the run may still write Hoehe.
        preparer.Then = () => ProjectAsync(provider, Rights(UseCase, Surveyors, (Name, AccessRights.Read)));

        Assert.Empty(await processor.ProcessReadyBatchesAsync(CancellationToken.None));
        Assert.Equal(BatchStatus.Staging, await Scalar<string>("SELECT status FROM batch WHERE batch_id = 'r1'"));

        var result = Assert.Single(await processor.ProcessReadyBatchesAsync(CancellationToken.None));
        Assert.Equal(BatchStatus.Applied, result.BatchStatus);
        Assert.Equal(BatchStatus.Applied, await Scalar<string>("SELECT status FROM batch WHERE batch_id = 'r1'"));
        Assert.Equal(1L, await Scalar<long>("SELECT count(*) FROM node WHERE id = 'b1'"));
    }
}
