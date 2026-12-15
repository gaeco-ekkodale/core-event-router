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
using Microsoft.EntityFrameworkCore;

namespace Gaeco.EventRouter.Api.Tests;

using static Gaeco.EventRouter.Api.Tests.TestGraph;

/// <summary>The steps of the routing loop are due at the start, when marked, and until they are taken.</summary>
public sealed class DueStepsTests
{
    [Fact]
    public void EveryStep_IsDueAtTheStart_AndNoLongerOnceTaken()
    {
        var due = new DueSteps();

        Assert.True(due.Take(RouterSteps.ReadyBatches));
        Assert.True(due.Take(RouterSteps.UseCaseDeletions));
        Assert.True(due.Take(RouterSteps.RightsChanges));

        Assert.False(due.Take(RouterSteps.ReadyBatches));
        Assert.False(due.IsDue(RouterSteps.All));
    }

    [Fact]
    public void AStepMarkedWhileItRuns_IsDueOnceMore()
    {
        var due = new DueSteps();
        Assert.True(due.Take(RouterSteps.RightsChanges));

        // A projection commits marks while the step reads.
        due.Set(RouterSteps.RightsChanges);

        Assert.True(due.Take(RouterSteps.RightsChanges));
        Assert.False(due.Take(RouterSteps.RightsChanges));
        Assert.True(due.IsDue(RouterSteps.ReadyBatches | RouterSteps.UseCaseDeletions));
    }

    [Fact]
    public async Task TheProjectionHandlers_MarkTheirSteps_OnceTheProjectionCaughtUp()
    {
        var due = new DueSteps();
        due.Take(RouterSteps.All);
        await using var db = new RouterDbContext(new DbContextOptionsBuilder<RouterDbContext>().UseNpgsql("Host=localhost:1").Options);

        await new UseCaseDeletionHandler(db, TimeProvider.System, due).OnCaughtUpAsync("usecases", TestContext.Current.CancellationToken);
        Assert.True(due.Take(RouterSteps.UseCaseDeletions));
        Assert.False(due.IsDue(RouterSteps.All));

        await new RightsChangeHandler(db, TimeProvider.System, due).OnCaughtUpAsync("rights", TestContext.Current.CancellationToken);
        Assert.True(due.Take(RouterSteps.RightsChanges));
        Assert.False(due.IsDue(RouterSteps.All));
    }
}

/// <summary>What the processor's steps mark as due: completed batches, and work they had to leave.</summary>
public sealed class DueStepsProcessorTests : PostgresTest
{
    private readonly GraphStore _graph = new();

    [Fact]
    public async Task ABatchCompleted_MakesTheReadyBatchesDue_AStagedEventOrASingleChangeDoesNot()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        Due.Take(RouterSteps.All);

        await processor.ProcessMessagesAsync([Message(Upsert("b1"), batchId: "r1"), Message(Upsert("b2"))], CancellationToken.None);
        Assert.False(Due.IsDue(RouterSteps.All));

        await processor.ProcessMessagesAsync([Message(Completed("r1"))], CancellationToken.None);
        Assert.True(Due.Take(RouterSteps.ReadyBatches));
        Assert.Single(await processor.ProcessReadyBatchesAsync(CancellationToken.None));
        Assert.False(Due.IsDue(RouterSteps.All));
    }

    [Fact]
    public async Task ReadyBatchesWaitingForTheRules_StayDue()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await processor.ProcessMessagesAsync([Message(Upsert("b1"), batchId: "r1"), Message(Completed("r1"))], CancellationToken.None);
        Due.Take(RouterSteps.All);

        Rules.Ready = false;
        Assert.Empty(await processor.ProcessReadyBatchesAsync(CancellationToken.None));
        Assert.True(Due.Take(RouterSteps.ReadyBatches));

        Rules.Ready = true;
        Assert.Single(await processor.ProcessReadyBatchesAsync(CancellationToken.None));
        Assert.False(Due.IsDue(RouterSteps.ReadyBatches));
    }

    [Fact]
    public async Task MarksWaitingForTheAccessProjection_StayDue()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await MarkRightsChangedAsync(Building);
        Due.Take(RouterSteps.All);

        // The projection saved more than its progress shows: it has not caught up at the marks.
        Rules.AccessPosition = 1;
        await processor.ProcessRightsChangesAsync(CancellationToken.None);
        Assert.True(Due.Take(RouterSteps.RightsChanges));
        Assert.Equal(1L, await Scalar<long>("SELECT count(*) FROM rights_change"));

        Rules.AccessPosition = 0;
        await processor.ProcessRightsChangesAsync(CancellationToken.None);
        Assert.False(Due.IsDue(RouterSteps.RightsChanges));
        Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM rights_change"));
    }

    [Fact]
    public async Task ALeftOverOfADeletedUseCase_KeepsTheDeletionsDue()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        var processor = Processor(_graph);
        await processor.ProcessUseCaseDeletionsAsync(CancellationToken.None);
        await using (var connection = await Database.OpenConnectionAsync(TestContext.Current.CancellationToken))
            await UseCaseDeletions.ReopenAsync(connection, [UseCase], DateTimeOffset.UtcNow, CancellationToken.None);
        Due.Take(RouterSteps.All);

        await processor.ProcessUseCaseDeletionsAsync(CancellationToken.None);
        Assert.Equal(UseCaseDeletionStatus.Done, await Scalar<string>("SELECT status FROM use_case_deletion"));
        Assert.False(Due.IsDue(RouterSteps.UseCaseDeletions));

        // A single change arrives through the deleted use case: the next deletion finds its source and deletes again.
        await processor.ProcessMessagesAsync([Message(Upsert("b1"))], CancellationToken.None);
        await using (var connection = await Database.OpenConnectionAsync(TestContext.Current.CancellationToken))
            await UseCaseDeletions.ReopenAsync(connection, [OtherUseCase], DateTimeOffset.UtcNow, CancellationToken.None);
        await processor.ProcessUseCaseDeletionsAsync(CancellationToken.None);
        Assert.True(Due.Take(RouterSteps.UseCaseDeletions));
        Assert.Equal(1L, await Scalar<long>($"SELECT count(*) FROM use_case_deletion WHERE status = '{UseCaseDeletionStatus.Pending}'"));
    }
}
