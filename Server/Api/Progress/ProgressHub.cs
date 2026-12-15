// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Text.Json;
using System.Threading.Channels;
using Gaeco.EventRouter.Api.Routing;
using Gaeco.Access.Projection;
using Gaeco.Guideline.Projection;
using Gaeco.Ontology.Projection;
using Gaeco.UseCase.Projection;
using Microsoft.AspNetCore.SignalR;

namespace Gaeco.EventRouter.Api.Progress;

/// <summary>
/// How far one projection of the router is behind its topic, in the shape every gaeco service sends
/// over its progress hub.
/// </summary>
/// <param name="Source"><c>guidelines</c>, <c>accessRights</c> or <c>useCases</c>.</param>
/// <param name="Pending">Events not applied yet; 0 when caught up.</param>
/// <param name="Applied">The projection's read positions as saved with its data, summed over its topics; it changes whenever the projection applied something.</param>
/// <param name="SubjectId">Always <c>null</c>.</param>
/// <param name="Retrying">Always false: a projection that fails restarts and reports <paramref name="Pending"/>.</param>
/// <param name="Rereading">True while the projection rebuilds from its topic; the router waits for it.</param>
/// <param name="Unconfirmed">Always 0: a rebuild swaps in what the topic holds.</param>
/// <param name="BatchOpen">Always false: the projections read whole transactions, the catch-up rule says when.</param>
/// <param name="BatchEvents">Always 0.</param>
public sealed record ConsumptionProgressDto(
    string Source, long Pending, long Applied, string? SubjectId, bool Retrying, bool Rereading = false, long Unconfirmed = 0,
    bool BatchOpen = false, long BatchEvents = 0);

/// <summary>A batch on its way through the router.</summary>
/// <param name="Step">
/// <c>staging</c>, <c>checking</c>, <c>applying</c> (again, after a restart), <c>sending</c>,
/// <c>saving</c>, <c>applied</c>, <c>rejected</c> or <c>failed</c>.
/// </param>
/// <param name="Done">Events staged or checked, or messages sent, depending on the step.</param>
/// <param name="Total">What <paramref name="Done"/> counts towards, if known.</param>
public sealed record BatchProgressDto(string Module, string BatchId, Guid UseCase, string Step, long Done, long? Total);

/// <summary>What the progress hub sends.</summary>
/// <param name="Phase">The phase of the routing loop, e.g. <c>Routing</c> or <c>WaitingForProjections</c>.</param>
/// <param name="Retrying">True while a step failed and the loop tries again.</param>
/// <param name="Streams">The router's projections.</param>
/// <param name="Batches">The batches being staged, checked, sent or saved, and those that just ended.</param>
/// <param name="Deletion">The deleted use case being removed, if any.</param>
public sealed record RouterProgressDto(
    string Phase, bool Retrying, IReadOnlyList<ConsumptionProgressDto> Streams, IReadOnlyList<BatchProgressDto> Batches,
    UseCaseDeletionProgress? Deletion);

/// <summary>The progress of the router, from its projections, its loop and <see cref="RouterProgress"/>.</summary>
public sealed class ProgressSnapshot(
    RouterActivity activity,
    IGuidelineProjectionProgress guidelines,
    IAccessProjectionProgress access,
    IUseCaseProjectionProgress useCases,
    IOntologyProjectionProgress ontologies)
{
    /// <summary>
    /// Raised after the loop's phase, a batch, the deletion or the progress of a projection changed, on
    /// the thread that changed it: a handler returns at once and does not throw.
    /// </summary>
    public event EventHandler? Changed
    {
        add
        {
            activity.Changed += value;
            activity.Progress.Changed += value;
            guidelines.Changed += value;
            ontologies.Changed += value;
            access.Changed += value;
            useCases.Changed += value;
        }
        remove
        {
            activity.Changed -= value;
            activity.Progress.Changed -= value;
            guidelines.Changed -= value;
            ontologies.Changed -= value;
            access.Changed -= value;
            useCases.Changed -= value;
        }
    }

    public RouterProgressDto Current()
    {
        var guideline = guidelines.Current;
        var ontology = ontologies.Current;
        var rights = access.Current;
        var useCase = useCases.Current;
        var (batches, deletion) = activity.Progress.Snapshot();
        return new RouterProgressDto(
            activity.Phase.ToString(),
            activity.Phase == RouterPhase.Retrying,
            [
                new("guidelines", guideline.Pending, guideline.Topics.Values.Sum(t => t.Position), null, false, guideline.Rebuilding),
                new("accessRights", rights.Pending, rights.Topics.Values.Sum(t => t.Position), null, false, rights.Rebuilding),
                new("useCases", useCase.Pending, useCase.Topics.Values.Sum(t => t.Position), null, false, useCase.Rebuilding),
                new("ontologies", ontology.Pending, ontology.Topics.Values.Sum(t => t.Position), null, false, ontology.Rebuilding),
            ],
            batches.Select(batch => new BatchProgressDto(batch.Module, batch.BatchId, batch.UseCase, JsonNamingPolicy.CamelCase.ConvertName(batch.Step.ToString()), batch.Done, batch.Total)).ToList(),
            deletion);
    }
}

/// <summary>
/// Tells the debug UI what the router works on: its projections, the batches on their way through and the
/// deleted use case being removed.
/// </summary>
/// <remarks>
/// Unauthenticated like the progress hubs of the other services: it carries counts, steps and the IDs
/// of batches and use cases, no names, bodies or reasons. Those come from the debug API, which needs the
/// admin role.
/// </remarks>
public sealed class ProgressHub(ProgressSnapshot progress) : Hub
{
    /// <summary>Client method invoked with the <see cref="RouterProgressDto"/>.</summary>
    public const string ProgressChangedEvent = "ProgressChanged";

    /// <summary>Sends the current state to a new client, which otherwise waits for the next change.</summary>
    public override async Task OnConnectedAsync()
    {
        await Clients.Caller.SendAsync(ProgressChangedEvent, progress.Current());
        await base.OnConnectedAsync();
    }
}

/// <summary>
/// Sends the progress to all clients when it changed (<see cref="ProgressSnapshot.Changed"/>), at most
/// once per <see cref="Interval"/>, so that a batch of 200,000 events costs the clients a few messages.
/// </summary>
/// <remarks>
/// A change only wakes the worker. After a message the worker waits the interval and then sends the
/// latest state if anything changed meanwhile.
/// </remarks>
public sealed class ProgressBroadcastWorker(
    ProgressSnapshot progress,
    IHubContext<ProgressHub> hub,
    ILogger<ProgressBroadcastWorker> logger) : BackgroundService
{
    /// <summary>The shortest time between two messages.</summary>
    public static readonly TimeSpan Interval = TimeSpan.FromMilliseconds(500);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // One pending wake-up is enough: the worker sends the latest state.
        var changed = Channel.CreateBounded<bool>(new BoundedChannelOptions(1) { FullMode = BoundedChannelFullMode.DropWrite, SingleReader = true });
        void OnChanged(object? sender, EventArgs e) => changed.Writer.TryWrite(true);

        var sent = JsonSerializer.Serialize(progress.Current());
        progress.Changed += OnChanged;
        try
        {
            while (true)
            {
                await changed.Reader.ReadAsync(stoppingToken);
                var current = progress.Current();
                // Compared as JSON: the records hold lists, which compare by reference.
                var json = JsonSerializer.Serialize(current);
                if (json == sent)
                    continue;
                try
                {
                    await hub.Clients.All.SendAsync(ProgressHub.ProgressChangedEvent, current, stoppingToken);
                    sent = json;
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    // Sent with the next change, as the state still differs.
                    logger.LogError(ex, "Sending the router's progress failed.");
                }
                await Task.Delay(Interval, stoppingToken);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Shutdown.
        }
        finally
        {
            progress.Changed -= OnChanged;
        }
    }
}
