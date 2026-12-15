// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Diagnostics;
using System.Text.Json;
using Gaeco.EventRouter.Api.Data;
using Gaeco.EventRouter.Api.Graph;
using Gaeco.Graph.Contracts;
using Npgsql;

namespace Gaeco.EventRouter.Api.Routing;

public sealed partial class RouterProcessor
{
    /// <summary>The module of the decisions about changed access rights.</summary>
    public const string RightsModule = "core-access";

    /// <summary>Nodes read and sent at a time by a fan-out, and classifications compared at a time.</summary>
    internal int FanoutPage { get; set; } = 5000;

    private const int PlanChunk = 200;

    /// <summary>
    /// Brings the state topics to the access rights now, once every projection has caught up and the
    /// Access projection did so at the position saved with the marks (the catch-up rule: every
    /// transaction of the AccessService the marks come from is complete): a use case that
    /// may now read a classification gets the states of its nodes and their relations, one that may no
    /// longer read it tombstones, one whose readable properties changed the states again with what it
    /// may read now.
    /// </summary>
    /// <remarks>
    /// Changed classifications are marked in the projection's transaction (<see cref="RightsChangeHandler"/>).
    /// They are compared with what each topic holds (<see cref="PublishedRight"/>), and what differs is
    /// saved as a job (<see cref="FanoutJob"/>) before anything is sent. The job streams the nodes of a
    /// classification from the database a page at a time, nodes first, then relations, all in one Kafka
    /// transaction, so readers see the change of rights at once. After a restart the job is sent again
    /// from its start: the same states again. Once it is committed, the topics' published rights are
    /// updated in one database transaction. Marks that wait for the projections keep the step due.
    /// </remarks>
    public async Task ProcessRightsChangesAsync(CancellationToken cancellationToken)
    {
        if (!preparer.IsReady(out _))
        {
            due.Set(RouterSteps.RightsChanges);
            return;
        }
        await SendPendingAsync(cancellationToken);
        await using var connection = await database.OpenConnectionAsync(cancellationToken);
        while (true)
        {
            var job = await RightsFanout.OpenAsync(connection, cancellationToken);
            if (job is null)
            {
                if (await PlanFanoutAsync(connection, cancellationToken) is null)
                    return;
                job = await RightsFanout.OpenAsync(connection, cancellationToken);
            }
            await RunFanoutAsync(connection, job!, cancellationToken);
        }
    }

    /// <summary>Compares the marked classifications with what the topics hold; saves a job of the differences.</summary>
    private async Task<long?> PlanFanoutAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        var (marks, marked, rightsPosition) = await RightsFanout.MarksAsync(connection, cancellationToken);
        if (marks.Length == 0)
            return null;
        // Marks saved before the end of the topic may hold only part of a publication.
        if (!preparer.AccessCaughtUpAt(rightsPosition))
        {
            due.Set(RouterSteps.RightsChanges);
            return null;
        }
        var classifications = marked.Contains(RightsFanout.All)
            ? await RightsFanout.AllClassificationsAsync(connection, cancellationToken)
            : marked;

        // Planned a chunk of classifications at a time; the rights of a large guideline are many.
        var (transaction, job) = await RightsFanout.BeginPlanAsync(connection, clock.GetUtcNow(), cancellationToken);
        var planned = 0;
        foreach (var chunk in classifications.Chunk(PlanChunk))
        {
            var tasks = new List<FanoutTask>();
            await preparer.PrepareRightsAsync(chunk, cancellationToken);
            var published = await RightsFanout.PublishedAsync(connection, chunk, cancellationToken);
            foreach (var classification in chunk)
            {
                var readers = rules.ReadersOf(classification).ToDictionary(r => r.UseCase, r => r.Properties);
                var held = published.GetValueOrDefault(classification) ?? [];
                foreach (var useCase in readers.Keys.Union(held.Keys).Order())
                {
                    if (RightsFanout.Compare(held.GetValueOrDefault(useCase), readers.GetValueOrDefault(useCase)) is not { } change)
                        continue;
                    tasks.Add(new FanoutTask
                    {
                        UseCaseId = useCase,
                        Classification = classification,
                        Action = change.Action,
                        Properties = change.Properties?.ToList(),
                    });
                }
            }
            preparer.Forget();
            await RightsFanout.AddTasksAsync(connection, transaction, job, planned, tasks, SaveTimeoutSeconds, cancellationToken);
            planned += tasks.Count;
        }
        var id = await RightsFanout.EndPlanAsync(connection, transaction, job, planned, marks, cancellationToken);
        logger.LogInformation("Access rights changed on {Classifications} classifications: {Tasks} state topics and classifications to bring up to date{Job}.",
            classifications.Count, planned, id is null ? "" : $" (fan-out {id})");
        return id;
    }

    private async Task RunFanoutAsync(NpgsqlConnection connection, OpenFanout job, CancellationToken cancellationToken)
    {
        var watch = Stopwatch.StartNew();
        var causedBy = $"rights:{job.Id}";
        long sent = 0;
        // Rights on a classification without nodes only change what is recorded as published.
        var withNodes = await RightsFanout.WithNodesAsync(connection, job.Tasks.Select(t => t.Classification).Distinct().ToList(), cancellationToken);
        await using (var transaction = await sender.BeginAsync(cancellationToken))
        {
            foreach (var task in job.Tasks.Where(t => withNodes.Contains(t.Classification)))
                sent += await FanOutNodesAsync(connection, transaction, task, causedBy, cancellationToken);
            // A changed set of readable properties leaves the relations as they are.
            var relationTasks = job.Tasks.Where(t => t.Action != FanoutAction.Resend && withNodes.Contains(t.Classification)).ToList();
            var paged = relationTasks.GroupBy(t => t.UseCaseId).ToDictionary(
                g => g.Key, g => (IReadOnlySet<string>)g.Select(t => t.Classification).ToHashSet(StringComparer.Ordinal));
            foreach (var task in relationTasks)
                sent += await FanOutRelationsAsync(connection, transaction, task, paged[task.UseCaseId], causedBy, cancellationToken);
            await transaction.CommitAsync(cancellationToken);
        }
        await RightsFanout.FinishAsync(connection, job.Id, sent, clock.GetUtcNow(), SaveTimeoutSeconds, cancellationToken);
        preparer.Forget();

        var counts = job.Tasks.GroupBy(t => t.Action).ToDictionary(g => g.Key, g => g.Count());
        var summary = $"Access rights changed: {counts.GetValueOrDefault(FanoutAction.Send)} classifications to send, "
                      + $"{counts.GetValueOrDefault(FanoutAction.Resend)} to send again, {counts.GetValueOrDefault(FanoutAction.Remove)} to remove; {sent} messages.";
        activity.Record([new Decision(clock.GetUtcNow(), RightsModule, null, 0, "RightsChanged", causedBy, null, causedBy,
            DecisionOutcome.Accepted, summary, (int)Math.Min(int.MaxValue, sent),
            JsonSerializer.Serialize(job.Tasks.Take(50).Select(t => new { useCase = t.UseCaseId, classification = t.Classification, action = t.Action })))], []);
        logger.LogInformation("Fan-out {Job}: {Summary} In {Elapsed} ms.", job.Id, summary, watch.ElapsedMilliseconds);
        GiveBackMemory(sent);
    }

    /// <summary>The states of a classification's nodes for one use case, or their tombstones, a page at a time.</summary>
    private async Task<long> FanOutNodesAsync(
        NpgsqlConnection connection, IMessageTransaction transaction, FanoutTask task, string causedBy, CancellationToken cancellationToken)
    {
        long sent = 0;
        var reader = new Reader(task.UseCaseId, await RightsFanout.PropertiesAsync(connection, task, cancellationToken));
        string? cursor = null;
        while (true)
        {
            var ids = await RightsFanout.NodeIdsAsync(connection, task.Classification, cursor, FanoutPage, cancellationToken);
            List<OutgoingMessage> messages;
            if (task.Action == FanoutAction.Remove)
                messages = ids.Select(id => RouterMessages.Tombstone(task.UseCaseId, GraphKeys.Node(id), GraphEventTypes.NodeDeleted, causedBy)).ToList();
            else
            {
                var page = new GraphStore();
                await GraphPersistence.EnsureNodesAsync(connection, page, ids, cancellationToken);
                messages = ids.Select(page.Node).OfType<GraphNode>()
                    .Select(node => RouterMessages.NodeState(node, reader, causedBy, RouterMessages.EventRouterOrigin))
                    .ToList();
            }
            await transaction.SendAsync(messages, cancellationToken);
            activity.Record([], messages);
            sent += messages.Count;
            if (ids.Count < FanoutPage)
                return sent;
            cursor = ids[^1];
        }
    }

    /// <summary>
    /// The relations at a classification's nodes for one use case, a page of nodes at a time: their
    /// states where the use case may read both ends, or tombstones when it may no longer read this one.
    /// A relation between two of <paramref name="paged"/>, the classifications whose relations go to
    /// the use case in this job, goes out once.
    /// </summary>
    private async Task<long> FanOutRelationsAsync(
        NpgsqlConnection connection, IMessageTransaction transaction, FanoutTask task, IReadOnlySet<string> paged, string causedBy,
        CancellationToken cancellationToken)
    {
        long sent = 0;
        string? cursor = null;
        while (true)
        {
            var ids = await RightsFanout.NodeIdsAsync(connection, task.Classification, cursor, FanoutPage, cancellationToken);
            var page = new GraphStore();
            await GraphPersistence.LoadRelationsAtAsync(connection, page, ids, cancellationToken, existingOnly: true);
            var relations = await OncePerRelationAsync(connection, page, ids, paged, cancellationToken);
            List<OutgoingMessage> messages;
            if (task.Action == FanoutAction.Remove)
                messages = relations.Select(r => RouterMessages.Tombstone(task.UseCaseId, r.Key.Key, GraphEventTypes.RelationDeleted, causedBy)).ToList();
            else
            {
                await GraphPersistence.EnsureClassificationsAsync(connection, page, relations.SelectMany(r => new[] { r.Key.Subject, r.Key.Object }), cancellationToken);
                await preparer.PrepareRightsAsync(page.HeldClassifications().ToList(), cancellationToken);
                messages = relations
                    .Where(r => RouterMessages.RelationReaders(page, rules, r.Key).Contains(task.UseCaseId))
                    .Select(r => RouterMessages.RelationState(r, task.UseCaseId, causedBy, RouterMessages.EventRouterOrigin))
                    .ToList();
            }
            await transaction.SendAsync(messages, cancellationToken);
            activity.Record([], messages);
            sent += messages.Count;
            if (ids.Count < FanoutPage)
                return sent;
            cursor = ids[^1];
        }
    }
}
