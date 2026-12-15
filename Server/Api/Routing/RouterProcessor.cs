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
using System.Runtime.ExceptionServices;
using System.Text;
using System.Text.Json;
using Gaeco.EventRouter.Api.Batches;
using Gaeco.EventRouter.Api.Graph;
using Gaeco.EventRouter.Api.Options;
using Gaeco.Graph.Contracts;
using Microsoft.Extensions.Options;
using Npgsql;

namespace Gaeco.EventRouter.Api.Routing;

/// <summary>Sends the router's messages to the state topics, in Kafka transactions.</summary>
public interface IMessageSender
{
    /// <summary>
    /// Readies the sender before its first transaction. The state producer initializes its
    /// transactions, which aborts a transaction a former instance left open: until then,
    /// <c>read_committed</c> readers cannot read past it. Nothing by default.
    /// </summary>
    Task InitializeAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    /// <summary>Sends the messages in one transaction and returns once it is committed. Nothing for no messages.</summary>
    async Task SendAsync(IReadOnlyList<OutgoingMessage> messages, CancellationToken cancellationToken)
    {
        if (messages.Count == 0)
            return;
        await using var transaction = await BeginAsync(cancellationToken);
        await transaction.SendAsync(messages, cancellationToken);
        await transaction.CommitAsync(cancellationToken);
    }

    /// <summary>
    /// Starts a transaction that may span several sends, e.g. a fan-out read a page at a time. One is
    /// open at a time; disposing it uncommitted aborts it, and readers never see what it sent.
    /// </summary>
    Task<IMessageTransaction> BeginAsync(CancellationToken cancellationToken);

    /// <summary>Deletes a topic the router writes; a missing topic is no error.</summary>
    Task DeleteTopicAsync(string topic, CancellationToken cancellationToken);
}

/// <summary>An open transaction of the state producer (<see cref="IMessageSender.BeginAsync"/>).</summary>
public interface IMessageTransaction : IAsyncDisposable
{
    /// <summary>Sends the messages in order, as part of the transaction.</summary>
    Task SendAsync(IReadOnlyList<OutgoingMessage> messages, CancellationToken cancellationToken);

    /// <summary>Commits everything sent: readers with <c>read_committed</c> see all of it at once.</summary>
    Task CommitAsync(CancellationToken cancellationToken);
}

/// <summary>When the steps of a batch were done, in milliseconds from its start; sending and saving overlap.</summary>
internal sealed record BatchTimings(long AppliedMs, long SentMs, long SavedMs);

/// <summary>What the inbox messages read at once came to: their single changes, by event id.</summary>
public sealed record ReadResult(IReadOnlyDictionary<string, UnitResult> Results, int Staged);

/// <summary>
/// Processes what arrives in the inboxes against the graph and the database: stages the events of
/// batches, applies single changes at once, and applies or rejects a batch once its
/// <c>BatchCompleted</c> has arrived.
/// </summary>
/// <remarks>
/// <para>
/// The inbox messages read at once (staged events, completions, single changes, inbox positions) are
/// saved in one transaction together with their outbox rows; the outbox is sent afterwards and its
/// rows deleted. If sending fails, the rows stay and are sent before anything new, so a reader never
/// sees an older state after a newer one.
/// </para>
/// <para>
/// A batch is sent before it is saved: its staged events are the durable record. Once it is applied in
/// memory, its row turns <see cref="BatchStatus.Sending"/> with the time it was applied at and the next
/// conflict id, its states and <c>BatchApplied</c> go out in one Kafka transaction, and meanwhile its
/// graph is written in one database transaction. The Kafka transaction commits once the graph is
/// written, the database transaction, as <see cref="BatchStatus.Applied"/>, once the Kafka transaction
/// is committed. A batch still sending after a crash is applied again from its staging onto the saved
/// graph, without checking the rules again, with the same time and conflict ids, and sent again: the
/// same versions with the same values. One that keeps failing with an error that comes again is
/// rejected after <see cref="SendAttempts"/> attempts.
/// </para>
/// <para>
/// The caller is the routing loop, the graph's only writer. A step loads the nodes, relations and
/// conflicts it reads from the database and forgets them once it is saved, so between steps the
/// router holds nothing of the graph. The graph in memory runs ahead of the database from the moment
/// a step changes it until its transaction commits. If the step fails in between, the next step
/// forgets it first; the database still holds the state before the failed step. The loop also does
/// so when it recovers.
/// </para>
/// </remarks>
public sealed partial class RouterProcessor(
    NpgsqlDataSource database,
    GraphStore graph,
    IGraphRules rules,
    IRulePreparer preparer,
    IMessageSender sender,
    IUseCaseAssignment assignments,
    RouterActivity activity,
    DueSteps due,
    IOptions<RouterOptions> options,
    TimeProvider clock,
    ILogger<RouterProcessor> logger)
{
    /// <summary>
    /// The module of what the debug API sends. Only admins of the router reach it, so its changes need no use case
    /// assignment; an inbox of this name is not read.
    /// </summary>
    public const string DebugModule = "debug";

    /// <summary>The actor of what the debug UI sends without one.</summary>
    public const string DebugActor = "debug-ui";

    /// <summary>
    /// The module and source of a conflict decided in the router UI, and the origin of its states: the
    /// decision is a change of the router.
    /// </summary>
    public const string DecisionModule = RouterMessages.EventRouterOrigin;
    public const string DecisionSource = RouterMessages.EventRouterOrigin;

    /// <summary>The event type of a conflict decision, in the decisions and the batch list of the router UI.</summary>
    public const string DecisionEventType = "Resolve";

    private const int MaxBodyInDecision = 4096;

    /// <summary>The most skipped inbox messages one read logs one by one; the rest go into one line.</summary>
    private const int SkippedLogLimit = 10;

    /// <summary>Stands in for the <c>ce_id</c> of a staged event that had none; applying the batch rejects it.</summary>
    private const string MissingId = "\u0001missing:";

    /// <summary>
    /// Stands in for the <c>ce_id</c> of a staged event the router refused to read (<see cref="ParsedMessage.Refused"/>);
    /// its body is the reason, and applying the batch rejects it.
    /// </summary>
    private const string RefusedId = "\u0001refused:";

    /// <summary>
    /// The nodes and relations a batch copies for a rollback. A larger batch drops its copies; if it is
    /// rejected, the step forgets the graph in memory; the database holds it as before the batch.
    /// </summary>
    internal int BatchCopyLimit { get; set; } = 10_000;

    /// <summary>Events and changed elements from which a batch counts as large (<see cref="GiveBackMemory"/>).</summary>
    private const int LargeBatch = 10_000;

    private readonly ChangeEngine _engine = new(graph, rules, clock, new RelationCheck(options.Value.RelationCheck, logger));
    private bool _outboxPending = true;
    private bool _sendingPending = true;

    // The graph in memory may hold changes the database does not: a step failed before its commit.
    private bool _graphAhead;

    // How long the last batch read the graph from the database, for its log line.
    private long _readingMs;

    /// <summary>
    /// Forgets the graph in memory and continues the conflict ids from the database. Each step loads
    /// what it reads and forgets it once it is saved (<see cref="Evict"/>).
    /// </summary>
    public async Task ResetGraphAsync(CancellationToken cancellationToken)
    {
        await using var connection = await database.OpenConnectionAsync(cancellationToken);
        using (graph.Write())
        {
            graph.Clear();
            await GraphPersistence.ContinueConflictIdsAsync(connection, graph, cancellationToken);
        }
        _graphAhead = false;
        _outboxPending = true;
        _sendingPending = true;
        logger.LogInformation("The graph is read from the database as needed; conflict ids go on from {Next}.", graph.ConflictSeed);
    }

    /// <summary>Forgets what a step changed in memory if it failed before saving it.</summary>
    private async Task EnsureGraphSavedAsync(CancellationToken cancellationToken)
    {
        if (!_graphAhead)
            return;
        logger.LogWarning("A step failed before it was saved; forgetting what it changed in memory.");
        await ResetGraphAsync(cancellationToken);
    }

    /// <summary>Forgets what the saved step read and changed: between steps the database holds the graph.</summary>
    private void Evict()
    {
        using (graph.Write())
            graph.Evict();
        preparer.Forget();
    }

    /// <summary>
    /// Loads what the changes read: their nodes (a relation's subject), their relations, the conflicts
    /// they resolve, <paramref name="moreNodes"/>, and what deleting a node reads where withdrawing it
    /// may delete it: where every source that knows it withdraws it.
    /// </summary>
    private async Task EnsureAsync(
        NpgsqlConnection connection, IReadOnlyCollection<GraphChange> changes, IEnumerable<string?> moreNodes, CancellationToken cancellationToken)
    {
        foreach (var resolves in changes.Select(c => c.Resolves).OfType<string>().Distinct(StringComparer.Ordinal))
            await GraphPersistence.EnsureConflictAsync(connection, graph, resolves, cancellationToken);
        await GraphPersistence.EnsureNodesAsync(connection, graph,
            changes.Select(c => c.NodeId).Concat(moreNodes.OfType<string>()), cancellationToken);
        await GraphPersistence.EnsureDeletionAsync(connection, graph,
            changes.Where(c => c.Kind == ChangeKind.Withdraw)
                .GroupBy(c => c.NodeId, StringComparer.Ordinal)
                .Where(g => graph.Node(g.Key) is not { } node || node.Existence.Keys.All(s => g.Any(c => c.Source == s)))
                .Select(g => g.Key)
                .ToList(),
            cancellationToken);
        await GraphPersistence.EnsureRelationsAsync(connection, graph,
            changes.Where(c => c.Relation is not null).Select(c => c.Relation!.Value), cancellationToken);
        // Who may read a relation, and whether its sender may, depends on the classification of its object.
        await GraphPersistence.EnsureClassificationsAsync(connection, graph,
            changes.Where(c => c.Relation is not null).Select(c => c.Relation!.Value.Object), cancellationToken);
    }

    /// <summary>Reads the rights on everything the graph holds now, for whom the states of a step go to.</summary>
    private Task PrepareHeldAsync(CancellationToken cancellationToken) =>
        preparer.PrepareRightsAsync(graph.HeldClassifications().ToList(), cancellationToken);

    /// <summary>
    /// Sends what a step left unsent: the outbox, then the batches still <see cref="BatchStatus.Sending"/>.
    /// Every step does this first, so nothing new goes out before it.
    /// </summary>
    /// <remarks>Both build on the saved graph, so a graph ahead of the database is forgotten first.</remarks>
    public async Task SendPendingAsync(CancellationToken cancellationToken)
    {
        await EnsureGraphSavedAsync(cancellationToken);
        await PublishOutboxAsync(cancellationToken);
        await ResumeSendingAsync(cancellationToken);
    }

    /// <summary>Sends what the outbox still holds from a step whose sending failed.</summary>
    private async Task PublishOutboxAsync(CancellationToken cancellationToken)
    {
        if (!_outboxPending)
            return;
        await using var connection = await database.OpenConnectionAsync(cancellationToken);
        while (true)
        {
            var rows = await GraphPersistence.ReadOutboxAsync(connection, graph, 50_000, cancellationToken);
            if (rows.Count == 0)
                break;
            // A state goes out as its use case may read it now.
            await PrepareHeldAsync(cancellationToken);
            var entries = rows.Select(r => new OutboxEntry(r.Id, RouterMessages.Rebuild(
                graph, rules, r.Topic, r.Key, r.Value, r.IsState, r.EventType, r.UseCase, r.CausedBy, r.Origin))).ToList();
            var messages = entries.Select(e => e.Message).OfType<OutgoingMessage>().ToList();
            await sender.SendAsync(messages, cancellationToken);
            await GraphPersistence.DeleteOutboxAsync(connection, entries.Select(e => e.Id).ToList(), cancellationToken);
            activity.Record([], messages);
            logger.LogInformation("Sent {Count} messages left in the outbox.", entries.Count);
            Evict();
        }
        _outboxPending = false;
    }

    // ── inbox messages ─────────────────────────────────────────────────────────

    /// <summary>
    /// Saves the ends of inboxes read to their end as their positions: past the commit markers and
    /// aborted messages after the last message. A position already there is not written.
    /// </summary>
    public async Task SaveInboxEndsAsync(IReadOnlyCollection<InboxPosition> ends, CancellationToken cancellationToken)
    {
        if (ends.Count == 0)
            return;
        await using var connection = await database.OpenConnectionAsync(cancellationToken);
        await using var batch = new NpgsqlBatch(connection);
        GraphPersistence.AddCheckpoints(batch, ends, clock.GetUtcNow());
        await batch.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>
    /// Stages the events of batches, records their <see cref="BatchCompleted"/> and applies the single
    /// changes, in one transaction with the inbox positions. Unknown event types are skipped.
    /// </summary>
    public async Task<ReadResult> ProcessMessagesAsync(IReadOnlyList<InboxMessage> read, CancellationToken cancellationToken)
    {
        await SendPendingAsync(cancellationToken);
        var watch = Stopwatch.StartNew();
        var now = clock.GetUtcNow();
        await using var connection = await database.OpenConnectionAsync(cancellationToken);

        var decisions = new List<Decision>();
        var skipped = new List<(InboxMessage Message, string Reason)>();
        var batchMessages = new List<ParsedMessage>();
        var singles = new List<ParsedMessage>();
        foreach (var message in read)
        {
            if (message.Topic is not null && message.Module == DebugModule)
            {
                var reason = $"The module name {DebugModule} belongs to the router's debug API; its inbox is not read.";
                skipped.Add((message, reason));
                decisions.Add(Decide(message, null, DecisionOutcome.Ignored, $"{reason} Skipped."));
                continue;
            }
            if (!GraphEventTypes.IsInbox(message.EventType))
            {
                var reason = message.EventType is null ? "No ce_type header." : $"Unknown event type {message.EventType}.";
                skipped.Add((message, reason));
                decisions.Add(Decide(message, null, DecisionOutcome.Ignored, $"{reason} Skipped."));
                continue;
            }
            var parsed = ParsedMessage.Read(message);
            (parsed.Envelope.BatchId is null ? singles : batchMessages).Add(parsed);
        }

        var (updates, known) = await StageAsync(connection, batchMessages, decisions, skipped, cancellationToken);
        var results = await ApplySinglesAsync(connection, singles, decisions, skipped, cancellationToken);

        var outboxId = Guid.NewGuid();
        var outbox = results.SelectMany(r => r.Messages).ToList();
        await using (var transaction = await connection.BeginTransactionAsync(cancellationToken))
        {
            await BatchStore.StageAsync(connection, transaction, updates, cancellationToken);
            await using var write = new NpgsqlBatch(connection, transaction) { Timeout = SaveTimeoutSeconds };
            BatchStore.AddUpdates(write, updates, now);
            GraphPersistence.AddChanges(write, graph, graph.TakeChanges());
            GraphPersistence.AddOutbox(write, outboxId, outbox);
            BatchStore.AddSingles(write, results.Where(r => r.Unit.EventId is not null && r.Unit.UseCase != Guid.Empty).ToList(), now);
            BatchStore.AddSourceUseCases(write, results);
            GraphPersistence.AddSeen(write, results.Where(r => r.Unit.EventId is not null).Select(r => (r.Unit.Module, r.Unit.EventId!)).ToList(), now);
            GraphPersistence.AddCheckpoints(write, read
                .Where(m => m.Topic is not null)
                .GroupBy(m => (m.Topic!, m.Partition))
                .Select(g => new InboxPosition(g.Key.Item1, g.Key.Partition, g.Max(m => m.Offset) + 1, g.Last().TopicId))
                .ToList(), now);
            if (write.BatchCommands.Count > 0)
                await write.ExecuteAndReleaseAsync(cancellationToken);
            await transaction.CommitAsync(cancellationToken);
        }
        _graphAhead = false;
        Evict();
        if (updates.Any(u => u.Mode is not null))
            due.Set(RouterSteps.ReadyBatches);
        ReportStaged(updates, known);
        ReportSkipped(skipped);

        await PublishAsync(connection, outboxId, outbox, cancellationToken);
        activity.Received(read.GroupBy(m => m.Module).Select(g => (g.Key, g.Count())), read.Count, watch.ElapsedMilliseconds);
        activity.Record(decisions, outbox);
        if (read.Count > 0)
        {
            logger.LogInformation(
                "Processed {Count} inbox messages in {Elapsed} ms: {Staged} staged for {Batches} batches, {Singles} single changes, {Skipped} skipped, {Sent} messages sent.",
                read.Count, watch.ElapsedMilliseconds, updates.Sum(u => u.Staged), updates.Count, results.Count, skipped.Count, outbox.Count);
        }

        return new ReadResult(
            results.Where(r => r.Unit.EventId is not null).GroupBy(r => r.Unit.EventId!).ToDictionary(g => g.Key, g => g.Last()),
            updates.Sum(u => u.Staged));
    }

    /// <summary>The batches the messages staged events of, with their totals so far, for the progress hub.</summary>
    private void ReportStaged(List<BatchUpdate> updates, Dictionary<BatchKey, BatchRow> known)
    {
        foreach (var update in updates)
        {
            known.TryGetValue(update.Key, out var row);
            activity.Progress.Staged(update.Key, row?.UseCase ?? update.UseCase, (row?.Staged ?? 0) + update.Staged);
        }
    }

    /// <summary>
    /// Counts and logs the inbox messages a saved read passed over: of an unknown or missing event type,
    /// or unreadable. The first few one by one, the rest in one line.
    /// </summary>
    private void ReportSkipped(List<(InboxMessage Message, string Reason)> skipped)
    {
        if (skipped.Count == 0)
            return;
        var unknown = skipped.Count(s => !GraphEventTypes.IsInbox(s.Message.EventType));
        activity.Skipped(unknown, skipped.Count - unknown);
        foreach (var (message, reason) in skipped.Take(SkippedLogLimit))
        {
            logger.LogWarning("Skipped inbox message {Topic} [{Partition}] @{Offset} ({EventType}): {Reason}",
                message.Topic ?? message.Module, message.Partition, message.Offset, message.EventType ?? "no ce_type", reason);
        }
        if (skipped.Count > SkippedLogLimit)
        {
            logger.LogWarning("Skipped {More} more inbox messages of this read ({Total} in all); the debug API lists each as a decision.",
                skipped.Count - SkippedLogLimit, skipped.Count);
        }
    }

    private async Task<(List<BatchUpdate> Updates, Dictionary<BatchKey, BatchRow> Known)> StageAsync(
        NpgsqlConnection connection, List<ParsedMessage> messages, List<Decision> decisions, List<(InboxMessage, string)> skipped,
        CancellationToken cancellationToken)
    {
        if (messages.Count == 0)
            return ([], []);

        var keys = messages.Select(m => new BatchKey(m.Message.Module, m.Envelope.BatchId!)).ToHashSet();
        var known = await BatchStore.LoadAsync(connection, keys, cancellationToken);
        var statuses = known.ToDictionary(r => r.Key, r => r.Value.Status);
        var completed = known.Where(r => r.Value.Mode is not null).Select(r => r.Key).ToHashSet();
        var updates = new Dictionary<BatchKey, BatchUpdate>();
        foreach (var parsed in messages)
        {
            var (message, envelope) = (parsed.Message, parsed.Envelope);
            var key = new BatchKey(message.Module, envelope.BatchId!);
            var status = statuses.GetValueOrDefault(key, BatchStatus.Staging);
            if (status != BatchStatus.Staging)
            {
                decisions.Add(Decide(message, envelope, DecisionOutcome.Ignored, $"Batch {key.BatchId} is {status} already."));
                continue;
            }
            if (completed.Contains(key))
            {
                decisions.Add(Decide(message, envelope, DecisionOutcome.Ignored,
                    $"Batch {key.BatchId} is completed already; a new attempt needs a new BatchId."));
                continue;
            }

            // A batch begins with its first event.
            var source = GraphSources.Effective(message.Module, envelope.Source);
            var useCase = envelope.UseCaseId ?? Guid.Empty;
            known.TryGetValue(key, out var row);
            if (!updates.TryGetValue(key, out var update))
                updates[key] = update = new BatchUpdate(key, row?.Source ?? source, row?.UseCase ?? useCase, row?.Actor ?? envelope.Actor);

            if (message.EventType != GraphEventTypes.BatchCompleted)
            {
                // An event that cannot be read is staged as it is, a refused one as its reason; applying the batch rejects either.
                update.Events.Add(parsed.Refused
                    ? (RefusedId + Guid.NewGuid(), message.EventType ?? string.Empty, parsed.Error!)
                    : (envelope.EventId ?? MissingId + Guid.NewGuid(), message.EventType ?? string.Empty, message.Value));
                continue;
            }

            completed.Add(key);
            update.Completion = completed.Count;
            if (parsed.Event is BatchCompleted end)
            {
                update.Mode = string.IsNullOrEmpty(end.Mode) ? BatchMode.Snapshot : end.Mode;
                if (update.Mode is not (BatchMode.Snapshot or BatchMode.Changes))
                {
                    // The row keeps a mode it can store; the reason names the one sent.
                    update.Reasons.Add($"BatchCompleted of {key.BatchId}: Mode {update.Mode} is neither {BatchMode.Snapshot} nor {BatchMode.Changes}.");
                    update.Mode = BatchMode.Snapshot;
                }
            }
            else
            {
                // Rejected rather than left staging for good.
                update.Mode = BatchMode.Snapshot;
                update.Reasons.Add($"BatchCompleted of {key.BatchId} is not valid: {parsed.Error}");
                skipped.Add((message, $"BatchCompleted of {key.BatchId} is not valid: {parsed.Error}"));
            }
            if (useCase != update.UseCase)
                update.Reasons.Add($"BatchCompleted of {key.BatchId}: use case {useCase}, but the batch belongs to {update.UseCase}.");
            if (source != update.Source)
                update.Reasons.Add($"BatchCompleted of {key.BatchId}: source {source}, but the batch belongs to {update.Source}.");
        }
        return ([.. updates.Values], known);
    }

    private async Task<List<UnitResult>> ApplySinglesAsync(
        NpgsqlConnection connection, List<ParsedMessage> messages, List<Decision> decisions, List<(InboxMessage, string)> skipped,
        CancellationToken cancellationToken)
    {
        var results = new List<UnitResult>();
        if (messages.Count == 0)
            return results;

        var parsed = new List<(ParsedMessage Message, GraphChange? Change, string Error)>(messages.Count);
        foreach (var message in messages)
        {
            GraphChange? change = null;
            var error = message.Error ?? string.Empty;
            if (message.Event is BatchCompleted)
                error = "BatchCompleted without a BatchId.";
            else if (message.Event is { } read)
                GraphChange.TryCreate(message.Message.Module, message.Message.EventType!, message.Message.EventId, read, out change, out error);
            parsed.Add((message, change, error));
        }
        var changes = parsed.Select(p => p.Change).OfType<GraphChange>().ToList();
        var seen = await GraphPersistence.SeenAsync(connection, changes.Select(c => (c.Module, c.EventId)).ToList(), cancellationToken);
        using var write = graph.Write();
        // A rejected change echoes the state of its node.
        await EnsureAsync(connection, changes, parsed.Select(p => p.Message.Envelope.NodeId), cancellationToken);
        var (useCases, classifications) = _engine.Needs(changes);
        await preparer.PrepareAsync(useCases.Concat(parsed.Select(p => p.Message.Envelope.UseCaseId).OfType<Guid>()).Distinct().ToList(),
            classifications.Concat(graph.HeldClassifications()).Distinct().ToList(), cancellationToken);
        _graphAhead = true;
        // A change for a use case its module is not assigned is refused; one for a use case that does not exist
        // is refused by the rules.
        var refusals = new Dictionary<(string Module, Guid UseCase), string>();
        foreach (var (module, useCase) in changes.Select(c => (c.Module, c.UseCase)).Distinct().Where(m => rules.UseCaseExists(m.UseCase)))
        {
            if (await AssignmentRefusalAsync(module, useCase, cancellationToken) is { } refusal)
                refusals[(module, useCase)] = refusal;
        }
        foreach (var (message, change, error) in parsed)
        {
            if (change is null)
            {
                var envelope = message.Envelope;
                var module = message.Message.Module;
                var unit = new UnitInfo(module, null, envelope.EventId, GraphSources.Effective(module, envelope.Source),
                    envelope.UseCaseId ?? Guid.Empty, envelope.Actor);
                skipped.Add((message.Message, error));
                decisions.Add(Decide(message.Message, envelope, DecisionOutcome.Rejected, error));
                // Without an event id there is nothing to record it under.
                if (unit.EventId is not null)
                    results.Add(ChangeEngine.Rejected(unit, [error], 1, _engine.Echo(unit, envelope.NodeId)));
                continue;
            }

            if (!seen.Add((change.Module, change.EventId)))
            {
                decisions.Add(Decide(message.Message, message.Envelope, DecisionOutcome.Duplicate, "This event id was processed before."));
                continue;
            }

            var single = new UnitInfo(change.Module, null, change.EventId, change.Source, change.UseCase, change.Actor);
            var result = refusals.TryGetValue((change.Module, change.UseCase), out var notAssigned)
                ? ChangeEngine.Rejected(single, [notAssigned], 1, _engine.Echo(single, change.NodeId))
                : _engine.Process(single, [change]);
            // Copied: the states are built from the graph, which the step forgets once it is saved.
            result = result with { Messages = result.Messages.ToList() };
            results.Add(result);
            decisions.Add(Decide(message.Message, message.Envelope, result.Outcome, ReasonOf(result), result.Messages.Count));
        }
        return results;
    }

    // ── batches ────────────────────────────────────────────────────────────────

    /// <summary>Processes every batch whose <see cref="BatchCompleted"/> has arrived.</summary>
    /// <remarks>
    /// A batch waits, staged, while the rules cannot be read (<see cref="IRulePreparer.IsReady"/>), and is
    /// checked again by the next call if they changed while it was checked. Either way the step stays due.
    /// </remarks>
    public async Task<IReadOnlyList<UnitResult>> ProcessReadyBatchesAsync(CancellationToken cancellationToken)
    {
        await SendPendingAsync(cancellationToken);
        await using var connection = await database.OpenConnectionAsync(cancellationToken);
        var results = new List<UnitResult>();
        foreach (var batch in await BatchStore.ReadyAsync(connection, cancellationToken))
        {
            if (!preparer.IsReady(out var waitingFor))
            {
                activity.SetPhase(RouterPhase.WaitingForProjections, waitingFor);
                due.Set(RouterSteps.ReadyBatches);
                break;
            }
            if (await ProcessBatchAsync(connection, batch, cancellationToken) is not { } result)
            {
                due.Set(RouterSteps.ReadyBatches);
                break;
            }
            results.Add(result);
        }
        return results;
    }

    private int SaveTimeoutSeconds => (int)options.Value.SaveTimeout.TotalSeconds;

    /// <summary>
    /// How long an inbox keeps an event (<see cref="GraphTopics.InboxRetentionMs"/>). A batch still without
    /// <see cref="BatchCompleted"/> this long after its last event can never complete: its events are
    /// gone from the inbox.
    /// </summary>
    internal static readonly TimeSpan StagingLimit = TimeSpan.FromMilliseconds(GraphTopics.InboxRetentionMs);

    internal static readonly string ExpiredReason =
        $"Expired: no BatchCompleted within {StagingLimit.TotalDays:0} days of the last event, the retention of the inbox; its events are gone from it.";

    /// <summary>
    /// How long a single change counts as seen: longer than the inbox keeps it, so reading the inbox
    /// again never applies it twice.
    /// </summary>
    internal static readonly TimeSpan SeenLimit = StagingLimit + TimeSpan.FromDays(1);

    /// <summary>How long the batch list of the router UI keeps a finished batch.</summary>
    internal static readonly TimeSpan FinishedLimit = TimeSpan.FromDays(30);

    /// <summary>
    /// The least time between two expiries: under steady traffic the oldest row reaches its limit all
    /// the time, and a minute later is soon enough to forget it.
    /// </summary>
    internal static readonly TimeSpan ExpiryInterval = TimeSpan.FromMinutes(1);

    private DateTimeOffset _nextExpiry = DateTimeOffset.MinValue;

    /// <summary>
    /// Rejects the batches that can never complete (<see cref="StagingLimit"/>) and drops their staged
    /// events; their rows keep the reason. Then forgets old seen single changes (<see cref="SeenLimit"/>)
    /// and finished batches (<see cref="FinishedLimit"/>). Reads the database only at the start and
    /// then when the oldest of these rows reaches its limit (<see cref="BatchStore.NextExpiryAsync"/>),
    /// at most once per <see cref="ExpiryInterval"/>.
    /// </summary>
    public async Task ExpireStagingAsync(CancellationToken cancellationToken)
    {
        var now = clock.GetUtcNow();
        if (now < _nextExpiry)
            return;
        await using var connection = await database.OpenConnectionAsync(cancellationToken);
        var expired = await BatchStore.ExpireAsync(connection, now - StagingLimit, now, ExpiredReason, cancellationToken);
        await BatchStore.PruneAsync(connection, now - SeenLimit, now - FinishedLimit, cancellationToken);
        var next = await BatchStore.NextExpiryAsync(connection, now, StagingLimit, SeenLimit, FinishedLimit, cancellationToken);
        _nextExpiry = next > now + ExpiryInterval ? next : now + ExpiryInterval;
        if (expired.Count == 0)
            return;
        activity.Record(expired.Select(batch => BatchDecision(batch, ChangeEngine.Rejected(UnitOf(batch), [ExpiredReason], batch.Staged))).ToList(), []);
        foreach (var batch in expired)
            activity.Progress.Closed(batch.Key);
        logger.LogWarning("Rejected {Count} batches that never got their BatchCompleted: {Batches}.",
            expired.Count, string.Join(", ", expired.Select(b => $"{b.Key.Module}/{b.Key.BatchId}")));
    }

    /// <summary>Checks and applies or rejects a batch; null if the rules changed meanwhile and it stays staging.</summary>
    private async Task<UnitResult?> ProcessBatchAsync(NpgsqlConnection connection, BatchRow batch, CancellationToken cancellationToken)
    {
        activity.Progress.Step(batch.Key, batch.UseCase, BatchStep.Checking, 0, batch.Staged);
        try
        {
            var result = await CheckAndApplyBatchAsync(connection, batch, cancellationToken);
            if (result is not null)
                activity.Progress.Finished(batch.Key, result.BatchStatus == BatchStatus.Applied ? BatchStep.Applied : BatchStep.Rejected);
            return result;
        }
        catch
        {
            activity.Progress.Finished(batch.Key, BatchStep.Failed);
            throw;
        }
    }

    private async Task<UnitResult?> CheckAndApplyBatchAsync(NpgsqlConnection connection, BatchRow batch, CancellationToken cancellationToken)
    {
        var watch = Stopwatch.StartNew();
        var unit = UnitOf(batch);

        UnitResult? result;
        if (batch.Reasons.Count > 0)
        {
            result = ChangeEngine.Rejected(unit, batch.Reasons, batch.Staged);
        }
        else if (batch.Staged == 0 && !await UseCaseExistsAsync(batch.UseCase, cancellationToken))
        {
            // Each event is checked against its use case; a batch without events only here.
            result = ChangeEngine.Rejected(unit, [$"Use case {batch.UseCase} does not exist (BatchCompleted of {batch.Key.BatchId})."], 0);
        }
        else if (await AssignmentRefusalAsync(unit, cancellationToken) is { } refusal)
        {
            result = ChangeEngine.Rejected(unit, [refusal], batch.Staged);
        }
        else
        {
            // One pass: each event is checked against the rules, then applied, all at one time.
            var at = _engine.Now();
            var seed = graph.ConflictSeed;
            var validation = Validation.For(unit);
            result = await ApplyBatchAsync(connection, batch, unit, at, seed, validation, cancellationToken);
            var marked = result?.BatchStatus == BatchStatus.Applied
                ? await BatchStore.MarkSendingAsync(connection, batch.Key, batch.UseCase, validation.Rules, at, seed, cancellationToken)
                : MarkResult.Marked;
            if (result is null || marked == MarkResult.RulesMoved)
            {
                // A guideline or access right changed while the batch was checked: it is forgotten in
                // memory and checked again against the rules now.
                await ResetGraphAsync(cancellationToken);
                logger.LogInformation("The rules changed while batch {BatchId} of {Module} was checked; it is checked again.", batch.Key.BatchId, batch.Key.Module);
                return null;
            }
            if (marked == MarkResult.UseCaseDeleted)
            {
                // Its use case was deleted after the rules were read: the batch is forgotten in memory and rejected.
                await ResetGraphAsync(cancellationToken);
                result = ChangeEngine.Rejected(unit, [UseCaseDeletions.Reason], batch.Staged);
            }
            if (result.BatchStatus == BatchStatus.Applied)
            {
                var appliedMs = watch.ElapsedMilliseconds;
                var (sentMs, savedMs, parked) = await SendAndSaveBatchAsync(connection, batch, result, watch, cancellationToken);
                if (parked is not null)
                    return parked;
                Evict();
                Finished(batch, result, watch, $"checked and applied in {appliedMs} (reading the graph {_readingMs}), all sent at {sentMs}, saved at {savedMs}", appliedMs, sentMs, savedMs);
                return result;
            }
        }

        // Rejected: the graph is as before; only the batch row changes.
        var rejectedMs = watch.ElapsedMilliseconds;
        await using (var transaction = await connection.BeginTransactionAsync(cancellationToken))
        {
            await GraphPersistence.SaveChangesAsync(connection, transaction, SaveTimeoutSeconds, graph, graph.TakeChanges(),
                write => BatchStore.AddFinished(write, batch.Key, result, clock.GetUtcNow()), cancellationToken);
            await transaction.CommitAsync(cancellationToken);
        }
        _graphAhead = false;
        Evict();
        Finished(batch, result, watch, $"checked in {rejectedMs}", rejectedMs, 0, watch.ElapsedMilliseconds);
        return result;
    }

    private async Task<bool> UseCaseExistsAsync(Guid useCase, CancellationToken cancellationToken)
    {
        await preparer.PrepareAsync([useCase], [], cancellationToken);
        return rules.UseCaseExists(useCase);
    }

    /// <summary>
    /// Why the unit's module may not change its use case (<see cref="IUseCaseAssignment"/>); null when it may, or when
    /// the use case does not exist, which the rules refuse per event.
    /// </summary>
    private async Task<string?> AssignmentRefusalAsync(UnitInfo unit, CancellationToken cancellationToken) =>
        await UseCaseExistsAsync(unit.UseCase, cancellationToken)
            ? await AssignmentRefusalAsync(unit.Module, unit.UseCase, cancellationToken)
            : null;

    /// <summary>
    /// Why the module may not change the use case; null when it may. What the debug API sends
    /// (<see cref="DebugModule"/>) is not checked.
    /// </summary>
    private async Task<string?> AssignmentRefusalAsync(string module, Guid useCase, CancellationToken cancellationToken) =>
        module == DebugModule ? null : await assignments.RefusalAsync(module, useCase, cancellationToken);

    private static UnitInfo UnitOf(BatchRow batch) =>
        new(batch.Key.Module, batch.Key.BatchId, null, batch.Source, batch.UseCase, batch.Actor, batch.Mode);

    /// <summary>
    /// Applies a batch from its staging at <paramref name="at"/>, its conflict ids from
    /// <paramref name="seed"/>. On the same graph this gives the same result every time.
    /// </summary>
    /// <param name="validation">
    /// Checks each event against the rules before it is applied; after the first violation the rest is
    /// only checked, for the reasons, and the batch rolled back: all or nothing. Null for a batch that
    /// was valid when it was sent. Checking an event after the earlier ones were applied finds the same
    /// as checking all of them first: a node the batch creates counts as known either way.
    /// </param>
    /// <returns>Null, and the batch rolled back, if the rules changed while it was checked (<see cref="Validation.RulesMoved"/>).</returns>
    private async Task<UnitResult?> ApplyBatchAsync(
        NpgsqlConnection connection, BatchRow batch, UnitInfo unit, DateTimeOffset at, long seed, Validation? validation,
        CancellationToken cancellationToken)
    {
        using var write = graph.Write();
        _graphAhead = true;
        graph.ConflictSeed = seed;
        var application = _engine.Begin(unit, at, BatchCopyLimit);
        var reading = Stopwatch.StartNew();
        try
        {
            // What the source delivered before: a snapshot batch withdraws what it leaves out, and mostly
            // delivers it again. Read in two queries rather than block by block.
            if (unit.IsSnapshot)
                await GraphPersistence.EnsureSourceAsync(connection, graph, unit.UseCase, unit.Source, cancellationToken);
            reading.Stop();
            await foreach (var block in BlocksAsync(connection, batch.Key, options.Value.BlockSize, validation, cancellationToken))
            {
                reading.Start();
                await EnsureAsync(connection, block, [], cancellationToken);
                reading.Stop();
                if (validation is null)
                {
                    foreach (var change in block)
                        _engine.Apply(change, application);
                    activity.Progress.Checked(batch.Key, block.Count);
                    continue;
                }

                var (useCases, classifications) = _engine.Needs(block);
                await preparer.PrepareAsync(useCases, classifications, cancellationToken);
                validation.ReadRules(preparer.Version);
                if (validation.RulesMoved)
                    break;
                foreach (var change in block)
                {
                    _engine.Validate(change, validation);
                    if (!validation.Failed)
                        _engine.Apply(change, application);
                }
                activity.Progress.Checked(batch.Key, block.Count);
                if (validation.Reasons.Count >= ChangeEngine.MaxReasons)
                    break;
            }
            if (validation is { RulesMoved: false, Failed: true })
            {
                graph.Rollback();
                EvictIfStale();
                return ChangeEngine.Rejected(unit, validation.Reasons, batch.Staged);
            }
            // The states go to whoever may read them: the rights on everything the batch touched.
            reading.Start();
            if (validation is not { RulesMoved: true })
            {
                await GraphPersistence.EnsureDeletionAsync(connection, graph, _engine.SnapshotDeletes(application), cancellationToken);
                await PrepareHeldAsync(cancellationToken);
                validation?.ReadRules(preparer.Version);
            }
            reading.Stop();
            if (validation is { RulesMoved: true })
            {
                graph.Rollback();
                EvictIfStale();
                return null;
            }
            _readingMs = reading.ElapsedMilliseconds;
            var result = _engine.Finish(application);
            EvictIfStale();
            return result;
        }
        catch
        {
            if (graph.InUnit)
                graph.Rollback();
            // A stale graph is forgotten by the next step (_graphAhead), as after any failed step.
            throw;
        }
    }

    /// <summary>
    /// After a rollback that could not put back what the unit changed, forgets the graph in memory;
    /// the database holds it as before the unit. The caller holds the graph.
    /// </summary>
    private void EvictIfStale()
    {
        if (!graph.Stale)
            return;
        graph.Evict();
        logger.LogInformation("Forgot the graph in memory after rolling back a large batch.");
    }

    /// <summary>How often a batch is sent and saved while it fails with an error that comes again (<see cref="IsPermanent"/>).</summary>
    internal const int SendAttempts = 3;

    internal static readonly string ParkedReason =
        $"Could not be sent and saved in {SendAttempts} attempts; rejected, so that it holds up nothing else.";

    // The attempts of the batches whose sending or saving failed with an error that comes again.
    private readonly Dictionary<BatchKey, int> _failedSends = [];

    /// <summary>
    /// Whether a failure to send or save will come again however often it is tried: data the database
    /// cannot store (SQL state classes 22 and 54, e.g. an index row that is too large), or a message
    /// larger than the broker takes.
    /// </summary>
    internal static bool IsPermanent(Exception exception) => exception switch
    {
        PostgresException postgres => postgres.SqlState.StartsWith("22", StringComparison.Ordinal) || postgres.SqlState.StartsWith("54", StringComparison.Ordinal),
        Confluent.Kafka.KafkaException kafka => kafka.Error.Code == Confluent.Kafka.ErrorCode.MsgSizeTooLarge,
        _ => false,
    };

    /// <summary>
    /// Sends the messages of an applied batch in one Kafka transaction and, meanwhile, writes its graph
    /// and its row (<see cref="BatchStatus.Applied"/>) in one database transaction (<see cref="SendAndSaveAsync"/>).
    /// If either fails, nothing is committed and the batch stays <see cref="BatchStatus.Sending"/>; the
    /// <see cref="SendAttempts"/>th failure with an error that comes again (<see cref="IsPermanent"/>)
    /// rejects it instead, so that it does not hold up every step. Returns when all was sent and when the
    /// writing was done, in milliseconds of <paramref name="watch"/>, or how it was rejected.
    /// </summary>
    private async Task<(long SentMs, long SavedMs, UnitResult? Rejected)> SendAndSaveBatchAsync(
        NpgsqlConnection connection, BatchRow batch, UnitResult result, Stopwatch watch, CancellationToken cancellationToken)
    {
        try
        {
            var (sentMs, savedMs) = await SendAndSaveAsync(connection, result.Messages,
                write => BatchStore.AddFinished(write, batch.Key, result, clock.GetUtcNow()), cancellationToken, watch, batch);
            _failedSends.Remove(batch.Key);
            return (sentMs, savedMs, null);
        }
        catch (Exception exception) when (IsPermanent(exception))
        {
            var attempts = _failedSends[batch.Key] = _failedSends.GetValueOrDefault(batch.Key) + 1;
            if (attempts < SendAttempts)
            {
                logger.LogWarning("Batch {BatchId} of {Module} could not be sent and saved (attempt {Attempt} of {Attempts}): {Reason}",
                    batch.Key.BatchId, batch.Key.Module, attempts, SendAttempts, exception.Message);
                throw;
            }
            _failedSends.Remove(batch.Key);
            return (0, 0, await ParkAsync(connection, batch, exception, cancellationToken));
        }
    }

    /// <summary>
    /// Rejects a batch that could not be sent and saved: nothing of it was committed. What it changed in
    /// memory is forgotten; the row keeps the error.
    /// </summary>
    private async Task<UnitResult> ParkAsync(NpgsqlConnection connection, BatchRow batch, Exception exception, CancellationToken cancellationToken)
    {
        await ResetGraphAsync(cancellationToken);
        var result = ChangeEngine.Rejected(UnitOf(batch), [ParkedReason, exception.Message], batch.Staged);
        await using (var transaction = await connection.BeginTransactionAsync(cancellationToken))
        {
            await using var write = new NpgsqlBatch(connection, transaction) { Timeout = SaveTimeoutSeconds };
            BatchStore.AddFinished(write, batch.Key, result, clock.GetUtcNow());
            await write.ExecuteAndReleaseAsync(cancellationToken);
            await transaction.CommitAsync(cancellationToken);
        }
        activity.Record([BatchDecision(batch, result)], []);
        logger.LogError(exception, "Batch {BatchId} of {Module} could not be sent and saved in {Attempts} attempts; rejected it.",
            batch.Key.BatchId, batch.Key.Module, SendAttempts);
        return result;
    }

    /// <summary>
    /// Sends the messages of a step applied in memory in one Kafka transaction and, meanwhile, saves
    /// what it changed with the statements of <paramref name="last"/> in one database transaction. The
    /// Kafka transaction commits once the saving succeeded, the database transaction once the Kafka
    /// transaction is committed: if either fails, nothing is committed. A failed save stops the sending.
    /// </summary>
    private async Task<(long SentMs, long SavedMs)> SendAndSaveAsync(
        NpgsqlConnection connection, IReadOnlyList<OutgoingMessage> messages, Action<NpgsqlBatch> last, CancellationToken cancellationToken,
        Stopwatch? watch = null, BatchRow? batch = null)
    {
        watch ??= Stopwatch.StartNew();
        long savedMs = 0;
        var changes = graph.TakeChanges();
        await using (var transaction = await connection.BeginTransactionAsync(cancellationToken))
        {
            // Nothing to send needs no transaction (IMessageSender.SendAsync).
            await using var kafka = messages.Count > 0 ? await sender.BeginAsync(cancellationToken) : null;
            using var stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            // A batch's progress counts its messages as the producer takes them.
            var outgoing = batch is null ? messages : activity.Progress.Sending(batch.Key, batch.UseCase, messages);
            var send = Task.Run(() => kafka is null ? sender.SendAsync(outgoing, stop.Token) : kafka.SendAsync(outgoing, stop.Token), stop.Token);
            // Reads the graph while it is sent: nothing changes it until this step is saved.
            var save = Task.Run(async () =>
            {
                try
                {
                    await GraphPersistence.SaveChangesAsync(connection, transaction, SaveTimeoutSeconds, graph, changes, last, cancellationToken);
                    savedMs = watch.ElapsedMilliseconds;
                }
                catch
                {
                    await stop.CancelAsync();
                    throw;
                }
            }, cancellationToken);
            try
            {
                await Task.WhenAll(send, save);
            }
            catch when (save.IsFaulted)
            {
                // The save's error, not the stopped sending's.
                ExceptionDispatchInfo.Throw(save.Exception!.InnerException!);
            }
            if (kafka is not null)
                await kafka.CommitAsync(cancellationToken);
            var sentMs = watch.ElapsedMilliseconds;
            if (batch is not null)
                activity.Progress.Sent(batch.Key);
            await transaction.CommitAsync(cancellationToken);
            _graphAhead = false;
            return (sentMs, savedMs);
        }
    }

    /// <summary>
    /// Applies the batches that were sending when the router stopped or a step failed, from their
    /// staging onto the saved graph, at their time and with their conflict ids, without checking the
    /// rules again: they were valid when they went out. Then sends and saves them.
    /// </summary>
    private async Task ResumeSendingAsync(CancellationToken cancellationToken)
    {
        if (!_sendingPending)
            return;
        await using var connection = await database.OpenConnectionAsync(cancellationToken);
        foreach (var batch in await BatchStore.SendingAsync(connection, cancellationToken))
        {
            activity.Progress.Step(batch.Key, batch.UseCase, BatchStep.Applying, 0, batch.Staged);
            try
            {
                activity.Progress.Finished(batch.Key, await ResumeBatchAsync(connection, batch, cancellationToken) ? BatchStep.Applied : BatchStep.Rejected);
            }
            catch
            {
                activity.Progress.Finished(batch.Key, BatchStep.Failed);
                throw;
            }
        }
        _sendingPending = false;
    }

    /// <summary>Applies a batch that was sending again and sends and saves it; false if that failed and the row says so.</summary>
    private async Task<bool> ResumeBatchAsync(NpgsqlConnection connection, BatchRow batch, CancellationToken cancellationToken)
    {
        var watch = Stopwatch.StartNew();
        var unit = UnitOf(batch);
        // Without a validation the rules are not compared: never null.
        var result = (await ApplyBatchAsync(connection, batch, unit, batch.DecidedAt!.Value, batch.ConflictSeed!.Value, null, cancellationToken))!;
        if (result.BatchStatus != BatchStatus.Applied)
        {
            // Cannot happen on the same graph; if it does, the row says so instead of the loop stalling.
            logger.LogError("Batch {BatchId} of {Module} was sent, but applying it again failed: {Reasons}",
                batch.Key.BatchId, batch.Key.Module, string.Join("; ", result.Reasons));
            await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
            await using var write = new NpgsqlBatch(connection, transaction) { Timeout = SaveTimeoutSeconds };
            BatchStore.AddFinished(write, batch.Key, result, clock.GetUtcNow());
            await write.ExecuteAndReleaseAsync(cancellationToken);
            await transaction.CommitAsync(cancellationToken);
            _graphAhead = false;
            activity.Record([BatchDecision(batch, result)], []);
            return false;
        }
        var appliedMs = watch.ElapsedMilliseconds;
        var (sentMs, savedMs, parked) = await SendAndSaveBatchAsync(connection, batch, result, watch, cancellationToken);
        if (parked is not null)
            return false;
        Evict();
        logger.LogWarning("Batch {BatchId} of {Module} was still sending; applied it again as of {At} and sent it again.",
            batch.Key.BatchId, batch.Key.Module, batch.DecidedAt);
        Finished(batch, result, watch, $"applied again in {appliedMs}, all sent at {sentMs}, saved at {savedMs}", appliedMs, sentMs, savedMs);
        return true;
    }

    private void Finished(BatchRow batch, UnitResult result, Stopwatch watch, string steps, long appliedMs, long sentMs, long savedMs)
    {
        activity.Record([BatchDecision(batch, result)], result.Messages);
        logger.LogInformation(
            "Batch {BatchId} of {Module} ({Mode}, {Events} events): {Outcome} in {Elapsed} ms ({Steps}); {Nodes} nodes, {Relations} relations, {Conflicts} conflicts, {Sent} messages.",
            batch.Key.BatchId, batch.Key.Module, batch.Mode, batch.Staged, result.Outcome, watch.ElapsedMilliseconds, steps,
            result.Nodes, result.Relations, result.Conflicts, result.Messages.Count);
        Timings?.Invoke(new BatchTimings(appliedMs, sentMs, savedMs));
        GiveBackMemory(batch.Staged + result.Nodes + result.Relations);
    }

    /// <summary>
    /// After a large batch, once the step forgot the graph, the heap is nearly empty, but the GC would
    /// keep what the batch used for later. A blocking collection of what is left takes milliseconds and
    /// gives it back to the system.
    /// </summary>
    private static void GiveBackMemory(long touched)
    {
        if (touched >= LargeBatch)
            GC.Collect(GC.MaxGeneration, GCCollectionMode.Aggressive, blocking: true, compacting: true);
    }

    /// <summary>Called with the timings of every batch processed; for measuring.</summary>
    internal Action<BatchTimings>? Timings { get; set; }

    /// <summary>The staged events of a batch in blocks; events that cannot be read count against <paramref name="validation"/>.</summary>
    private static async IAsyncEnumerable<List<GraphChange>> BlocksAsync(
        NpgsqlConnection connection, BatchKey key, int blockSize, Validation? validation,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
    {
        long after = 0;
        while (true)
        {
            var rows = await BatchStore.ReadStagedAsync(connection, key, after, blockSize, cancellationToken);
            if (rows.Count == 0)
                yield break;
            after = rows[^1].Seq;

            var block = new List<GraphChange>(rows.Count);
            foreach (var row in rows)
            {
                if (row.EventId.StartsWith(RefusedId, StringComparison.Ordinal))
                {
                    validation?.Fail(row.Body);
                    continue;
                }
                var eventId = row.EventId.StartsWith(MissingId, StringComparison.Ordinal) ? null : row.EventId;
                if (GraphChange.TryParse(key.Module, row.EventType.Length == 0 ? null : row.EventType, eventId, row.Body, out var change, out var error))
                    block.Add(change);
                else
                    validation?.Fail(error);
            }
            yield return block;
        }
    }

    // ── conflicts decided in the router UI ─────────────────────────────────────

    /// <summary>
    /// Decides an open conflict as a change of the router (<see cref="DecisionModule"/>), by
    /// <paramref name="actor"/>, on the node's current version: <c>current</c> keeps what is in effect,
    /// <c>other</c> applies what the sender wanted, <c>value</c> sets a value of a value conflict
    /// (<see cref="ResolveChange"/>). It is checked and published like any single change: what it
    /// changes goes to every use case that may read it; keeping what is in effect echoes the node's state
    /// to the sender's use case. Returns why it failed; empty when it was decided.
    /// </summary>
    /// <param name="actor">The admin who decided, as the <c>sub</c> of their token; null without one.</param>
    /// <param name="actorName">The admin's name from their token, kept on the conflict for the UI.</param>
    public async Task<IReadOnlyList<string>> ResolveAsync(string conflictId, string choice, string? value, string? actor, string? actorName, CancellationToken cancellationToken)
    {
        await SendPendingAsync(cancellationToken);
        await using var connection = await database.OpenConnectionAsync(cancellationToken);
        using (graph.Write())
        {
            await GraphPersistence.EnsureConflictAsync(connection, graph, conflictId, cancellationToken);
            if (graph.Conflict(conflictId) is { Object: { } @object })
                await GraphPersistence.EnsureClassificationsAsync(connection, graph, [@object], cancellationToken);
        }
        if (graph.Conflict(conflictId) is not { Status: ConflictStatus.Open } conflict)
            return [$"Conflict {conflictId} is not open."];
        if (graph.Node(conflict.Node) is not { } node)
            return [$"Node {conflict.Node} of conflict {conflictId} does not exist."];
        if (choice == "value" && conflict.Kind != ConflictKind.Value)
            return [$"Conflict {conflictId} is about {(conflict.Kind == ConflictKind.Archive ? "an archive" : "a relation")}; keep the current state or take the other one."];

        await preparer.PrepareAsync([conflict.UseCase], graph.HeldClassifications().ToList(), cancellationToken);
        _graphAhead = true;
        var unit = new UnitInfo(DecisionModule, null, Guid.NewGuid().ToString(), DecisionSource, conflict.UseCase, actor);
        UnitResult result;
        IReadOnlyList<OutgoingMessage> messages;
        using (graph.Write())
        {
            if (choice == "current")
            {
                var application = _engine.Begin(unit);
                _engine.KeepCurrent(conflictId, actor ?? DecisionSource, application);
                result = _engine.Finish(application);
            }
            else
                result = _engine.Process(unit, [ResolveChange(conflict, node, choice, value, unit.EventId!, actor)]);
            if (actorName is not null && graph.Conflict(conflictId) is { Status: ConflictStatus.Resolved } decided && decided.ClosedBy == (actor ?? DecisionSource))
                graph.PutConflict(decided with { ClosedByName = actorName });
            // Copied: the states are built from the graph, which the step forgets once it is saved.
            messages = result.Messages.ToList();
        }

        var now = clock.GetUtcNow();
        var outboxId = Guid.NewGuid();
        await using (var transaction = await connection.BeginTransactionAsync(cancellationToken))
        {
            await using var write = new NpgsqlBatch(connection, transaction) { Timeout = SaveTimeoutSeconds };
            GraphPersistence.AddChanges(write, graph, graph.TakeChanges());
            GraphPersistence.AddOutbox(write, outboxId, messages);
            BatchStore.AddSingles(write, [result], now);
            BatchStore.AddSourceUseCases(write, [result]);
            await write.ExecuteAndReleaseAsync(cancellationToken);
            await transaction.CommitAsync(cancellationToken);
        }
        _graphAhead = false;
        Evict();
        await PublishAsync(connection, outboxId, messages, cancellationToken);
        activity.Record([new Decision(now, DecisionModule, null, 0, DecisionEventType, unit.EventId, conflict.UseCase, conflictId,
            result.Outcome, ReasonOf(result) ?? $"Decided {conflictId} ({choice}).", messages.Count,
            JsonSerializer.Serialize(new { choice, value, conflict = conflictId, actor }))],
            messages);

        return result.Outcome == DecisionOutcome.Rejected ? result.Reasons : [];
    }

    /// <summary>
    /// The change that decides a conflict, on the node's current version, without asserting the node.
    /// What the sender wanted is written as the conflict's sender, which keeps it the sender's: it may
    /// withdraw its value or relation and restore what it archived. A value of the admin's own is
    /// written as <see cref="DecisionSource"/>.
    /// </summary>
    internal static GraphChange ResolveChange(Conflict conflict, GraphNode node, string choice, string? value, string eventId, string? actor)
    {
        var change = new GraphChange
        {
            Module = DecisionModule,
            Kind = ChangeKind.SetValues,
            EventType = DecisionEventType,
            EventId = eventId,
            UseCase = conflict.UseCase,
            Source = DecisionSource,
            Actor = actor,
            BasedOn = node.Version,
            NodeId = node.Id,
            Resolves = conflict.Id,
        };
        var sender = conflict.Other.Source ?? DecisionSource;
        return conflict.Kind switch
        {
            ConflictKind.Archive => change with
            {
                Source = sender,
                Status = conflict.Other.Value == "archived" ? NodeStatus.Archived : NodeStatus.Active,
            },
            ConflictKind.Relation => change with
            {
                Kind = conflict.Other.Value == "withdrawn" ? ChangeKind.RelationDelete : ChangeKind.RelationUpsert,
                Status = conflict.Other.Value switch
                {
                    "removed" => NodeStatus.Archived,
                    "asserted" => NodeStatus.Active,
                    _ => null,
                },
                Source = sender,
                Relation = new RelationKey(node.Id, conflict.Predicate!, conflict.Object!),
            },
            _ when choice == "other" && conflict.Other.Removed == true => change with { Source = sender, Unset = [conflict.Property!] },
            _ when choice == "other" => change with { Source = sender, Set = new Dictionary<string, string?> { [conflict.Property!] = conflict.Other.Value } },
            _ => change with { Set = new Dictionary<string, string?> { [conflict.Property!] = value } },
        };
    }

    // ── helpers ────────────────────────────────────────────────────────────────

    private async Task PublishAsync(NpgsqlConnection connection, Guid outboxId, IReadOnlyList<OutgoingMessage> messages, CancellationToken cancellationToken)
    {
        if (messages.Count == 0)
            return;
        try
        {
            await sender.SendAsync(messages, cancellationToken);
        }
        catch
        {
            _outboxPending = true;
            throw;
        }
        await GraphPersistence.DeleteOutboxAsync(connection, outboxId, SaveTimeoutSeconds, cancellationToken);
    }

    private Decision Decide(InboxMessage message, Envelope? envelope, DecisionOutcome outcome, string? reason, int published = 0) => new(
        clock.GetUtcNow(), message.Module, message.Topic, message.Offset, message.EventType, envelope?.EventId ?? message.EventId, envelope?.UseCaseId, message.Key,
        outcome, reason, published,
        message.Value.Length <= MaxBodyInDecision ? message.Value : message.Value[..MaxBodyInDecision] + "…");

    private Decision BatchDecision(BatchRow batch, UnitResult result) => new(
        clock.GetUtcNow(), batch.Key.Module, null, 0, "Batch", batch.Key.BatchId, batch.UseCase, batch.Key.BatchId,
        result.Outcome, ReasonOf(result), result.Messages.Count,
        JsonSerializer.Serialize(new
        {
            status = result.BatchStatus, mode = batch.Mode, nodes = result.Nodes, relations = result.Relations, conflicts = result.Conflicts,
            reasons = result.Reasons.Take(5),
        }),
        Math.Max(1, batch.Staged));

    private static string? ReasonOf(UnitResult result) => result.Reasons switch
    {
        [] when result.Conflicts > 0 => $"{result.Conflicts} open conflict{(result.Conflicts == 1 ? "" : "s")}.",
        [] => null,
        [var reason] => reason,
        [var first, ..] => $"{first} (+{result.Reasons.Count - 1} more)",
    };

    /// <summary>The common fields of an inbox event, with its <c>ce_id</c>; read leniently when the body does not match its type.</summary>
    /// <param name="UseCaseId">The use case; null when the body names none, or one that is no GUID.</param>
    /// <param name="Source">The sub-source as sent; the effective source adds the module.</param>
    /// <param name="NodeId">The node, or the subject of a relation, whose state a single change echoes.</param>
    private sealed record Envelope(string? EventId, Guid? UseCaseId, string? Source, string? Actor, string? BatchId, string? NodeId = null)
    {
        /// <summary>Why a field cannot be kept (<see cref="GraphChange.InvalidText"/>); null when all can.</summary>
        public string? Invalid(string? eventType) =>
            GraphChange.InvalidText(EventId, $"The ce_id of {eventType}")
            ?? GraphChange.InvalidText(BatchId, $"The BatchId of {eventType} {EventId}")
            ?? GraphChange.InvalidText(Source, $"The Source of {eventType} {EventId}")
            ?? GraphChange.InvalidText(Actor, $"The Actor of {eventType} {EventId}")
            ?? GraphChange.InvalidText(NodeId, $"The NodeId or Subject of {eventType} {EventId}");

        /// <summary>The fields that can be kept; the others null.</summary>
        public Envelope Valid() => new(Keep(EventId), UseCaseId, Keep(Source), Keep(Actor), Keep(BatchId), Keep(NodeId));

        private static string? Keep(string? value) => GraphChange.InvalidText(value, string.Empty) is null ? value : null;

        public static Envelope Of(string? eventId, InboxEvent read) =>
            new(eventId, read.UseCaseId == Guid.Empty ? null : read.UseCaseId, read.Source, read.Actor, string.IsNullOrWhiteSpace(read.BatchId) ? null : read.BatchId,
                read switch { NodeEvent node => node.NodeId, RelationEvent relation => relation.Subject, _ => null });

        public static Envelope Peek(string? eventId, string body)
        {
            try
            {
                using var json = JsonDocument.Parse(body);
                if (json.RootElement.ValueKind != JsonValueKind.Object)
                    return new Envelope(eventId, null, null, null, null);
                // Case-insensitive, as GraphJson reads.
                var texts = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
                foreach (var property in json.RootElement.EnumerateObject())
                {
                    if (property.Value.ValueKind == JsonValueKind.String && !string.IsNullOrWhiteSpace(property.Value.GetString()))
                        texts.TryAdd(property.Name, property.Value.GetString()!);
                }
                return new Envelope(eventId, Guid.TryParse(texts.GetValueOrDefault("UseCaseId"), out var useCase) && useCase != Guid.Empty ? useCase : null,
                    texts.GetValueOrDefault("Source"), texts.GetValueOrDefault("Actor"), texts.GetValueOrDefault("BatchId"),
                    texts.GetValueOrDefault("NodeId") ?? texts.GetValueOrDefault("Subject"));
            }
            catch (JsonException)
            {
                return new Envelope(eventId, null, null, null, null);
            }
        }
    }

    /// <summary>An inbox message of a known type, read: its event, or why it could not be read.</summary>
    /// <param name="Envelope">Only the fields that can be kept.</param>
    /// <param name="Refused">
    /// Not read: the body is larger than <see cref="GraphJson.MaxMessageBytes"/>, or a field of the
    /// envelope cannot be kept. A batch stages it as its reason, so its body is never stored.
    /// </param>
    private sealed record ParsedMessage(InboxMessage Message, InboxEvent? Event, string? Error, Envelope Envelope, bool Refused = false)
    {
        public static ParsedMessage Read(InboxMessage message)
        {
            var parsed = TooLarge(message.Value)
                ? new ParsedMessage(message, null, $"The body of {message.EventType} is larger than {GraphJson.MaxMessageBytes} bytes.",
                    Envelope.Peek(message.EventId, message.Value), Refused: true)
                : ReadEvent(message);
            return parsed.Envelope.Invalid(message.EventType) is { } invalid
                ? parsed with { Event = null, Error = parsed.Refused ? parsed.Error : invalid, Envelope = parsed.Envelope.Valid(), Refused = true }
                : parsed;
        }

        private static bool TooLarge(string body) =>
            body.Length * 3L > GraphJson.MaxMessageBytes && Encoding.UTF8.GetByteCount(body) > GraphJson.MaxMessageBytes;

        private static ParsedMessage ReadEvent(InboxMessage message)
        {
            try
            {
                return GraphJson.DeserializeInbox(message.EventType, message.Value) is { } read
                    ? new ParsedMessage(message, read, null, Envelope.Of(message.EventId, read))
                    : new ParsedMessage(message, null, $"The body of {message.EventType} is null.", new Envelope(message.EventId, null, null, null, null));
            }
            catch (JsonException exception)
            {
                return new ParsedMessage(message, null, GraphChange.InvalidBody(message.EventType, message.Value, exception), Envelope.Peek(message.EventId, message.Value));
            }
        }
    }
}
