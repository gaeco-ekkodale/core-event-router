// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Collections.Concurrent;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Gaeco.EventRouter.Api.Data;
using Gaeco.EventRouter.Api.Graph;
using Gaeco.EventRouter.Api.Options;
using Gaeco.EventRouter.Api.Routing;
using Gaeco.Graph.Contracts;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;

namespace Gaeco.EventRouter.Api.Kafka;

/// <summary>
/// The routing loop: reads every inbox (every topic under <see cref="GraphTopics.InboxPrefix"/>; the
/// module is the rest of its name) with <c>read_committed</c> and hands what it read to
/// <see cref="RouterProcessor"/>; between reads it takes deleted use cases out of the graph, fans out
/// changed access rights, rejects batches that can never complete, applies the batches that are
/// complete and runs the work the debug API queued.
/// </summary>
/// <remarks>
/// <para>
/// A step reads the database only when it is due (<see cref="DueSteps"/>), and the expiry at its
/// deadline: an idle loop waits for messages and touches nothing else.
/// </para>
/// <para>
/// The database holds where the router stands in each inbox and the topic's id, written in the
/// transaction of what it read, and at the end of an inbox its end, past the commit markers. An inbox
/// that was recreated (another id), or whose saved position lies outside it, is read from its start: single changes and staged events are applied once by their
/// <c>ce_id</c>. If a step fails, the loop goes back to the saved positions, forgets the graph in
/// memory and retries with a growing pause.
/// </para>
/// <para>
/// The router owns the inbox settings: when it starts and whenever it discovers an inbox, it corrects
/// them to <see cref="GraphTopics.InboxConfigs"/>; an inbox is never compacted.
/// </para>
/// <para>
/// The inbox order holds between batches and single changes: a read ends after a
/// <c>BatchCompleted</c>, and nothing is read while a completed batch waits to be applied, so a single
/// change never overtakes a batch completed before it.
/// </para>
/// <para>
/// A change is only checked against projections that have caught up: while one of them is behind or
/// rebuilding (at the start, or while a guideline upload arrives), the inboxes are paused and no batch
/// is applied, so a change about a classification that is just arriving is not rejected. Batches stay
/// staged meanwhile, however long that takes.
/// </para>
/// </remarks>
public sealed class InboxConsumer(
    IServiceScopeFactory scopes,
    IOptions<KafkaOptions> kafka,
    IOptions<RouterOptions> router,
    RouterProcessor processor,
    IMessageSender sender,
    RouterWork work,
    DueSteps due,
    RouterActivity activity,
    IRulePreparer rules,
    ILogger<InboxConsumer> logger) : BackgroundService
{
    private static readonly TimeSpan MaxBackoff = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan BrokerTimeout = TimeSpan.FromSeconds(10);

    /// <summary>How long the loop waits before it checks a completed batch again that had to wait.</summary>
    private static readonly TimeSpan ReadyBatchesPause = TimeSpan.FromMilliseconds(200);

    // The id of every inbox read so far, saved with its position; the inboxes whose settings were checked.
    private readonly ConcurrentDictionary<string, string?> _topicIds = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, bool> _checked = new(StringComparer.Ordinal);
    private IAdminClient? _admin;

    // The start positions of an assignment could not be read; the loop recovers before it reads on.
    private bool _startFailed;

    /// <summary>The connection state of the inbox consumer and its admin client, logged on change.</summary>
    private readonly KafkaConnectionLog _connection = new(logger, kafka.Value.ConsumerGroup("inbox"));

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await Task.Yield();
        activity.SetPhase(RouterPhase.Bootstrapping, "Initializing the state producer");
        await InitializeSenderAsync(stoppingToken);
        activity.SetPhase(RouterPhase.Bootstrapping, "Reading the conflict ids");
        await processor.ResetGraphAsync(stoppingToken);
        await Task.Run(() => Consume(stoppingToken), stoppingToken);
    }

    /// <summary>
    /// Initializes the state producer before anything else, also while the projections are behind and
    /// nothing is sent: a transaction a crashed router left open is aborted at once instead of holding
    /// back the readers of the state topics until the broker's timeout. On failure the first
    /// transaction tries again.
    /// </summary>
    private async Task InitializeSenderAsync(CancellationToken stoppingToken)
    {
        try
        {
            await sender.InitializeAsync(stoppingToken);
        }
        catch (Exception exception) when (exception is not OperationCanceledException || !stoppingToken.IsCancellationRequested)
        {
            logger.LogWarning(exception, "Initializing the state producer failed; the first transaction tries again.");
        }
    }

    /// <summary>
    /// The settings of the admin client that reads the inboxes' ids, settings and offsets, on a connection
    /// of its own: on the consumer's, a request waits behind the fetch the broker holds open.
    /// </summary>
    internal static AdminClientConfig AdminConfig(KafkaOptions kafka)
    {
        var config = new AdminClientConfig { BootstrapServers = kafka.Address, ClientId = kafka.ConsumerGroup("inbox") };
        kafka.ApplyLogin(config);
        return config;
    }

    /// <summary>The settings the inboxes are read with.</summary>
    internal static ConsumerConfig ConsumerConfig(KafkaOptions kafka)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = kafka.Address,
            GroupId = kafka.ConsumerGroup("inbox"),
            // The broker's offsets only feed the lag display; the start positions come from the database.
            EnableAutoCommit = true,
            EnableAutoOffsetStore = false,
            // At the end of an inbox the stored position moves past the commit marker, so the lag shows 0.
            EnablePartitionEof = true,
            // An aborted batch is never seen; a reader stops at the first open transaction.
            IsolationLevel = IsolationLevel.ReadCommitted,
            // The start positions come from the database; a position the topic lost reads it again.
            AutoOffsetReset = AutoOffsetReset.Earliest,
            // Notices the inbox of a module that sends for the first time.
            TopicMetadataRefreshIntervalMs = 10_000,
            MaxPartitionFetchBytes = KafkaOptions.MessageMaxBytes,
            FetchMaxBytes = KafkaOptions.MessageMaxBytes,
            FetchMinBytes = 1,
            // The broker answers a fetch as soon as data arrives; the wait only bounds an empty answer.
            FetchWaitMaxMs = 5000,
            // Read ahead outside the managed heap: a few reads of Router:ReadSize are enough.
            QueuedMaxMessagesKbytes = 32 * 1024,
        };
        kafka.ApplyLogin(config);
        return config;
    }

    private void Consume(CancellationToken stoppingToken)
    {
        using var consumer = new ConsumerBuilder<string?, string>(ConsumerConfig(kafka.Value))
            .SetPartitionsAssignedHandler(AssignedPositions)
            .SetLogHandler(_connection.OnLog)
            .SetErrorHandler(_connection.OnError)
            .Build();
        using var admin = new AdminClientBuilder(AdminConfig(kafka.Value))
            .SetLogHandler(_connection.OnLog)
            .SetErrorHandler(_connection.OnError)
            .Build();
        _admin = admin;
        consumer.Subscribe(GraphTopics.InboxPattern);

        var paused = false;
        var failures = 0;
        var recover = false;
        while (!stoppingToken.IsCancellationRequested)
        {
            if (!rules.IsReady(out var detail))
            {
                if (!paused && consumer.Assignment.Count > 0)
                {
                    consumer.Pause(consumer.Assignment);
                    paused = true;
                }
                activity.SetPhase(RouterPhase.WaitingForProjections, detail);
                // Keeps the group membership alive. A message read before the partition was paused is
                // read again once the projections caught up.
                var early = ConsumeOne(consumer, TimeSpan.FromMilliseconds(500));
                if (early is { IsPartitionEOF: false, Message: not null })
                    consumer.Seek(early.TopicPartitionOffset);
                continue;
            }
            if (paused)
            {
                consumer.Resume(consumer.Assignment);
                paused = false;
            }
            if (activity.Phase != RouterPhase.Retrying)
                activity.SetPhase(RouterPhase.Routing);

            List<InboxMessage> read = [];
            Dictionary<TopicPartition, long> positions = [];
            List<InboxPosition> ends = [];
            try
            {
                if (recover || _startFailed)
                {
                    Recover(consumer, stoppingToken);
                    (recover, _startFailed) = (false, false);
                }
                Step(() => processor.SendPendingAsync(stoppingToken));
                while (work.TryTake(out var queued))
                    Step(() => queued(processor, stoppingToken));
                if (due.Take(RouterSteps.UseCaseDeletions))
                    Step(() => processor.ProcessUseCaseDeletionsAsync(stoppingToken));
                if (due.Take(RouterSteps.RightsChanges))
                    Step(() => processor.ProcessRightsChangesAsync(stoppingToken));
                Step(() => processor.ExpireStagingAsync(stoppingToken));
                if (due.Take(RouterSteps.ReadyBatches))
                    Step(() => processor.ProcessReadyBatchesAsync(stoppingToken));
                if (due.IsDue(RouterSteps.ReadyBatches))
                {
                    // A completed batch waits (the rules moved while it was checked, or a projection is
                    // behind): what is read now would overtake it.
                    stoppingToken.WaitHandle.WaitOne(ReadyBatchesPause);
                    continue;
                }

                (read, positions, ends) = ReadMessages(consumer, stoppingToken);
                if (_startFailed)
                    throw new InvalidOperationException("The start positions of newly assigned inboxes could not be read; what was read is read again.");
                if (read.Count > 0)
                    Step(() => processor.ProcessMessagesAsync(read, stoppingToken));
                Step(() => processor.SaveInboxEndsAsync(ends, stoppingToken));
                StoreForMonitoring(consumer, positions);
                if (due.Take(RouterSteps.ReadyBatches))
                    Step(() => processor.ProcessReadyBatchesAsync(stoppingToken));
                failures = 0;
                activity.SetPhase(RouterPhase.Routing);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception exception)
            {
                // Every step looks again, as after a start.
                due.Set(RouterSteps.All);
                failures++;
                var delay = TimeSpan.FromSeconds(Math.Min(MaxBackoff.TotalSeconds, Math.Pow(2, failures - 1)));
                logger.LogError(exception, "A routing step failed ({Count} inbox messages read); retrying in {Delay}.", read.Count, delay);
                activity.Failed(exception.Message);
                stoppingToken.WaitHandle.WaitOne(delay);
                // Before anything else, also if it fails now: the next round reads only from the saved positions.
                recover = true;
            }
        }
        consumer.Close();
    }

    private static void Step(Func<Task> step) => step().GetAwaiter().GetResult();

    /// <summary>
    /// After a failed step the graph in memory may be ahead of the database, and the consumer ahead of
    /// the positions saved: both go back to what the database holds. Throws if that fails; the loop
    /// then tries again before it reads anything.
    /// </summary>
    private void Recover(IConsumer<string?, string> consumer, CancellationToken cancellationToken)
    {
        foreach (var position in StartPositions(consumer, consumer.Assignment))
            consumer.Seek(position);
        processor.ResetGraphAsync(cancellationToken).GetAwaiter().GetResult();
    }

    /// <summary>
    /// Where newly assigned inboxes are read from (<see cref="StartPositions"/>). If that cannot be read,
    /// e.g. while the database is unreachable, they start where the consumer group stands, and the loop
    /// discards what it reads and recovers before it reads on; an exception here would leave the
    /// consumer without the inboxes until the next rebalance.
    /// </summary>
    private IEnumerable<TopicPartitionOffset> AssignedPositions(IConsumer<string?, string> consumer, List<TopicPartition> partitions)
    {
        try
        {
            return StartPositions(consumer, partitions);
        }
        catch (Exception exception)
        {
            logger.LogError(exception, "The start positions of the inboxes {Inboxes} could not be read; the loop reads them again before it goes on.",
                string.Join(", ", partitions.Select(p => p.Topic).Distinct(StringComparer.Ordinal)));
            _startFailed = true;
            return partitions.Select(p => new TopicPartitionOffset(p, Offset.Unset));
        }
    }

    /// <summary>
    /// The messages fetched, up to <see cref="RouterOptions.ReadSize"/> and up to the first
    /// <c>BatchCompleted</c>, which the loop applies before it reads on; per partition the position
    /// after them: after the last message read, or the end of the partition once it is reached; and
    /// the ends reached.
    /// </summary>
    private (List<InboxMessage> Read, Dictionary<TopicPartition, long> Positions, List<InboxPosition> Ends) ReadMessages(
        IConsumer<string?, string> consumer, CancellationToken stoppingToken)
    {
        var read = new List<InboxMessage>();
        var positions = new Dictionary<TopicPartition, long>();
        var ends = new Dictionary<TopicPartition, InboxPosition>();
        var result = ConsumeOne(consumer, TimeSpan.FromMilliseconds(500));
        while (result is not null && !stoppingToken.IsCancellationRequested)
        {
            if (result.IsPartitionEOF)
            {
                positions[result.TopicPartition] = result.Offset.Value;
                ends[result.TopicPartition] = new InboxPosition(
                    result.Topic, result.Partition.Value, result.Offset.Value, _topicIds.GetValueOrDefault(result.Topic));
            }
            else if (result.Message is not null)
            {
                read.Add(ToInboxMessage(result, _topicIds.GetValueOrDefault(result.Topic)));
                positions[result.TopicPartition] = result.Offset.Value + 1;
                if (read[^1].EventType == GraphEventTypes.BatchCompleted)
                    break;
            }
            if (read.Count >= router.Value.ReadSize)
                break;
            result = ConsumeOne(consumer, TimeSpan.Zero);
        }
        return (read, positions, [.. ends.Values]);
    }

    /// <summary>A message of an inbox as the router processes it; the module is the rest of the topic name.</summary>
    internal static InboxMessage ToInboxMessage(ConsumeResult<string?, string> result, string? topicId) => new(
        GraphTopics.ModuleOfInbox(result.Topic) ?? result.Topic,
        result.Topic,
        result.Partition.Value,
        result.Offset.Value,
        result.Message.Key,
        result.Message.Value ?? string.Empty,
        InboxMessage.ReadHeaders(result.Message.Headers))
    {
        TopicId = topicId,
    };

    /// <summary>
    /// The next message, or null. A broker error that does not stop the consumer is logged and passed
    /// over, e.g. while no module has an inbox yet: the pattern then matches no topic.
    /// </summary>
    private ConsumeResult<string?, string>? ConsumeOne(IConsumer<string?, string> consumer, TimeSpan timeout)
    {
        try
        {
            var result = consumer.Consume(timeout);
            if (result is not null)
                _connection.Reachable();
            return result;
        }
        catch (ConsumeException exception) when (!exception.Error.IsFatal)
        {
            if (exception.Error.Code == ErrorCode.UnknownTopicOrPart)
                logger.LogDebug("No inbox yet: {Reason}", exception.Error.Reason);
            else
                logger.LogWarning(exception, "Reading the inboxes: {Reason}", exception.Error.Reason);
            return null;
        }
    }

    /// <summary>
    /// Where each inbox is read from: the position saved in the database, if it belongs to the topic
    /// as it is now (the same topic id, within its offsets); otherwise its start. Corrects the settings
    /// of inboxes not checked yet.
    /// </summary>
    private List<TopicPartitionOffset> StartPositions(IConsumer<string?, string> consumer, List<TopicPartition> partitions)
    {
        var topics = partitions.Select(p => p.Topic).Distinct(StringComparer.Ordinal).ToList();
        CheckInboxes(topics);

        using var scope = scopes.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<RouterDbContext>();
        var stored = db.InboxCheckpoints.AsNoTracking()
            .Where(c => topics.Contains(c.Topic))
            .ToList()
            .ToDictionary(c => (c.Topic, c.Partition));

        logger.LogInformation("Reading the inboxes {Inboxes}.", string.Join(", ", topics));
        var bounds = stored.Count > 0 ? Bounds(partitions) : [];
        return partitions.Select(p => new TopicPartitionOffset(p, StartOf(p, stored.GetValueOrDefault((p.Topic, p.Partition.Value)), bounds))).ToList();
    }

    private Offset StartOf(TopicPartition partition, InboxCheckpoint? stored, Dictionary<TopicPartition, (long Low, long High)> bounds)
    {
        if (stored is null)
            return Offset.Beginning;
        var topicId = _topicIds.GetValueOrDefault(partition.Topic);
        if (stored.TopicId is not null && topicId is not null && stored.TopicId != topicId)
        {
            logger.LogWarning("Inbox {Topic} was recreated (topic id {Stored}, now {Current}); reading it from its start.", partition.Topic, stored.TopicId, topicId);
            return Offset.Beginning;
        }
        if (!bounds.TryGetValue(partition, out var bound))
        {
            logger.LogWarning("The offsets of inbox {Topic} [{Partition}] could not be read; going on at the saved position.", partition.Topic, partition.Partition.Value);
        }
        else if (stored.NextOffset < bound.Low || stored.NextOffset > bound.High)
        {
            logger.LogWarning("Inbox {Topic} [{Partition}] holds {Low} to {High}, the router stands at {Offset}; reading it from its start.",
                partition.Topic, partition.Partition.Value, bound.Low, bound.High, stored.NextOffset);
            return Offset.Beginning;
        }
        return new Offset(stored.NextOffset);
    }

    /// <summary>The first and the end offset of each partition, through the admin client; without those it could not read (logged).</summary>
    private Dictionary<TopicPartition, (long Low, long High)> Bounds(IReadOnlyCollection<TopicPartition> partitions)
    {
        if (_admin is null || partitions.Count == 0)
            return [];
        try
        {
            var lows = Offsets(_admin, partitions, OffsetSpec.Earliest());
            var highs = Offsets(_admin, partitions, OffsetSpec.Latest());
            _connection.Reachable();
            return lows.Where(l => highs.ContainsKey(l.Key)).ToDictionary(l => l.Key, l => (l.Value, highs[l.Key]));
        }
        catch (Exception exception) when (exception is KafkaException or ListOffsetsException)
        {
            logger.LogWarning("The offsets of the inboxes {Inboxes} could not be read ({Reason}).",
                string.Join(", ", partitions.Select(p => p.Topic).Distinct(StringComparer.Ordinal)), exception.Message);
            return [];
        }
    }

    private static Dictionary<TopicPartition, long> Offsets(IAdminClient admin, IReadOnlyCollection<TopicPartition> partitions, OffsetSpec spec) =>
        admin.ListOffsetsAsync(partitions.Select(p => new TopicPartitionOffsetSpec { TopicPartition = p, OffsetSpec = spec }),
                new ListOffsetsOptions { RequestTimeout = BrokerTimeout, IsolationLevel = IsolationLevel.ReadUncommitted })
            .GetAwaiter().GetResult()
            .ResultInfos.Select(r => r.TopicPartitionOffsetError)
            .ToDictionary(r => r.TopicPartition, r => r.Offset.Value);

    /// <summary>
    /// Reads the ids of the assigned inboxes, as one may have been recreated since, and corrects the
    /// settings of those not checked yet; a refusal is logged, not thrown.
    /// </summary>
    private void CheckInboxes(IReadOnlyList<string> topics)
    {
        if (topics.Count == 0 || _admin is null)
            return;
        try
        {
            var described = _admin.DescribeTopicsAsync(TopicCollection.OfTopicNames(topics), new DescribeTopicsOptions { RequestTimeout = BrokerTimeout })
                .GetAwaiter().GetResult();
            foreach (var topic in described.TopicDescriptions)
                _topicIds[topic.Name] = topic.Error.IsError ? null : topic.TopicId.ToString();
            _connection.Reachable();
        }
        catch (Exception exception) when (exception is KafkaException or DescribeTopicsException)
        {
            logger.LogWarning(exception, "The ids of the inboxes {Inboxes} could not be read.", string.Join(", ", topics));
        }

        var fresh = topics.Where(t => !_checked.ContainsKey(t)).ToList();
        if (fresh.Count == 0)
            return;
        try
        {
            TopicConfigs.CorrectAsync(_admin, fresh, GraphTopics.InboxConfigs, logger).GetAwaiter().GetResult();
            foreach (var topic in fresh)
                _checked[topic] = true;
        }
        catch (KafkaException exception)
        {
            logger.LogWarning(exception, "The settings of the inboxes {Inboxes} could not be checked; trying again with the next assignment.", string.Join(", ", fresh));
        }
    }

    /// <summary>
    /// Stores the positions of what is saved; the client commits them to the consumer group, for
    /// monitoring only: the database is what counts.
    /// </summary>
    private void StoreForMonitoring(IConsumer<string?, string> consumer, Dictionary<TopicPartition, long> positions)
    {
        foreach (var (partition, next) in positions)
        {
            try
            {
                consumer.StoreOffset(new TopicPartitionOffset(partition, next));
            }
            catch (KafkaException exception)
            {
                // Revoked meanwhile.
                logger.LogDebug("Could not store the position of inbox {Topic} for monitoring: {Reason}", partition.Topic, exception.Error.Reason);
            }
        }
    }
}
