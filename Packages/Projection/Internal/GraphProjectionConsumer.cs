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
using Confluent.Kafka;
using Gaeco.UseCase.Projection;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Gaeco.Graph.Contracts;

namespace Gaeco.Graph.Projection.Internal;

/// <summary>The topics changed under the reader; it starts over and decides from the database where to read.</summary>
internal sealed class RestartException(string message, Exception? inner = null) : Exception(message, inner);

/// <summary>
/// Reads the state topics (<see cref="GraphTopics.Current(Guid)"/>) the client may read, which are the use
/// cases assigned to it, with <c>read_committed</c>, partition 0, from the positions stored in the database,
/// in batches, and tells when a topic is caught up.
/// </summary>
/// <remarks>
/// The reader subscribes to <see cref="GraphTopics.CurrentPattern"/>: the broker shows a client only the topics it may read, and the client looks at the topic list again every
/// <c>topic.metadata.refresh.interval.ms</c> (<see cref="TopicRefresh"/> unless the service sets it).
/// <see cref="TopicAssignments{TDbContext}"/> handles the topics assigned and revoked. A topic recreated
/// shorter than the read position fails the next fetch (offset out of range) and restarts the reader, which
/// then compares the topic id. The client's reports of a topic not available (also while no topic matches the
/// pattern) are logged at debug only.
/// </remarks>
internal sealed class GraphProjectionConsumer<TDbContext>(
    IServiceScopeFactory scopes,
    IOptions<GraphProjectionOptions> options,
    GraphProjectionProgressTracker progress,
    IUseCaseCleanupSignal cleanup,
    ILogger<GraphProjectionConsumer<TDbContext>> logger)
    : BackgroundService where TDbContext : DbContext
{
    /// <summary>The most messages applied in one transaction; a batch takes only what is fetched already.</summary>
    internal const int MaxBatchSize = 2000;

    /// <summary>The message bytes at which a batch ends.</summary>
    internal const int MaxBatchBytes = 16 * 1024 * 1024;

    /// <summary>How long a broker request may take, besides waiting behind a held fetch.</summary>
    private static readonly TimeSpan BrokerTimeout = TimeSpan.FromSeconds(10);

    /// <summary>How long the broker holds a fetch without data; it answers as soon as data arrives.</summary>
    private const int FetchWaitMs = 5000;

    private static readonly TimeSpan MaxDelay = TimeSpan.FromSeconds(60);

    /// <summary>How soon a topic assigned or withdrawn reaches the reader, unless the service sets the refresh.</summary>
    internal static readonly TimeSpan TopicRefresh = TimeSpan.FromSeconds(30);

    /// <summary>The heartbeat of the group membership, unless the service sets it; the session times out after 45 s.</summary>
    internal static readonly TimeSpan Heartbeat = TimeSpan.FromSeconds(10);

    /// <summary>The connection state of the reader's consumer, logged on change.</summary>
    private readonly KafkaConnectionLog _connection = new(logger, options.Value.ConsumerGroup ?? "graph projection");

    /// <summary>Failures in a row; reset once the reader saves.</summary>
    private int _failures;

    /// <summary>The topics of the current run.</summary>
    private TopicAssignments<TDbContext> _assignments = null!;

    /// <summary>The use cases hidden and deleted, across runs.</summary>
    private readonly HiddenUseCases _hidden = new();

    /// <summary>
    /// The consumer settings: the fetch sizes, the topic refresh and the heartbeat, then the service's
    /// <see cref="GraphProjectionOptions.ConfigureKafka"/>, then the settings of the reading rules, which the
    /// service therefore cannot change.
    /// </summary>
    internal static ConsumerConfig CreateConsumerConfig(GraphProjectionOptions options)
    {
        var config = new ConsumerConfig
        {
            // Small buffers: a batch ends at MaxBatchBytes, one fetch of the one partition fills it, and the
            // client keeps no more ahead.
            MaxPartitionFetchBytes = MaxBatchBytes,
            FetchMaxBytes = MaxBatchBytes,
            QueuedMaxMessagesKbytes = MaxBatchBytes / 1024,
            TopicMetadataRefreshIntervalMs = (int)TopicRefresh.TotalMilliseconds,
            HeartbeatIntervalMs = (int)Heartbeat.TotalMilliseconds,
        };
        options.ConfigureKafka?.Invoke(config);

        config.BootstrapServers = options.BootstrapServers;
        config.GroupId = options.ConsumerGroup;
        config.ClientId = options.ConsumerGroup;
        config.IsolationLevel = IsolationLevel.ReadCommitted;
        // A topic assigned or revoked leaves the others as they are.
        config.PartitionAssignmentStrategy = PartitionAssignmentStrategy.CooperativeSticky;
        // The broker's offsets only feed the lag display; the start positions come from the database.
        config.EnableAutoCommit = true;
        config.EnableAutoOffsetStore = false;
        // Start positions come from the database; a position outside the partition fails and is read anew.
        config.AutoOffsetReset = AutoOffsetReset.Error;
        // The end of the committed data: the catch-up rule.
        config.EnablePartitionEof = true;
        // Fetch again at once when the local queue has room, not after the default 1 s.
        config.FetchQueueBackoffMs = 0;
        config.FetchWaitMaxMs = FetchWaitMs;
        return config;
    }

    protected override Task ExecuteAsync(CancellationToken stoppingToken) => Task.Run(async () =>
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await ConsumeAsync(stoppingToken);
            }
            catch (Exception ex) when (!stoppingToken.IsCancellationRequested)
            {
                // 1, 2, 4 ... 60 s, for restarts in a row as well.
                var delay = TimeSpan.FromSeconds(Math.Min(MaxDelay.TotalSeconds, Math.Pow(2, Math.Min(_failures++, 6))));
                progress.SetError(ex.Message);
                // Not caught up while the reader is down.
                progress.Restart();
                if (ex is RestartException)
                    logger.LogWarning(ex.InnerException, "{Reason} Restarting the graph projection reader in {Delay} s.", ex.Message, delay.TotalSeconds);
                else
                    logger.LogError(ex, "The graph projection reader failed ({Error}); restarting in {Delay} s.", ex.Message, delay.TotalSeconds);
                await Task.Delay(delay, stoppingToken);
            }
        }
    }, stoppingToken);

    private async Task ConsumeAsync(CancellationToken ct)
    {
        progress.Restart();
        var config = CreateConsumerConfig(options.Value);
        var requestTimeout = BrokerTimeout + TimeSpan.FromMilliseconds(FetchWaitMs);
        using var consumer = new ConsumerBuilder<string?, byte[]?>(config)
            .SetLogHandler(_connection.OnLog)
            .SetErrorHandler((client, error) =>
            {
                // A deleted topic is revoked by the group; the report says nothing about the connection.
                if (IsTopicGone(error.Code) && !error.IsFatal)
                    logger.LogDebug("Graph state topics: {Reason}.", error.Reason);
                else
                    _connection.OnError(client, error);
            })
            .SetPartitionsAssignedHandler((client, partitions) => _assignments.OnAssigned(client, partitions))
            .SetPartitionsRevokedHandler((_, partitions) => _assignments.OnRevoked(partitions.Select(p => p.TopicPartition)))
            .SetPartitionsLostHandler((_, partitions) => _assignments.OnRevoked(partitions.Select(p => p.TopicPartition)))
            .Build();
        try
        {
            // On the consumer's connection, with its login and its handlers; disposed before the consumer.
            using var admin = new DependentAdminClientBuilder(consumer.Handle).Build();
            _assignments = new TopicAssignments<TDbContext>(scopes, progress, logger, _connection, admin, _hidden, cleanup, requestTimeout, Saved, ct);
            await _assignments.HideInvisibleAsync();
            consumer.Subscribe(GraphTopics.CurrentPattern);
            await ReadAsync(consumer, ct);
        }
        finally
        {
            consumer.Close();
        }
    }

    /// <summary>Reads until cancelled or until a failure restarts the reader.</summary>
    private async Task ReadAsync(IConsumer<string?, byte[]?> consumer, CancellationToken ct)
    {
        ErrorCode? lastError = null;
        while (true)
        {
            ct.ThrowIfCancellationRequested();
            await AfterRebalanceAsync(consumer, ct);

            ConsumeResult<string?, byte[]?>? first;
            try
            {
                first = consumer.Consume(TimeSpan.FromSeconds(1));
            }
            catch (ConsumeException ex) when (!ex.Error.IsFatal)
            {
                lastError = OnConsumeError(ex, lastError);
                continue;
            }
            lastError = null;
            _assignments.StartBatch();
            await AfterRebalanceAsync(consumer, ct);
            if (first is null)
            {
                // Commit markers and aborted messages consumed after the last batch move the position too.
                await CheckEndsAsync(consumer, _assignments.Topics.Values.Where(t => !t.AtEnd).ToList(), ct);
                continue;
            }

            _connection.Reachable();
            if (!first.IsPartitionEOF)
            {
                var (batch, eof, error) = ReadBatch(consumer, first);
                // Revoked and assigned again inside the batch: its messages fetched before would move the new position past unread ones.
                if (batch.FirstOrDefault(r => _assignments.IsRead(r.Topic, r.Partition) && _assignments.RevokedInBatch(r.Topic)) is { } stale)
                    throw new RestartException($"{stale.Topic} was assigned again while a batch was read.");
                // A message of a topic revoked meanwhile, or of a partition the reader does not read, is not applied.
                batch.RemoveAll(r => !_assignments.IsRead(r.Topic, r.Partition));
                var read = batch.Count > 0 ? await ApplyAsync(consumer, batch, ct) : [];
                // The client reports an error once: the one fetched behind the batch counts now.
                if (error is not null)
                {
                    if (error.Error.IsFatal)
                        ExceptionDispatchInfo.Throw(error);
                    lastError = OnConsumeError(error, lastError);
                    continue;
                }
                // The end event comes only with the next, empty fetch answer; the fetched end tells now.
                await CheckEndsAsync(consumer, read.Where(t => t.Name != eof?.Topic).ToList(), ct);
                first = eof;
            }
            if (first is not null && _assignments.IsRead(first.Topic, first.Partition))
                await AtEndAsync(consumer, _assignments.Topics[first.Topic], first.Offset.Value, ct);
        }
    }

    /// <summary>Handles what the rebalance handlers left; a topic assigned at its end is caught up at once.</summary>
    private async Task AfterRebalanceAsync(IConsumer<string?, byte[]?> consumer, CancellationToken ct)
    {
        // Nothing to read: the end event would come only when the broker gives up waiting for data.
        foreach (var topic in await _assignments.AfterRebalanceAsync(consumer))
            await AtEndAsync(consumer, topic, topic.Next, ct);
    }

    /// <summary>
    /// Restarts the reader for a read position outside its partition; logs a topic that is gone at debug
    /// (the group revokes it) and any other error once in a row, and returns its code.
    /// </summary>
    private ErrorCode OnConsumeError(ConsumeException ex, ErrorCode? lastError)
    {
        if (ex.Error.Code is ErrorCode.Local_AutoOffsetReset or ErrorCode.OffsetOutOfRange or ErrorCode.Local_LogTruncation)
            throw new RestartException($"A read position is outside its partition ({ex.Error.Reason}).", ex);
        if (IsTopicGone(ex.Error.Code))
            logger.LogDebug("Reading the graph state topics: {Reason}.", ex.Error.Reason);
        else if (lastError != ex.Error.Code)
            logger.LogWarning("Reading the graph state topics: {Reason}.", ex.Error.Reason);
        return ex.Error.Code;
    }

    /// <summary>
    /// <paramref name="first"/> and what is fetched after it, without waiting, up to
    /// <see cref="MaxBatchSize"/> messages or <see cref="MaxBatchBytes"/>; and the end of a partition or
    /// an error if one was read, which ends the batch.
    /// </summary>
    internal static (List<ConsumeResult<string?, byte[]?>> Batch, ConsumeResult<string?, byte[]?>? Eof, ConsumeException? Error) ReadBatch(
        IConsumer<string?, byte[]?> consumer, ConsumeResult<string?, byte[]?> first)
    {
        var batch = new List<ConsumeResult<string?, byte[]?>> { first };
        long bytes = first.Message.Value?.Length ?? 0;
        while (batch.Count < MaxBatchSize && bytes < MaxBatchBytes)
        {
            ConsumeResult<string?, byte[]?>? next;
            try
            {
                next = consumer.Consume(TimeSpan.Zero);
            }
            catch (ConsumeException ex)
            {
                return (batch, null, ex);
            }
            if (next is null)
                break;
            if (next.IsPartitionEOF)
                return (batch, next, null);
            batch.Add(next);
            bytes += next.Message.Value?.Length ?? 0;
        }
        return (batch, null, null);
    }

    /// <summary>Applies a batch, which may span several topics, in one transaction; returns its topics.</summary>
    private async Task<List<TopicState>> ApplyAsync(IConsumer<string?, byte[]?> consumer, List<ConsumeResult<string?, byte[]?>> batch, CancellationToken ct)
    {
        var timer = Stopwatch.StartNew();
        var parts = batch.GroupBy(r => r.Topic, StringComparer.Ordinal).Select(g =>
        {
            var topic = _assignments.Topics[g.Key];
            var messages = g.Select(r => GraphMessage.Decode(r, logger)).OfType<GraphMessage>().ToList();
            return (Topic: topic, Batch: new TopicBatch(topic.Name, topic.Next, g.Last().Offset.Value + 1, messages), Count: g.Count());
        }).ToList();
        // Read past the end: not caught up until the saved position reaches the end again.
        foreach (var (topic, _, _) in parts)
            Report(consumer, topic, caughtUp: false);

        await using (var scope = scopes.CreateAsyncScope())
            await scope.ServiceProvider.GetRequiredService<GraphProjector<TDbContext>>().ApplyAsync(parts.Select(p => p.Batch).ToList(), ct);
        if (logger.IsEnabled(LogLevel.Information))
        {
            logger.LogInformation("Graph projection applied {Count} messages ({Tombstones} tombstones) in {Elapsed} ms: {Topics}.",
                batch.Count, batch.Count(r => r.Message.Value is null), (long)timer.Elapsed.TotalMilliseconds,
                string.Join(", ", parts.Select(p => $"{p.Topic.Name} {p.Count}")));
        }

        foreach (var (topic, part, _) in parts)
        {
            (topic.Next, topic.AtEnd) = (part.Next, false);
            topic.MessagesRead |= topic.Rebuilding;
            StoreForMonitoring(consumer, topic.Name, topic.Next);
            Report(consumer, topic, caughtUp: false);
        }
        Saved();
        return parts.Select(p => p.Topic).ToList();
    }

    /// <summary>
    /// The end of the topic if the reader has consumed up to the high watermark of the last fetch answer
    /// (with <c>read_committed</c> reachable only without an open transaction); otherwise null.
    /// </summary>
    private static long? FetchedEnd(IConsumer<string?, byte[]?> consumer, string topic)
    {
        var partition = new TopicPartition(topic, 0);
        var high = consumer.GetWatermarkOffsets(partition).High;
        var position = consumer.Position(partition);
        return !high.IsSpecial && !position.IsSpecial && position.Value == high.Value ? high.Value : null;
    }

    /// <summary>Takes the end of each topic the reader has consumed up to the high watermark of the last fetch answer.</summary>
    private async Task CheckEndsAsync(IConsumer<string?, byte[]?> consumer, List<TopicState> topics, CancellationToken ct)
    {
        foreach (var topic in topics)
        {
            if (FetchedEnd(consumer, topic.Name) is { } end)
                await AtEndAsync(consumer, topic, end, ct);
        }
    }

    /// <summary>
    /// The end of the committed data of a topic: caught up once the end is the saved position, a rebuild has
    /// deleted the rows not on the topic, and the handlers are told.
    /// </summary>
    private async Task AtEndAsync(IConsumer<string?, byte[]?> consumer, TopicState topic, long end, CancellationToken ct)
    {
        // The end event of an end the reader has taken already.
        if (topic.AtEnd && topic.Next == end)
            return;
        topic.AtEnd = true;

        await using var scope = scopes.CreateAsyncScope();
        var projector = scope.ServiceProvider.GetRequiredService<GraphProjector<TDbContext>>();
        if (topic.Next != end)
        {
            // Only commit markers and aborted messages lie between.
            await projector.SavePositionAsync(topic.Name, topic.Next, end, ct);
            topic.Next = end;
        }
        if (topic.Rebuilding)
        {
            if (!await projector.FinishRebuildAsync(topic.Name, end, topic.MessagesRead, ct))
            {
                // Logged once per end: the same end again returns above.
                logger.LogWarning("{Topic} holds no message; the graph projection keeps the rows of its use case and waits for messages.", topic.Name);
                Report(consumer, topic, caughtUp: false);
                Saved();
                return;
            }
            (topic.Rebuilding, topic.MessagesRead) = (false, false);
            logger.LogInformation("Read {Topic} anew up to its end; the rows not on it are deleted.", topic.Name);
        }
        await projector.CaughtUpAsync(topic.Name, ct);
        StoreForMonitoring(consumer, topic.Name, end);
        Report(consumer, topic, caughtUp: true);
        Saved();
    }

    private void Report(IConsumer<string?, byte[]?> consumer, TopicState topic, bool caughtUp) =>
        progress.Set(topic.Name, topic.Next, Pending(consumer, topic.Name, topic.Next), topic.Rebuilding, caughtUp);

    /// <summary>The reader saved: it works again.</summary>
    private void Saved()
    {
        _failures = 0;
        progress.SetError(null);
    }

    /// <summary>Stores the read position; the client commits it to the consumer group, for monitoring only.</summary>
    private static void StoreForMonitoring(IConsumer<string?, byte[]?> consumer, string topic, long next)
    {
        try
        {
            consumer.StoreOffset(new TopicPartitionOffset(topic, 0, next));
        }
        catch (KafkaException)
        {
            // The database position is what counts.
        }
    }

    /// <summary>The client's cached end of the partition minus <paramref name="position"/>; null while it knows no end.</summary>
    private static long? Pending(IConsumer<string?, byte[]?> consumer, string topic, long position) =>
        consumer.GetWatermarkOffsets(new TopicPartition(topic, 0)).High is { IsSpecial: false } high ? high.Value - position : null;

    private static bool IsTopicGone(ErrorCode code) =>
        code is ErrorCode.UnknownTopicOrPart or ErrorCode.UnknownTopicId or ErrorCode.Local_UnknownPartition or ErrorCode.Local_UnknownTopic;
}
