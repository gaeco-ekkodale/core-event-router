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
using System.Globalization;
using System.Text;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Gaeco.EventRouter.Api.Options;
using Gaeco.EventRouter.Api.Routing;
using Gaeco.Graph.Contracts;
using Microsoft.Extensions.Options;

namespace Gaeco.EventRouter.Api.Kafka;

/// <summary>What the debug UI asks the broker: metadata, offsets and settings, never messages.</summary>
public interface IBrokerView
{
    /// <summary>The partitions of the inboxes and of the router's outputs, with their end offsets.</summary>
    Task<IReadOnlyList<(string Topic, int Partition, long End)>> EndsAsync();

    /// <summary>
    /// One round over every topic under <see cref="BrokerSnapshot.Prefix"/> and every consumer group
    /// reading them. What the broker refuses is reported per topic or group, not thrown.
    /// </summary>
    Task<BrokerSnapshot> SnapshotAsync(CancellationToken cancellationToken);
}

/// <summary>What the broker says about the rights on a topic.</summary>
public interface IAclView
{
    /// <summary>
    /// Every ACL that applies to the topic: literal, prefixed and wildcard, for every principal. Throws a
    /// <see cref="KafkaException"/> when the broker refuses, e.g. <see cref="ErrorCode.SecurityDisabled"/> on a broker
    /// without authorization.
    /// </summary>
    Task<IReadOnlyList<AclBinding>> DescribeTopicAclsAsync(string topic, CancellationToken cancellationToken);
}

/// <summary>
/// Sends the router's messages to the state topics with the one transactional producer of the router
/// (<see cref="KafkaOptions.StateTransactionalId"/>): Kafka lets only one producer with that id write at
/// a time, and a transaction it leaves open is aborted when the next one starts. Every message carries
/// the CloudEvents headers, tombstones included. A state topic is created, or corrected, compacted with
/// one partition when its use case is upserted (<see cref="StateTopicHandler"/>) and before its first
/// message. Also asks the broker what the debug UI shows about the
/// gaeco topics and their readers, and who may read a state topic (<see cref="IAclView"/>).
/// </summary>
/// <remarks>
/// A commit that fails retriably is committed again, a bounded number of times within the transaction
/// timeout. A transaction that requires an abort is aborted. A fatal error, a failed abort or a commit
/// still failing after its retries drop the producer; the next transaction starts a new one. The
/// outcome of that transaction is unknown. Every failure is thrown: the caller records nothing and
/// does the step again, and the same states sent again are harmless.
/// </remarks>
public sealed class RouterProducer : IMessageSender, IBrokerView, IAclView, IDisposable
{
    private static readonly TimeSpan InitTimeout = TimeSpan.FromSeconds(30);

    /// <summary>How often a commit is tried when it fails retriably, within the transaction timeout.</summary>
    internal const int CommitAttempts = 5;

    private readonly KafkaOptions _options;
    private readonly ILogger<RouterProducer> _logger;
    private readonly ProducerConfig _config;
    private readonly IAdminClient _admin;
    private readonly string _source;
    private readonly TimeSpan _transactionTimeout;
    private readonly ConcurrentDictionary<string, bool> _ensured = new(StringComparer.Ordinal);
    private readonly Func<ProducerConfig, IProducer<string?, string?>> _build;

    /// <summary>The connection state of the state producer, kept while it is created anew.</summary>
    private readonly KafkaConnectionLog _stateConnection;

    /// <summary>The connection state of the admin client.</summary>
    private readonly KafkaConnectionLog _adminConnection;

    // One transaction at a time. The producer is created, and its transactions initialized, when the
    // routing loop starts (InitializeAsync), or else on first use.
    private readonly SemaphoreSlim _gate = new(1, 1);
    private IProducer<string?, string?>? _producer;
    private int _disposed;

    public RouterProducer(IOptions<KafkaOptions> options, IOptions<RouterOptions> router, ILogger<RouterProducer> logger)
        : this(options, router, logger, null)
    {
    }

    /// <param name="build">Builds the producer from its settings; null for a Kafka producer.</param>
    internal RouterProducer(
        IOptions<KafkaOptions> options, IOptions<RouterOptions> router, ILogger<RouterProducer> logger,
        Func<ProducerConfig, IProducer<string?, string?>>? build)
    {
        _options = options.Value;
        _logger = logger;
        _source = _options.ClientIdOrDefault;
        _transactionTimeout = router.Value.StateTransactionTimeout;

        _config = new ProducerConfig
        {
            BootstrapServers = _options.Address,
            TransactionalId = _options.StateTransactionalId,
            TransactionTimeoutMs = (int)_transactionTimeout.TotalMilliseconds,
            // Only EnsureTopicAsync creates a topic, with the settings of the contract.
            AllowAutoCreateTopics = false,
            // Fast to compress and decompress; the states are repetitive JSON.
            CompressionType = CompressionType.Lz4,
            MessageMaxBytes = KafkaOptions.MessageMaxBytes,
            LingerMs = 5,
            BatchSize = 1024 * 1024,
            // What waits for the broker lives outside the managed heap; librdkafka would take up to 1 GB.
            // A large batch waits for room (Local_QueueFull below), the broker keeps up either way.
            QueueBufferingMaxKbytes = 64 * 1024,
            QueueBufferingMaxMessages = 100_000,
        };
        _options.ApplyLogin(_config);

        _stateConnection = new KafkaConnectionLog(logger, _options.StateTransactionalId);
        _build = build ?? (config => new ProducerBuilder<string?, string?>(config)
            .SetLogHandler(_stateConnection.OnLog)
            .SetErrorHandler(_stateConnection.OnError)
            .Build());

        var admin = new AdminClientConfig { BootstrapServers = _options.Address };
        _options.ApplyLogin(admin);
        _adminConnection = new KafkaConnectionLog(logger, $"{_options.ClientIdOrDefault} topic admin");
        _admin = new AdminClientBuilder(admin)
            .SetLogHandler(_adminConnection.OnLog)
            .SetErrorHandler(_adminConnection.OnError)
            .Build();
    }

    /// <summary>Creates the producer and initializes its transactions, if that has not happened yet.</summary>
    public async Task InitializeAsync(CancellationToken cancellationToken)
    {
        await _gate.WaitAsync(cancellationToken);
        try
        {
            await Task.Run(Producer, cancellationToken);
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>Starts a transaction; the next one waits until it is committed or disposed.</summary>
    public async Task<IMessageTransaction> BeginAsync(CancellationToken cancellationToken)
    {
        await _gate.WaitAsync(cancellationToken);
        try
        {
            var producer = await Task.Run(Producer, cancellationToken);
            producer.BeginTransaction();
            return new Transaction(this, producer);
        }
        catch (Exception exception)
        {
            // A producer that cannot begin a transaction is in no state to go on with.
            if (exception is KafkaException kafka && _producer is not null)
                Drop(kafka.Error.Reason);
            _gate.Release();
            throw;
        }
    }

    /// <summary>The producer, with its transactions initialized: a transaction a former instance left open is aborted.</summary>
    private IProducer<string?, string?> Producer()
    {
        if (_producer is { } producer)
            return producer;
        producer = _build(_config);
        try
        {
            producer.InitTransactions(InitTimeout);
            _stateConnection.Reachable();
        }
        catch
        {
            producer.Dispose();
            throw;
        }
        _logger.LogInformation("The state producer {TransactionalId} is ready.", _config.TransactionalId);
        return _producer = producer;
    }

    /// <summary>
    /// Drops the producer: the next transaction starts a new one, whose initialization completes or
    /// aborts what this one left open.
    /// </summary>
    private void Drop(string reason)
    {
        _logger.LogWarning("The state producer failed ({Reason}); the next transaction starts a new one.", reason);
        _producer?.Dispose();
        _producer = null;
    }

    /// <summary>Aborts the open transaction if the producer is still the current one; if that fails, drops it.</summary>
    private void Abort(IProducer<string?, string?> producer)
    {
        if (_producer != producer)
            return;
        try
        {
            producer.AbortTransaction(_transactionTimeout);
        }
        catch (KafkaException exception)
        {
            Drop($"aborting a transaction failed: {exception.Error.Reason}");
        }
    }

    private sealed class Transaction(RouterProducer owner, IProducer<string?, string?> producer) : IMessageTransaction
    {
        private bool _done;

        public async Task SendAsync(IReadOnlyList<OutgoingMessage> messages, CancellationToken cancellationToken)
        {
            try
            {
                await owner.ProduceAsync(producer, messages, cancellationToken);
            }
            catch (KafkaException exception) when (exception.Error.IsFatal)
            {
                _done = true;
                owner.Drop(exception.Error.Reason);
                throw;
            }
        }

        /// <summary>
        /// Commits; a retriable failure commits again. Throws when the transaction was aborted or its
        /// outcome is unknown.
        /// </summary>
        public async Task CommitAsync(CancellationToken cancellationToken)
        {
            var deadline = DateTimeOffset.UtcNow + owner._transactionTimeout;
            for (var attempt = 1; ; attempt++)
            {
                try
                {
                    var timeout = deadline - DateTimeOffset.UtcNow;
                    await Task.Run(() => producer.CommitTransaction(timeout > TimeSpan.Zero ? timeout : TimeSpan.Zero), cancellationToken);
                    _done = true;
                    owner._stateConnection.Reachable();
                    return;
                }
                catch (KafkaException exception) when (exception.Error.IsFatal)
                {
                    _done = true;
                    owner.Drop(exception.Error.Reason);
                    throw;
                }
                catch (KafkaTxnRequiresAbortException exception)
                {
                    owner._logger.LogWarning("A state transaction requires an abort ({Reason}).", exception.Error.Reason);
                    _done = true;
                    owner.Abort(producer);
                    throw;
                }
                catch (KafkaRetriableException exception) when (attempt < CommitAttempts && DateTimeOffset.UtcNow < deadline)
                {
                    // The commit may be under way: an abort now could abort it.
                    owner._logger.LogWarning("Committing a state transaction failed ({Reason}); committing it again.", exception.Error.Reason);
                }
                catch (KafkaRetriableException exception)
                {
                    _done = true;
                    owner.Drop($"the commit still failed after {attempt} attempts: {exception.Error.Reason}");
                    throw;
                }
            }
        }

        public async ValueTask DisposeAsync()
        {
            try
            {
                if (!_done)
                    await Task.Run(() => owner.Abort(producer));
            }
            finally
            {
                _done = true;
                owner._gate.Release();
            }
        }
    }

    /// <summary>Sends the messages in order and returns once the broker has acknowledged all of them.</summary>
    private async Task ProduceAsync(IProducer<string?, string?> producer, IReadOnlyList<OutgoingMessage> messages, CancellationToken cancellationToken)
    {
        if (messages.Count == 0)
            return;

        var remaining = messages.Count;
        Error? error = null;
        string? failedTopic = null;
        var delivered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        void Report(DeliveryReport<string?, string?> report)
        {
            if (report.Error.IsError && Interlocked.CompareExchange(ref error, report.Error, null) is null)
                failedTopic = report.Topic;
            if (Interlocked.Decrement(ref remaining) == 0)
                delivered.TrySetResult();
        }

        var now = DateTimeOffset.UtcNow;
        // Read once: the states of a batch are built while they are read (StateMessages).
        foreach (var message in messages)
        {
            if (!_ensured.ContainsKey(message.Topic))
                await EnsureTopicsAsync([message.Topic], cancellationToken);
            var headers = new Headers();
            foreach (var (name, value) in GraphHeaders.Create(message.EventType, _source, time: now, tombstone: message.Value is null))
                headers.Add(name, Encoding.UTF8.GetBytes(value));
            var kafkaMessage = new Message<string?, string?> { Key = message.Key, Value = message.Value, Headers = headers };

            while (true)
            {
                try
                {
                    producer.Produce(message.Topic, kafkaMessage, Report);
                    break;
                }
                catch (ProduceException<string?, string?> exception) when (exception.Error.Code == ErrorCode.Local_QueueFull)
                {
                    producer.Poll(TimeSpan.FromMilliseconds(100));
                }
            }
        }

        await delivered.Task.WaitAsync(cancellationToken);
        // The broker's error, so that a fatal one drops the producer.
        if (error is not null)
            throw new KafkaException(new Error(error.Code, $"Sending to {failedTopic} failed: {error.Reason}", error.IsFatal));
        _stateConnection.Reachable();
    }

    /// <summary>
    /// Creates the state topics of the use cases with the settings of the contract if they are missing,
    /// and corrects the settings of those that exist; a topic ensured since it was last deleted is
    /// skipped. Readers of a new use case find its topic before its first message.
    /// </summary>
    public Task EnsureStateTopicsAsync(IEnumerable<Guid> useCases, CancellationToken cancellationToken) =>
        EnsureTopicsAsync(useCases.Select(GraphTopics.Current).Distinct(StringComparer.Ordinal).ToList(), cancellationToken);

    /// <summary>Creates the topics with their settings if they are missing, and corrects them if they are not.</summary>
    private async Task EnsureTopicsAsync(IReadOnlyCollection<string> topics, CancellationToken cancellationToken)
    {
        var unsure = topics.Where(t => !_ensured.ContainsKey(t)).ToList();
        if (unsure.Count == 0)
            return;

        var existing = await PartitionCountsAsync(unsure);
        foreach (var (topic, partitions) in existing.Where(e => e.Value > GraphTopics.Partitions))
            _logger.LogWarning("Topic {Topic} has {Partitions} partitions; readers get its messages in order only with one.", topic, partitions);
        await TopicConfigs.CorrectAsync(_admin, existing.Keys.Where(t => GraphTopics.TryParseCurrent(t, out _)).ToList(), GraphTopics.StateConfigs, _logger);

        var missing = unsure.Where(t => !existing.ContainsKey(t)).ToList();
        if (missing.Count > 0)
        {
            try
            {
                await _admin.CreateTopicsAsync(missing.Select(t => new TopicSpecification
                {
                    Name = t,
                    NumPartitions = GraphTopics.Partitions,
                    // The broker's default.replication.factor: replicated on a cluster, 1 on a single broker.
                    ReplicationFactor = -1,
                    Configs = new Dictionary<string, string>(ConfigsOf(t))
                    {
                        ["max.message.bytes"] = KafkaOptions.MessageMaxBytes.ToString(CultureInfo.InvariantCulture),
                    },
                }));
                foreach (var topic in missing)
                    _logger.LogInformation("Created topic {Topic} ({Settings}).", topic, string.Join(", ", ConfigsOf(topic).Select(c => $"{c.Key}={c.Value}")));
            }
            catch (CreateTopicsException exception)
                when (exception.Results.All(r => !r.Error.IsError || r.Error.Code == ErrorCode.TopicAlreadyExists))
            {
                foreach (var created in exception.Results.Where(r => !r.Error.IsError))
                    _logger.LogInformation("Created topic {Topic} ({Settings}).", created.Topic, string.Join(", ", ConfigsOf(created.Topic).Select(c => $"{c.Key}={c.Value}")));
            }
        }
        foreach (var topic in unsure)
            _ensured[topic] = true;
        _adminConnection.Reachable();
        cancellationToken.ThrowIfCancellationRequested();
    }

    private static IReadOnlyDictionary<string, string> ConfigsOf(string topic) =>
        GraphTopics.TryParseCurrent(topic, out _) ? GraphTopics.StateConfigs : new Dictionary<string, string>();

    /// <summary>The partition count of each of the topics that exists; DescribeTopics never creates one.</summary>
    private async Task<Dictionary<string, int>> PartitionCountsAsync(IReadOnlyCollection<string> topics)
    {
        List<TopicDescription> descriptions;
        try
        {
            descriptions = (await _admin.DescribeTopicsAsync(TopicCollection.OfTopicNames(topics), new DescribeTopicsOptions { RequestTimeout = TimeSpan.FromSeconds(10) }))
                .TopicDescriptions;
        }
        catch (DescribeTopicsException exception)
            when (exception.Results.TopicDescriptions.All(d => !d.Error.IsError || d.Error.Code == ErrorCode.UnknownTopicOrPart))
        {
            descriptions = exception.Results.TopicDescriptions;
        }
        return descriptions.Where(d => !d.Error.IsError).ToDictionary(d => d.Name, d => d.Partitions.Count, StringComparer.Ordinal);
    }

    /// <summary>Deletes the topic; the next message to it creates it again with its settings.</summary>
    public async Task DeleteTopicAsync(string topic, CancellationToken cancellationToken)
    {
        _ensured.TryRemove(topic, out _);
        try
        {
            await _admin.DeleteTopicsAsync([topic]);
            _logger.LogInformation("Deleted topic {Topic}.", topic);
        }
        catch (DeleteTopicsException exception)
            when (exception.Results.All(r => r.Error.Code == ErrorCode.UnknownTopicOrPart))
        {
        }
        _adminConnection.Reachable();
        _ensured.TryRemove(topic, out _);
        cancellationToken.ThrowIfCancellationRequested();
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<AclBinding>> DescribeTopicAclsAsync(string topic, CancellationToken cancellationToken)
    {
        var result = await _admin.DescribeAclsAsync(new AclBindingFilter
        {
            PatternFilter = new ResourcePatternFilter { Type = ResourceType.Topic, Name = topic, ResourcePatternType = ResourcePatternType.Match },
            EntryFilter = new AccessControlEntryFilter { Operation = AclOperation.Any, PermissionType = AclPermissionType.Any },
        }, new DescribeAclsOptions { RequestTimeout = TimeSpan.FromSeconds(10) }).WaitAsync(cancellationToken);
        _adminConnection.Reachable();
        return result.AclBindings;
    }

    /// <summary>The partitions of the inboxes and of the router's outputs, with their end offsets.</summary>
    public async Task<IReadOnlyList<(string Topic, int Partition, long End)>> EndsAsync()
    {
        var topics = _admin.GetMetadata(TimeSpan.FromSeconds(10)).Topics;
        _adminConnection.Reachable();
        var partitions = topics
            .Where(t => t.Error.Code == ErrorCode.NoError
                        && (GraphTopics.ModuleOfInbox(t.Topic) is not null || RouterActivity.OutputOf(t.Topic) != t.Topic))
            .SelectMany(t => t.Partitions.Select(p => new TopicPartition(t.Topic, p.PartitionId)))
            .ToList();
        if (partitions.Count == 0)
            return [];

        var ends = await _admin.ListOffsetsAsync(partitions.Select(p => new TopicPartitionOffsetSpec
        {
            TopicPartition = p,
            OffsetSpec = OffsetSpec.Latest(),
        }));
        return ends.ResultInfos
            .Select(r => (r.TopicPartitionOffsetError.Topic, r.TopicPartitionOffsetError.Partition.Value, r.TopicPartitionOffsetError.Offset.Value))
            .ToList();
    }

    /// <summary>
    /// Every topic under <see cref="BrokerSnapshot.Prefix"/> with partitions, end offsets and cleanup
    /// policy, and every consumer group with committed offsets or assignments on them.
    /// </summary>
    public async Task<BrokerSnapshot> SnapshotAsync(CancellationToken cancellationToken)
    {
        // Broker-wide metadata: asking about single topics could auto-create them.
        List<TopicMetadata> metadata;
        try
        {
            metadata = _admin.GetMetadata(TimeSpan.FromSeconds(10)).Topics
                .Where(t => t.Topic.StartsWith(BrokerSnapshot.Prefix, StringComparison.Ordinal))
                .OrderBy(t => t.Topic, StringComparer.Ordinal)
                .ToList();
            _adminConnection.Reachable();
        }
        catch (KafkaException exception)
        {
            var (groupsOnly, groupsOnlyError) = await GroupsAsync(cancellationToken);
            return new BrokerSnapshot(DateTimeOffset.UtcNow, [], groupsOnly, $"The topics could not be listed: {Describe(exception.Error)}", groupsOnlyError);
        }

        var described = metadata.Where(t => !t.Error.IsError).ToList();
        var errors = metadata.Where(t => t.Error.IsError).ToDictionary(t => t.Topic, t => Describe(t.Error), StringComparer.Ordinal);
        var ends = await EndOffsetsAsync(described, errors);
        var cleanup = await CleanupAsync(described.Select(t => t.Topic).ToList());
        var (groups, groupsError) = await GroupsAsync(cancellationToken);

        var topics = metadata.Select(t =>
        {
            var policy = cleanup.GetValueOrDefault(t.Topic);
            return new TopicSnapshot(
                t.Topic,
                t.Partitions.Count,
                ends.GetValueOrDefault(t.Topic) ?? new Dictionary<int, long>(),
                policy.Policy,
                policy.Error,
                errors.GetValueOrDefault(t.Topic));
        }).ToList();
        return new BrokerSnapshot(DateTimeOffset.UtcNow, topics, groups, GroupsError: groupsError);
    }

    private async Task<Dictionary<string, IReadOnlyDictionary<int, long>>> EndOffsetsAsync(
        IReadOnlyList<TopicMetadata> topics, Dictionary<string, string> errors)
    {
        var specs = topics
            .SelectMany(t => t.Partitions.Select(p => new TopicPartitionOffsetSpec
            {
                TopicPartition = new TopicPartition(t.Topic, p.PartitionId),
                OffsetSpec = OffsetSpec.Latest(),
            }))
            .ToList();
        if (specs.Count == 0)
            return [];

        List<ListOffsetsResultInfo> infos;
        try
        {
            infos = (await _admin.ListOffsetsAsync(specs)).ResultInfos;
        }
        catch (ListOffsetsException exception)
        {
            infos = exception.Result.ResultInfos;
        }
        var ends = new Dictionary<string, Dictionary<int, long>>(StringComparer.Ordinal);
        foreach (var info in infos.Select(i => i.TopicPartitionOffsetError))
        {
            if (info.Error.IsError)
            {
                errors.TryAdd(info.Topic, Describe(info.Error));
                continue;
            }
            if (!ends.TryGetValue(info.Topic, out var partitions))
                ends[info.Topic] = partitions = [];
            partitions[info.Partition.Value] = info.Offset.Value;
        }
        return ends.ToDictionary(e => e.Key, e => (IReadOnlyDictionary<int, long>)e.Value, StringComparer.Ordinal);
    }

    // The cleanup policy rarely changes; asked once per CleanupRefresh, refusals included.
    private static readonly TimeSpan CleanupRefresh = TimeSpan.FromMinutes(1);
    private Dictionary<string, (string? Policy, string? Error)> _cleanup = new(StringComparer.Ordinal);
    private DateTimeOffset _cleanupAt = DateTimeOffset.MinValue;

    private async Task<IReadOnlyDictionary<string, (string? Policy, string? Error)>> CleanupAsync(IReadOnlyList<string> topics)
    {
        if (topics.Count == 0 || (DateTimeOffset.UtcNow - _cleanupAt < CleanupRefresh && topics.All(_cleanup.ContainsKey)))
            return _cleanup;

        var resources = topics.Select(t => new ConfigResource { Type = ResourceType.Topic, Name = t }).ToList();
        var policies = new Dictionary<string, (string?, string?)>(StringComparer.Ordinal);
        try
        {
            foreach (var result in await _admin.DescribeConfigsAsync(resources))
                policies[result.ConfigResource.Name] = (result.Entries.GetValueOrDefault("cleanup.policy")?.Value, null);
        }
        catch (DescribeConfigsException exception)
        {
            foreach (var report in exception.Results)
            {
                policies[report.ConfigResource.Name] = report.Error.IsError
                    ? (null, Describe(report.Error))
                    : (report.Entries.GetValueOrDefault("cleanup.policy")?.Value, null);
            }
        }
        catch (KafkaException exception)
        {
            foreach (var topic in topics)
                policies[topic] = (null, Describe(exception.Error));
        }
        _cleanup = policies;
        _cleanupAt = DateTimeOffset.UtcNow;
        return policies;
    }

    /// <summary>
    /// The consumer groups with committed offsets or assignments on gaeco topics, the router's own
    /// included. Needs the right to describe the groups (<c>Kafka:GroupObservers</c> of the PluginHost).
    /// </summary>
    private async Task<(IReadOnlyList<GroupSnapshot> Groups, string? Error)> GroupsAsync(CancellationToken cancellationToken)
    {
        List<string> ids;
        try
        {
            ids = (await _admin.ListConsumerGroupsAsync()).Valid.Select(g => g.GroupId).ToList();
        }
        catch (ListConsumerGroupsException exception)
        {
            ids = exception.Results.Valid.Select(g => g.GroupId).ToList();
        }
        catch (KafkaException exception)
        {
            return ([], $"The groups could not be listed: {Describe(exception.Error)}");
        }
        if (ids.Count == 0)
            return ([], null);

        List<ConsumerGroupDescription> descriptions;
        try
        {
            descriptions = (await _admin.DescribeConsumerGroupsAsync(ids)).ConsumerGroupDescriptions;
        }
        catch (DescribeConsumerGroupsException exception)
        {
            descriptions = exception.Results.ConsumerGroupDescriptions;
        }
        var byId = descriptions.ToDictionary(d => d.GroupId, StringComparer.Ordinal);

        // One request per group (the client takes one at a time), all at once.
        var groups = await Task.WhenAll(ids.Select(id => GroupAsync(id, byId.GetValueOrDefault(id))));
        cancellationToken.ThrowIfCancellationRequested();
        return (groups.OfType<GroupSnapshot>().OrderBy(g => g.Group, StringComparer.Ordinal).ToList(), null);
    }

    /// <summary>A group with its offsets on gaeco topics; null when it has nothing to do with them.</summary>
    private async Task<GroupSnapshot?> GroupAsync(string id, ConsumerGroupDescription? description)
    {
        var described = description is { Error.IsError: false };
        var error = description?.Error is { IsError: true } describeError ? Describe(describeError) : null;

        List<TopicPartitionOffsetError> partitions;
        try
        {
            partitions = (await _admin.ListConsumerGroupOffsetsAsync([new ConsumerGroupTopicPartitions(id, null)]))
                .SelectMany(r => r.Partitions).ToList();
        }
        catch (ListConsumerGroupOffsetsException exception)
        {
            var report = exception.Results.FirstOrDefault();
            error ??= report?.Error is { IsError: true } offsetsError ? Describe(offsetsError) : null;
            partitions = report?.Partitions ?? [];
        }
        catch (KafkaException exception)
        {
            error ??= Describe(exception.Error);
            partitions = [];
        }

        var committed = partitions
            .Where(p => !p.Error.IsError && p.Offset.Value >= 0 && p.Topic.StartsWith(BrokerSnapshot.Prefix, StringComparison.Ordinal))
            .GroupBy(p => p.Topic)
            .ToDictionary(
                g => g.Key,
                g => (IReadOnlyDictionary<int, long>)g.ToDictionary(p => p.Partition.Value, p => p.Offset.Value),
                StringComparer.Ordinal);
        var members = described ? description!.Members : [];
        var assigned = members
            .SelectMany(m => m.Assignment?.TopicPartitions ?? [])
            .Select(p => p.Topic)
            .Where(t => t.StartsWith(BrokerSnapshot.Prefix, StringComparison.Ordinal))
            .ToHashSet(StringComparer.Ordinal);
        if (committed.Count == 0 && assigned.Count == 0 && error is null)
            return null;

        return new GroupSnapshot(
            id,
            described ? description!.State.ToString() : null,
            described ? members.Count : null,
            members.Select(m => m.ClientId).Distinct().Order(StringComparer.Ordinal).ToList(),
            committed,
            assigned,
            error);
    }

    /// <summary>A refusal of the broker in words; a missing right is the common one.</summary>
    private static string Describe(Error error) => error.Code switch
    {
        ErrorCode.TopicAuthorizationFailed or ErrorCode.GroupAuthorizationFailed or ErrorCode.ClusterAuthorizationFailed
            => "No right to describe it.",
        _ => error.Reason,
    };

    /// <summary>
    /// Closes the clients once; the container calls it once per registration (the class and its
    /// interfaces). A transaction still open is aborted by the broker, or by the next instance.
    /// </summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
            return;
        _producer?.Dispose();
        _admin.Dispose();
    }
}
