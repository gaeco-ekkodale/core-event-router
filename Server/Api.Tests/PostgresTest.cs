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
using Gaeco.EventRouter.Api.Options;
using Gaeco.EventRouter.Api.Routing;
using Gaeco.Graph.Contracts;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;

namespace Gaeco.EventRouter.Api.Tests;

using static Gaeco.EventRouter.Api.Tests.TestGraph;

/// <summary>
/// A test against PostgreSQL: the router's statements are PostgreSQL's own (<c>unnest</c>, data
/// modifying CTEs). Runs when <c>EVENTROUTER_TEST_POSTGRES</c> holds a connection string of a user that
/// may create databases, e.g. the local router database:
/// <c>Host=localhost;Port=5462;Username=eventrouter;Password=eventrouter;Database=eventrouter</c>.
/// Each test works in a database of its own, created with the migrations and dropped afterwards.
/// </summary>
public abstract class PostgresTest : IAsyncLifetime
{
    protected static readonly string? Server = Environment.GetEnvironmentVariable("EVENTROUTER_TEST_POSTGRES");
    private readonly string _database = "eventrouter_test_" + Guid.NewGuid().ToString("N")[..12];
    private long _offset;

    protected NpgsqlDataSource Database { get; private set; } = null!;

    /// <summary>The test's own database.</summary>
    protected string ConnectionString { get; private set; } = string.Empty;
    private protected FixedRules Rules { get; } = new();
    protected RecordingSender Sender { get; } = new();
    protected RouterActivity Activity { get; } = new(TimeProvider.System);
    protected DueSteps Due { get; } = new();
    protected RouterOptions Options { get; } = new();

    public async ValueTask InitializeAsync()
    {
        if (Server is null)
            return;

        await using (var admin = new NpgsqlConnection(Server))
        {
            await admin.OpenAsync();
            await using var create = new NpgsqlCommand($"CREATE DATABASE {_database}", admin);
            await create.ExecuteNonQueryAsync();
        }

        ConnectionString = new NpgsqlConnectionStringBuilder(Server) { Database = _database }.ConnectionString;
        await using (var db = new RouterDbContext(new DbContextOptionsBuilder<RouterDbContext>().UseNpgsql(ConnectionString).Options))
            await db.Database.MigrateAsync();
        Database = NpgsqlDataSource.Create(ConnectionString);
    }

    public async ValueTask DisposeAsync()
    {
        if (Server is null)
            return;

        await Database.DisposeAsync();
        NpgsqlConnection.ClearAllPools();
        await using var admin = new NpgsqlConnection(Server);
        await admin.OpenAsync();
        await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS {_database} WITH (FORCE)", admin);
        await drop.ExecuteNonQueryAsync();
    }

    /// <summary>The use case assignments of <see cref="Processor"/>: every module may use every use case unless refused.</summary>
    private protected TestAssignments Assignments { get; } = new();

    protected RouterProcessor Processor(GraphStore graph, ILogger<RouterProcessor>? logger = null) => new(
        Database, graph, Rules, Rules, Sender, Assignments, Activity, Due, Microsoft.Extensions.Options.Options.Create(Options),
        TimeProvider.System, logger ?? NullLogger<RouterProcessor>.Instance);

    /// <summary>An inbox message of the module the source belongs to, at the next offset; its <c>ce_id</c> a new GUID if omitted.</summary>
    protected InboxMessage Message(
        InboxEvent body, string source = Excel, string? batchId = null, long? basedOn = null, string? eventId = null, string? actor = null,
        Guid? useCase = null)
    {
        var stamped = Stamp(body, source, basedOn, batchId, actor, useCase);
        var module = ModuleOf(source);
        return new InboxMessage(module, GraphTopics.Inbox(module), 0, _offset++, GraphKeys.ForInbox(module, stamped), GraphJson.Serialize(stamped),
            Headers(TypeOf(stamped), eventId ?? Guid.NewGuid().ToString()))
        {
            TopicId = "topic-" + module,
        };
    }

    /// <summary>The CloudEvents headers of an inbox message.</summary>
    protected static IReadOnlyDictionary<string, string> Headers(string eventType, string eventId) =>
        GraphHeaders.Create(eventType, "app-test", eventId).ToDictionary(StringComparer.Ordinal);

    /// <summary>
    /// The whole graph as the database holds it, with the open conflicts and the conflict counter. The
    /// router itself holds only what a step works on, and nothing between steps.
    /// </summary>
    protected async Task<GraphStore> SavedAsync()
    {
        var graph = new GraphStore();
        await using var connection = await Database.OpenConnectionAsync();
        var ids = new List<string>();
        await using (var command = new NpgsqlCommand("SELECT id FROM node", connection))
        await using (var reader = await command.ExecuteReaderAsync())
        {
            while (await reader.ReadAsync())
                ids.Add(reader.GetString(0));
        }
        var keys = new List<RelationKey>();
        await using (var command = new NpgsqlCommand("SELECT subject_id, predicate, object_id FROM relation", connection))
        await using (var reader = await command.ExecuteReaderAsync())
        {
            while (await reader.ReadAsync())
                keys.Add(new RelationKey(reader.GetString(0), reader.GetString(1), reader.GetString(2)));
        }
        await GraphPersistence.EnsureNodesAsync(connection, graph, ids, CancellationToken.None);
        await GraphPersistence.EnsureRelationsAsync(connection, graph, keys, CancellationToken.None);
        await GraphPersistence.ContinueConflictIdsAsync(connection, graph, CancellationToken.None);
        return graph;
    }

    /// <summary>
    /// Records that the state topics hold what the rules let each use case read of the classifications,
    /// as the router does once it has fanned out the rights it found (the tests have no Access projection).
    /// </summary>
    protected async Task PublishedAsync(params string[] classifications)
    {
        foreach (var classification in classifications)
        {
            foreach (var reader in Rules.ReadersOf(classification))
            {
                await using var command = Database.CreateCommand("""
                    INSERT INTO published_right (use_case_id, classification, properties) VALUES ($1, $2, $3)
                    ON CONFLICT (classification, use_case_id) DO UPDATE SET properties = excluded.properties
                    """);
                command.Parameters.Add(new NpgsqlParameter { Value = reader.UseCase });
                command.Parameters.Add(new NpgsqlParameter { Value = classification });
                command.Parameters.Add(new NpgsqlParameter { Value = reader.Properties.Order(StringComparer.Ordinal).ToArray() });
                await command.ExecuteNonQueryAsync();
            }
        }
    }

    /// <summary>
    /// How many use cases may read everything in the benchmarks (<c>EVENTROUTER_TEST_READERS</c>,
    /// default 1): each gets every state of a run.
    /// </summary>
    protected static readonly int Readers =
        int.TryParse(Environment.GetEnvironmentVariable("EVENTROUTER_TEST_READERS"), out var readers) && readers > 1 ? readers : 1;

    /// <summary>Lets <see cref="Readers"/> use cases in all read and write the classifications.</summary>
    protected void AddReaders(IEnumerable<string> classifications)
    {
        var list = classifications.ToList();
        for (var i = 1; i < Readers; i++)
        {
            var useCase = new Guid(i, 0x7a1e, 0x4c2b, 0x9d, 0x3e, 0x5f, 0x60, 0x71, 0x82, 0x93, 0xa4);
            Rules.UseCases.Add(useCase);
            foreach (var classification in list)
                Rules.Released.Add((useCase, classification));
        }
    }

    /// <summary>Marks the classifications' rights as changed, as the Access projection's handler does.</summary>
    protected async Task MarkRightsChangedAsync(params string[] classifications)
    {
        foreach (var classification in classifications)
        {
            await using var command = Database.CreateCommand("INSERT INTO rights_change (classification, created_at) VALUES ($1, now())");
            command.Parameters.Add(new NpgsqlParameter { Value = classification });
            await command.ExecuteNonQueryAsync();
        }
    }

    /// <summary>The states and tombstones sent to a use case's state topic, in order.</summary>
    protected List<OutgoingMessage> SentTo(Guid useCase) =>
        Sender.Sent.Where(m => m.Topic == GraphTopics.Current(useCase)).ToList();

    protected async Task<T> Scalar<T>(string sql)
    {
        await using var command = Database.CreateCommand(sql);
        return (T)(await command.ExecuteScalarAsync())!;
    }

    /// <summary>
    /// Takes what a real transactional producer would send: <see cref="Sent"/> holds what readers see,
    /// the messages of committed transactions; an aborted transaction leaves nothing. Fails once when
    /// asked to.
    /// </summary>
    protected sealed class RecordingSender : IMessageSender
    {
        public List<OutgoingMessage> Sent { get; } = [];

        /// <summary>The committed transactions, each with its messages.</summary>
        public List<IReadOnlyList<OutgoingMessage>> Transactions { get; } = [];

        /// <summary>The number of messages sent in transactions that were aborted; no reader sees them.</summary>
        public long Aborted { get; private set; }

        /// <summary>The messages of aborted transactions, as the broker had them.</summary>
        public List<OutgoingMessage> Uncommitted { get; } = [];

        public bool FailNext { get; set; }

        /// <summary>
        /// The next commit goes through on the broker, but the call fails: its outcome is unknown to the
        /// router.
        /// </summary>
        public bool CommitUnknown { get; set; }

        /// <summary>Only counts what is sent, e.g. while measuring memory.</summary>
        public bool Discard { get; set; }

        public long Count { get; private set; }

        /// <summary>Called when a send begins.</summary>
        public Action? OnSend { get; set; }

        /// <summary>The next send takes only this many messages, then fails: its transaction is aborted.</summary>
        public int? FailAfter { get; set; }

        /// <summary>When set, the first and the last message are timed against it (milliseconds).</summary>
        public System.Diagnostics.Stopwatch? Clock { get; set; }
        public long? FirstSentAt { get; set; }
        public long? LastSentAt { get; set; }

        public Task<IMessageTransaction> BeginAsync(CancellationToken cancellationToken) =>
            Task.FromResult<IMessageTransaction>(new Transaction(this));

        /// <summary>One transaction, also for no messages, so <see cref="OnSend"/> counts every send.</summary>
        public async Task SendAsync(IReadOnlyList<OutgoingMessage> messages, CancellationToken cancellationToken)
        {
            await using var transaction = await BeginAsync(cancellationToken);
            await transaction.SendAsync(messages, cancellationToken);
            await transaction.CommitAsync(cancellationToken);
        }

        private sealed class Transaction(RecordingSender owner) : IMessageTransaction
        {
            private readonly List<OutgoingMessage> _pending = [];
            private long _count;
            private bool _committed;

            public Task SendAsync(IReadOnlyList<OutgoingMessage> messages, CancellationToken cancellationToken)
            {
                owner.OnSend?.Invoke();
                if (owner.FailNext)
                {
                    owner.FailNext = false;
                    throw new InvalidOperationException("The broker is gone.");
                }
                if (owner.FailAfter is { } count)
                {
                    // The broker has the first messages when the router dies; the transaction never commits.
                    owner.FailAfter = null;
                    _count += messages.Take(count).Count();
                    _pending.AddRange(messages.Take(count));
                    throw new InvalidOperationException("The router died while sending.");
                }
                if (owner.Clock is not null && messages.Count > 0)
                    owner.FirstSentAt ??= owner.Clock.ElapsedMilliseconds;
                _count += messages.Count;
                if (!owner.Discard)
                    _pending.AddRange(messages);
                if (owner.Clock is not null && messages.Count > 0)
                    owner.LastSentAt = owner.Clock.ElapsedMilliseconds;
                return Task.CompletedTask;
            }

            public Task CommitAsync(CancellationToken cancellationToken)
            {
                _committed = true;
                owner.Count += _count;
                owner.Sent.AddRange(_pending);
                if (_pending.Count > 0)
                    owner.Transactions.Add([.. _pending]);
                if (owner.CommitUnknown)
                {
                    owner.CommitUnknown = false;
                    throw new Confluent.Kafka.KafkaException(new Confluent.Kafka.Error(Confluent.Kafka.ErrorCode.Local_Fatal, "fenced", true));
                }
                return Task.CompletedTask;
            }

            public ValueTask DisposeAsync()
            {
                if (!_committed)
                {
                    owner.Aborted += _count;
                    owner.Uncommitted.AddRange(_pending);
                }
                return ValueTask.CompletedTask;
            }
        }

        public List<OutgoingMessage> Of(string eventType) =>
            Sent.Where(m => m.EventType == eventType).ToList();

        /// <summary>The deleted topics, each with how many messages were sent before.</summary>
        public List<(string Topic, int SentBefore)> DeletedTopics { get; } = [];

        public Task DeleteTopicAsync(string topic, CancellationToken cancellationToken)
        {
            DeletedTopics.Add((topic, Sent.Count));
            return Task.CompletedTask;
        }
    }
}
