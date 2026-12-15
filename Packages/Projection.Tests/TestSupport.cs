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
using DotNet.Testcontainers.Builders;
using Gaeco.Graph.Projection.Entities;
using Gaeco.Graph.Projection.Internal;
using Gaeco.Graph.Projection.Tests;
using Microsoft.EntityFrameworkCore;
using Gaeco.Graph.Projection.Testing;
using Gaeco.UseCase.Projection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Testcontainers.Kafka;
using Testcontainers.PostgreSql;
using Gaeco.Graph.Contracts;

[assembly: AssemblyFixture(typeof(Containers))]

namespace Gaeco.Graph.Projection.Tests;

/// <summary>One PostgreSQL and one Kafka container for all tests; each test uses a database of its own.</summary>
public sealed class Containers : IAsyncLifetime
{
    public KafkaContainer? Kafka { get; private set; }

    public PostgreSqlContainer? Postgres { get; private set; }

    /// <summary>Why the tests are skipped, or null.</summary>
    public string? SkipReason { get; private set; }

    public async ValueTask InitializeAsync()
    {
        try
        {
            // The platform runs apache/kafka 4.3, whose listeners Testcontainers 4.15 cannot configure;
            // transactions and compaction work the same. Memory is capped: other test runs share the host.
            Kafka = new KafkaBuilder("apache/kafka:3.7.2")
                .WithEnvironment("KAFKA_HEAP_OPTS", "-Xmx512m -Xms256m")
                .WithCreateParameterModifier(p => (p.HostConfig ??= new()).Memory = 1024L * 1024 * 1024)
                .Build();
            Postgres = new PostgreSqlBuilder("postgres:18")
                .WithCreateParameterModifier(p => (p.HostConfig ??= new()).Memory = 512L * 1024 * 1024)
                .Build();
            await Task.WhenAll(Kafka.StartAsync(), Postgres.StartAsync());
        }
        catch (DockerUnavailableException ex)
        {
            SkipReason = $"Docker is not available: {ex.Message}";
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Kafka is not null)
            await Kafka.DisposeAsync();
        if (Postgres is not null)
            await Postgres.DisposeAsync();
    }

    public void SkipWithoutDocker()
    {
        if (SkipReason is not null)
            Assert.Skip(SkipReason);
    }

    /// <summary>The connection string of a new database, created on first use.</summary>
    public string NewDatabase() => $"{Postgres!.GetConnectionString()};Database=projection_{Guid.NewGuid():N}";
}

/// <summary>A projection on its own PostgreSQL database, without Kafka.</summary>
internal sealed class DbProjection : IAsyncDisposable
{
    public const string ConsumerGroup = "test-group";

    private DbProjection(string connectionString, QueryTrackingBehavior tracking, bool retryOnFailure)
    {
        ConnectionString = connectionString;
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(Log);
        services.AddDbContext<SampleDbContext>(o => o
            .UseNpgsql(connectionString, npgsql =>
            {
                if (retryOnFailure)
                    npgsql.EnableRetryOnFailure(maxRetryCount: 2);
            })
            .UseQueryTrackingBehavior(tracking));
        services.AddGraphProjection<SampleDbContext>(o =>
        {
            o.ConsumerGroup = ConsumerGroup;
            o.BootstrapServers = "localhost:9092";
        });
        services.AddGraphProjectionHandler<RecordingHandler>();
        services.AddGraphProjector<SampleDbContext>();
        Services = services.BuildServiceProvider(validateScopes: true);
    }

    public string ConnectionString { get; }

    public ServiceProvider Services { get; }

    public HandlerLog Log { get; } = new();

    /// <param name="containers">The containers.</param>
    /// <param name="tracking">The query tracking default of the service's DbContext.</param>
    /// <param name="retryOnFailure">Whether the DbContext uses Npgsql's <c>EnableRetryOnFailure</c>.</param>
    public static async Task<DbProjection> CreateAsync(Containers containers, QueryTrackingBehavior tracking = QueryTrackingBehavior.TrackAll, bool retryOnFailure = false)
    {
        containers.SkipWithoutDocker();
        var projection = new DbProjection(containers.NewDatabase(), tracking, retryOnFailure);
        await using var scope = projection.Services.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<SampleDbContext>().Database.EnsureCreatedAsync(TestContext.Current.CancellationToken);
        return projection;
    }

    /// <summary>Applies events of a use case one by one through the test API, each in its own scope.</summary>
    public async Task ApplyAsync(Guid useCaseId, params StateEvent[] events)
    {
        foreach (var stateEvent in events)
        {
            await using var scope = Services.CreateAsyncScope();
            await scope.ServiceProvider.GetRequiredService<Testing.IGraphProjector>().ApplyAsync(useCaseId, stateEvent, TestContext.Current.CancellationToken);
        }
    }

    /// <summary>Runs <paramref name="work"/> with the internal projector in a scope of its own.</summary>
    public async Task<T> ProjectorAsync<T>(Func<GraphProjector<SampleDbContext>, Task<T>> work)
    {
        await using var scope = Services.CreateAsyncScope();
        return await work(scope.ServiceProvider.GetRequiredService<GraphProjector<SampleDbContext>>());
    }

    public Task ProjectorAsync(Func<GraphProjector<SampleDbContext>, Task> work) =>
        ProjectorAsync(async p =>
        {
            await work(p);
            return true;
        });

    public async Task<T> DbAsync<T>(Func<SampleDbContext, Task<T>> query)
    {
        await using var scope = Services.CreateAsyncScope();
        return await query(scope.ServiceProvider.GetRequiredService<SampleDbContext>());
    }

    public Task<List<T>> RowsAsync<T>() where T : class =>
        DbAsync(db => db.Set<T>().AsNoTracking().ToListAsync(TestContext.Current.CancellationToken));

    public ValueTask DisposeAsync() => Services.DisposeAsync();
}

public class SampleDbContext(DbContextOptions<SampleDbContext> options) : DbContext(options)
{
    /// <summary>The service's own data, written by <see cref="RecordingHandler"/> inside the projection transaction.</summary>
    public DbSet<HandledEvent> HandledEvents => Set<HandledEvent>();

    /// <summary>The service's own notes per node, for joins.</summary>
    public DbSet<NodeNote> NodeNotes => Set<NodeNote>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<HandledEvent>(e =>
        {
            e.ToTable("handled_event");
            e.HasKey(h => h.Id);
        });
        modelBuilder.Entity<NodeNote>(e =>
        {
            e.ToTable("node_note");
            e.HasKey(n => n.Id);
        });
        modelBuilder.ApplyGraphProjection("graph_");
        modelBuilder.ApplyUseCaseProjection("usecase_");
        // A consumer that searches the values adds its own index, as the README shows.
        modelBuilder.Entity<ProjectedNode>().HasIndex(n => n.Values).HasMethod("gin");
    }
}

public class HandledEvent
{
    public int Id { get; set; }

    public string Hook { get; set; } = string.Empty;

    public Guid UseCaseId { get; set; }

    public string Key { get; set; } = string.Empty;
}

public class NodeNote
{
    public int Id { get; set; }

    public Guid UseCaseId { get; set; }

    public string NodeId { get; set; } = string.Empty;

    public string Text { get; set; } = string.Empty;
}

public sealed class HandlerLog
{
    private readonly Lock _lock = new();
    private readonly List<GraphChanges> _batches = [];

    /// <summary>How many more handler calls throw, to simulate a failing reaction.</summary>
    public int FailuresLeft { get; set; }

    /// <summary>A handler call with a change for which this returns true throws.</summary>
    public Func<object, bool>? FailWhen { get; set; }

    /// <summary>Runs inside every handler call, in its transaction, with the handler's DbContext.</summary>
    public Func<SampleDbContext, GraphChanges, Task>? OnCall { get; set; }

    /// <summary>The handler calls, one per use case and batch that changed something.</summary>
    public List<GraphChanges> Batches
    {
        get
        {
            lock (_lock)
                return [.. _batches];
        }
    }

    /// <summary>The use cases of the caught-up calls.</summary>
    public ConcurrentQueue<Guid> CaughtUp { get; } = new();

    public void Add(GraphChanges changes)
    {
        lock (_lock)
            _batches.Add(changes);
    }

    /// <summary>The changes of all calls, per call the lists in their order.</summary>
    public List<T> Of<T>() => Batches.SelectMany(Changes).OfType<T>().ToList();

    /// <summary>The ids of the upserted nodes, with <c>IsNew</c>.</summary>
    public List<(string NodeId, bool IsNew)> UpsertedNodes => Of<NodeUpsertedChange>().Select(c => (c.NodeId, c.IsNew)).ToList();

    public List<string> DeletedNodes => Of<NodeDeletedChange>().Select(c => c.NodeId).ToList();

    public List<string> UpsertedRelations => Of<RelationUpsertedChange>().Select(c => TestEvents.Key(c)).ToList();

    public List<string> DeletedRelations => Of<RelationDeletedChange>().Select(c => TestEvents.Key(c)).ToList();

    public void Clear()
    {
        lock (_lock)
            _batches.Clear();
    }

    public static IEnumerable<object> Changes(GraphChanges changes) =>
        changes.UpsertedNodes.Cast<object>().Concat(changes.DeletedNodes).Concat(changes.UpsertedRelations).Concat(changes.DeletedRelations);
}

public sealed class RecordingHandler(SampleDbContext db, HandlerLog log) : IGraphProjectionHandler
{
    public async Task OnBatchAppliedAsync(GraphChanges changes, CancellationToken cancellationToken)
    {
        foreach (var change in HandlerLog.Changes(changes))
        {
            var (hook, key) = change switch
            {
                NodeUpsertedChange c => ("NodeUpserted", c.NodeId),
                NodeDeletedChange c => ("NodeDeleted", c.NodeId),
                RelationUpsertedChange c => ("RelationUpserted", TestEvents.Key(c)),
                RelationDeletedChange c => ("RelationDeleted", TestEvents.Key(c)),
                _ => throw new InvalidOperationException(),
            };
            db.HandledEvents.Add(new HandledEvent { Hook = hook, UseCaseId = changes.UseCaseId, Key = key });
        }
        if (log.FailWhen is { } failWhen && HandlerLog.Changes(changes).Any(failWhen))
            throw new InvalidOperationException("Simulated handler failure.");
        if (log.FailuresLeft > 0)
        {
            log.FailuresLeft--;
            throw new InvalidOperationException("Simulated handler failure.");
        }
        if (log.OnCall is { } onCall)
            await onCall(db, changes);
        log.Add(changes);
    }

    public Task OnCaughtUpAsync(Guid useCaseId, CancellationToken cancellationToken)
    {
        log.CaughtUp.Enqueue(useCaseId);
        return Task.CompletedTask;
    }
}

/// <summary>Keeps every log message of Information and above.</summary>
public sealed class LogCapture : ILoggerProvider
{
    public ConcurrentQueue<string> Messages { get; } = new();

    public ILogger CreateLogger(string categoryName) => new Logger(this);

    public void Dispose()
    {
    }

    private sealed class Logger(LogCapture owner) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Information;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (IsEnabled(logLevel))
                owner.Messages.Enqueue(formatter(state, exception));
        }
    }
}

internal static class TestEvents
{
    public const string Contains = "https://example.org/ontology#contains";

    public static readonly Guid UseCase1 = Guid.Parse("11111111-1111-1111-1111-111111111111");
    public static readonly Guid UseCase2 = Guid.Parse("22222222-2222-2222-2222-222222222222");

    public static NodeState Node(string id, long version = 1, string status = NodeStatus.Active, string classification = "Room") => new()
    {
        NodeId = id,
        Classification = classification,
        Version = version,
        Status = status,
        Values = new Dictionary<string, string?> { ["Name"] = $"Room {id}", ["Area"] = null },
        Sources = new Dictionary<string, string> { ["Name"] = "app-excelimport" },
        CausedBy = "batch-1",
    };

    public static NodeStateDeleted DeleteNode(string id) => new() { NodeId = id };

    public static RelationState Relation(string subject, string @object, long version = 1, string predicate = Contains) =>
        new() { Subject = subject, Predicate = predicate, Object = @object, Version = version, CausedBy = "batch-1" };

    public static RelationStateDeleted DeleteRelation(string subject, string @object, string predicate = Contains) =>
        new() { Subject = subject, Predicate = predicate, Object = @object };

    /// <summary>A relation as <c>subject&gt;object</c>, for short assertions; the predicate is <see cref="Contains"/>.</summary>
    public static string Key(IRelation relation) =>
        relation.Predicate == Contains ? $"{relation.Subject}>{relation.Object}" : $"{relation.Subject}>{relation.Predicate}>{relation.Object}";

    /// <summary>The decoded message of an event, as the reader passes it to the projector.</summary>
    public static GraphMessage Message(StateEvent stateEvent) => GraphMessage.From(stateEvent)!;

    /// <summary>Node ids that sort after the short ids of the tests.</summary>
    public static List<string> Ids(int count, int start = 0) =>
        Enumerable.Range(start, count).Select(i => $"n{i:D5}").ToList();
}
