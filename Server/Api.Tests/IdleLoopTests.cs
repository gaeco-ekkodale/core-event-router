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
using Gaeco.EventRouter.Api.Kafka;
using Gaeco.EventRouter.Api.Options;
using Gaeco.EventRouter.Api.Routing;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using MicrosoftOptions = Microsoft.Extensions.Options.Options;

namespace Gaeco.EventRouter.Api.Tests;

/// <summary>
/// The routing loop against a real broker and PostgreSQL: at the start every step looks at the
/// database once; afterwards an idle loop runs no statement until a step is due.
/// </summary>
public sealed class IdleLoopTests(KafkaFixture kafka) : PostgresTest, IClassFixture<KafkaFixture>
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(30);

    [Fact]
    public async Task AnIdleLoop_RunsNoStatement_UntilAHandlerMarksAStepDue()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        Assert.SkipWhen(kafka.SkipReason is not null, kafka.SkipReason ?? string.Empty);
        var ct = TestContext.Current.CancellationToken;
        var statements = new StatementCounter();
        using var loggers = LoggerFactory.Create(b => b.AddProvider(statements).SetMinimumLevel(LogLevel.Trace));
        var source = new NpgsqlDataSourceBuilder(ConnectionString);
        source.UseLoggerFactory(loggers);
        await using var database = source.Build();

        var options = new KafkaOptions { Address = kafka.Address };
        using var producer = new RouterProducer(MicrosoftOptions.Create(options), MicrosoftOptions.Create(Options), NullLogger<RouterProducer>.Instance);
        var processor = new RouterProcessor(database, new GraphStore(), Rules, Rules, producer, new TestAssignments(), Activity, Due, MicrosoftOptions.Create(Options),
            TimeProvider.System, NullLogger<RouterProcessor>.Instance);
        await using var services = new ServiceCollection()
            .AddDbContext<RouterDbContext>(o => o.UseNpgsql(ConnectionString))
            .BuildServiceProvider();
        var work = new RouterWork();
        using var loop = new InboxConsumer(services.GetRequiredService<IServiceScopeFactory>(), MicrosoftOptions.Create(options), MicrosoftOptions.Create(Options),
            processor, producer, work, Due, Activity, Rules, NullLogger<InboxConsumer>.Instance);
        await loop.StartAsync(ct);
        try
        {
            // The start looks at every step once.
            await UntilAsync(() => !Due.IsDue(RouterSteps.All) && statements.Count > 0, "The start did not run the steps.");
            var started = await SettledAsync(statements);

            // Idle: several rounds of the loop, no statement.
            await Task.Delay(TimeSpan.FromSeconds(3), ct);
            Assert.Equal(started, statements.Count);

            // Queued work is still taken up.
            Assert.True(await work.RunAsync((_, _) => Task.FromResult(true), TimeSpan.FromSeconds(10), ct));

            // A deletion the UseCase projection saved is looked for once its handler says it is committed.
            await using (var connection = await Database.OpenConnectionAsync(ct))
                await UseCaseDeletions.ReopenAsync(connection, [Guid.NewGuid()], DateTimeOffset.UtcNow, ct);
            await Task.Delay(TimeSpan.FromSeconds(1.5), ct);
            Assert.Equal(started, statements.Count);
            using (var scope = services.CreateScope())
            {
                var db = scope.ServiceProvider.GetRequiredService<RouterDbContext>();
                await new UseCaseDeletionHandler(db, TimeProvider.System, Due).OnCaughtUpAsync("usecases", ct);
            }
            await UntilAsync(async () => await Scalar<string>("SELECT status FROM use_case_deletion") == UseCaseDeletionStatus.Done,
                "The deletion was not taken up.");

            // Idle again.
            var deleted = await SettledAsync(statements);
            await Task.Delay(TimeSpan.FromSeconds(2), ct);
            Assert.Equal(deleted, statements.Count);
        }
        finally
        {
            await loop.StopAsync(CancellationToken.None);
        }
    }

    private static Task UntilAsync(Func<bool> condition, string message) => UntilAsync(() => Task.FromResult(condition()), message);

    private static async Task UntilAsync(Func<Task<bool>> condition, string message)
    {
        var deadline = DateTime.UtcNow + Wait;
        while (!await condition())
        {
            Assert.True(DateTime.UtcNow < deadline, message);
            await Task.Delay(100, TestContext.Current.CancellationToken);
        }
    }

    /// <summary>The count once it has not changed for a second.</summary>
    private static async Task<int> SettledAsync(StatementCounter statements)
    {
        var deadline = DateTime.UtcNow + Wait;
        var last = -1;
        while (statements.Count != last)
        {
            Assert.True(DateTime.UtcNow < deadline, "The loop kept running statements.");
            last = statements.Count;
            await Task.Delay(TimeSpan.FromSeconds(1), TestContext.Current.CancellationToken);
        }
        return last;
    }

    /// <summary>Counts what Npgsql logs about the commands it runs on a data source.</summary>
    private sealed class StatementCounter : ILoggerProvider, ILogger
    {
        private int _count;

        public int Count => Volatile.Read(ref _count);

        public ILogger CreateLogger(string categoryName) => categoryName == "Npgsql.Command" ? this : NullLogger.Instance;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            Interlocked.Increment(ref _count);

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public void Dispose()
        {
        }
    }
}
