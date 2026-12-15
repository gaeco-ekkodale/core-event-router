// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Security.Claims;
using System.Text.Encodings.Web;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Gaeco.EventRouter.Api.Debug;
using Gaeco.EventRouter.Api.Kafka;
using Gaeco.EventRouter.Api.Options;
using Gaeco.EventRouter.Api.Routing;
using Gaeco.Graph.Contracts;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;

namespace Gaeco.EventRouter.Api.Tests;

using static Gaeco.EventRouter.Api.Tests.TestGraph;

/// <summary>
/// The router's API in memory, against a database of its own on the server of
/// <c>EVENTROUTER_TEST_POSTGRES</c>. Kafka is replaced: no inbox consumer and no projections run, a
/// small loop does the work the API queues, messages are recorded, the broker and the pick lists are
/// fixed, and the broker checks no rights. A request is an admin's unless it says otherwise in <see cref="RoleHeader"/>.
/// </summary>
public sealed class RouterApiFactory : WebApplicationFactory<Program>, IAsyncLifetime
{
    public const string RoleHeader = "X-Test-Role";
    public const string ClientId = "core-event-router";

    public static new readonly string? Server = Environment.GetEnvironmentVariable("EVENTROUTER_TEST_POSTGRES");

    private readonly string _database = "eventrouter_api_" + Guid.NewGuid().ToString("N")[..12];

    public RecordingMessages Sent { get; } = new();
    internal FixedRules Rules { get; } = new();

    protected override void ConfigureWebHost(IWebHostBuilder builder)
    {
        var server = new NpgsqlConnectionStringBuilder(Server);
        builder.UseEnvironment("Testing");
        builder.UseSetting("Postgres:Host", server.Host);
        builder.UseSetting("Postgres:Port", server.Port.ToString());
        builder.UseSetting("Postgres:Database", _database);
        builder.UseSetting("Postgres:User", server.Username);
        builder.UseSetting("Postgres:Password", server.Password);
        builder.UseSetting("Kafka:Address", "localhost:1");
        builder.UseSetting(AppClient.IdKey, ClientId);
        builder.UseSetting(AppClient.SecretKey, "unused");
        builder.UseSetting("Kafka:TokenEndpoint", "http://localhost:1/token");
        builder.UseSetting("Keycloak:ServerUrl", "http://localhost:1");
        builder.UseSetting("Keycloak:Realm", "test");

        builder.ConfigureLogging(logging => logging.SetMinimumLevel(LogLevel.Warning));
        builder.ConfigureTestServices(services =>
        {
            services.RemoveAll<IHostedService>();
            services.AddHostedService<TestLoop>();
            services.RemoveAll<IMessageSender>();
            services.AddSingleton<IMessageSender>(Sent);
            services.RemoveAll<IBrokerView>();
            services.AddSingleton<IBrokerView, FixedBroker>();
            services.RemoveAll<IAclView>();
            services.AddSingleton<IAclView, NoAuthorization>();
            services.RemoveAll<IGraphRules>();
            services.RemoveAll<IRulePreparer>();
            services.AddSingleton<IGraphRules>(Rules);
            services.AddSingleton<IRulePreparer>(Rules);
            services.RemoveAll<IDebugCatalog>();
            services.AddSingleton<IDebugCatalog, FixedCatalog>();
            services.AddAuthentication(TestAuth.Scheme).AddScheme<AuthenticationSchemeOptions, TestAuth>(TestAuth.Scheme, _ => { });
        });
    }

    protected override void ConfigureClient(HttpClient client)
    {
        client.DefaultRequestHeaders.Add(RoleHeader, "admin");
        client.Timeout = TimeSpan.FromMinutes(2);
    }

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public override async ValueTask DisposeAsync()
    {
        await base.DisposeAsync();
        if (Server is null)
            return;
        NpgsqlConnection.ClearAllPools();
        await using var admin = new NpgsqlConnection(Server);
        await admin.OpenAsync();
        await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS {_database} WITH (FORCE)", admin);
        await drop.ExecuteNonQueryAsync();
    }

    /// <summary>Runs in the router's loop, which is the graph's only writer.</summary>
    public Task<T> InLoopAsync<T>(Func<RouterProcessor, CancellationToken, Task<T>> work) =>
        Services.GetRequiredService<RouterWork>().RunAsync(work, TimeSpan.FromMinutes(2), CancellationToken.None);

    /// <summary>Does the queued work of the API, as the inbox consumer does between its batches.</summary>
    private sealed class TestLoop(RouterProcessor processor, RouterWork work) : BackgroundService
    {
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            await processor.ResetGraphAsync(stoppingToken);
            while (!stoppingToken.IsCancellationRequested)
            {
                while (work.TryTake(out var queued))
                {
                    try
                    {
                        await queued(processor, stoppingToken);
                    }
                    catch (Exception) when (!stoppingToken.IsCancellationRequested)
                    {
                        // The caller gets the exception; the processor loads the graph again if it has to.
                    }
                }
                await Task.Delay(5, stoppingToken);
            }
        }
    }

    /// <summary>An admin of the router's client, a user without the role, or nobody.</summary>
    private sealed class TestAuth(IOptionsMonitor<AuthenticationSchemeOptions> options, ILoggerFactory logger, UrlEncoder encoder)
        : AuthenticationHandler<AuthenticationSchemeOptions>(options, logger, encoder)
    {
        public new const string Scheme = "Test";

        protected override Task<AuthenticateResult> HandleAuthenticateAsync()
        {
            if (!Request.Headers.TryGetValue(RoleHeader, out var role) || role.Count == 0)
                return Task.FromResult(AuthenticateResult.NoResult());
            var access = System.Text.Json.JsonSerializer.Serialize(new Dictionary<string, object> { [ClientId] = new { roles = new[] { role[0] } } });
            var identity = new ClaimsIdentity([new Claim("sub", "sub-test"), new Claim("name", "Test Admin"), new Claim("resource_access", access)], Scheme);
            return Task.FromResult(AuthenticateResult.Success(new AuthenticationTicket(new ClaimsPrincipal(identity), Scheme)));
        }
    }

    /// <summary>
    /// An inbox, a state topic, the state topic of a deleted use case, a package topic whose settings
    /// the router may not read and a topic it may not describe; the router's inbox group, a reader of the state topic, one that commits
    /// nothing and one the router may not describe.
    /// </summary>
    internal sealed class FixedBroker : IBrokerView
    {
        public const string Package = "ekkodale.gaeco.core-guideline.public.guidelines";
        public const string Hidden = "ekkodale.gaeco.app-secret.public.things";
        public const string Refused = "No right to describe it.";
        public static readonly Guid DeletedUseCase = Guid.Parse("0d0d0d0d-0000-4000-8000-000000000001");

        public Task<IReadOnlyList<(string Topic, int Partition, long End)>> EndsAsync() =>
            Task.FromResult<IReadOnlyList<(string, int, long)>>([(GraphTopics.Inbox(ExcelModule), 0, 7), (GraphTopics.Current(UseCase), 0, 42)]);

        public Task<BrokerSnapshot> SnapshotAsync(CancellationToken cancellationToken) => Task.FromResult(new BrokerSnapshot(
            DateTimeOffset.UtcNow,
            [
                new TopicSnapshot(GraphTopics.Inbox(ExcelModule), 1, Offsets(7), "delete"),
                new TopicSnapshot(GraphTopics.Current(UseCase), 1, Offsets(42), "compact"),
                new TopicSnapshot(GraphTopics.Current(DeletedUseCase), 1, Offsets(3), "compact"),
                new TopicSnapshot(Package, 2, new Dictionary<int, long> { [0] = 10, [1] = 5 }, null, CleanupError: Refused),
                new TopicSnapshot(Hidden, 1, new Dictionary<int, long>(), null, Error: Refused),
            ],
            [
                Group("core-event-router.inbox", GraphTopics.Inbox(ExcelModule), 7),
                Group("core-instance.graph-current", GraphTopics.Current(UseCase), 40),
                new GroupSnapshot("app-mapviewer.current", "Stable", 1, ["rdkafka"], new Dictionary<string, IReadOnlyDictionary<int, long>>(),
                    new HashSet<string> { GraphTopics.Current(UseCase) }),
                new GroupSnapshot("app-audit.all", null, null, [], new Dictionary<string, IReadOnlyDictionary<int, long>>(), new HashSet<string>(), Refused),
            ]));

        private static Dictionary<int, long> Offsets(long offset) => new() { [0] = offset };

        private static GroupSnapshot Group(string group, string topic, long committed) => new(
            group, "Stable", 1, ["rdkafka"],
            new Dictionary<string, IReadOnlyDictionary<int, long>> { [topic] = Offsets(committed) },
            new HashSet<string> { topic });
    }

    /// <summary>A broker without authorization: it has no ACLs to describe, so every module may use every use case.</summary>
    private sealed class NoAuthorization : IAclView
    {
        public Task<IReadOnlyList<AclBinding>> DescribeTopicAclsAsync(string topic, CancellationToken cancellationToken) =>
            throw new KafkaException(ErrorCode.SecurityDisabled);
    }

    /// <summary>The use cases and classifications of <see cref="TestGraph"/>.</summary>
    private sealed class FixedCatalog : IDebugCatalog
    {
        public Task<IReadOnlyList<DebugUseCase>> UseCasesAsync(CancellationToken cancellationToken) =>
            Task.FromResult<IReadOnlyList<DebugUseCase>>([new(UseCase, "Bürogebäude Nord"), new(OtherUseCase, "Brücke A7")]);

        public Task<IReadOnlyList<DebugClassification>> ClassificationsAsync(Guid useCase, CancellationToken cancellationToken) =>
            Task.FromResult<IReadOnlyList<DebugClassification>>(useCase == UseCase
                ? [new(Building, "Gebäude", true), new(Storey, "Geschoss", true), new("Pfeiler", null, false)]
                : []);

        public Task<IReadOnlyList<string>> PropertiesAsync(string classification, CancellationToken cancellationToken) =>
            Task.FromResult<IReadOnlyList<string>>(classification == Building ? [Baujahr, Hoehe, Name] : classification == Storey ? [Name] : []);
    }
}

/// <summary>Takes what a producer would send.</summary>
public sealed class RecordingMessages : IMessageSender
{
    private readonly List<OutgoingMessage> _sent = [];

    public IReadOnlyList<OutgoingMessage> Sent
    {
        get
        {
            lock (_sent)
                return [.. _sent];
        }
    }

    public Task<IMessageTransaction> BeginAsync(CancellationToken cancellationToken) =>
        Task.FromResult<IMessageTransaction>(new Transaction(this));

    public Task DeleteTopicAsync(string topic, CancellationToken cancellationToken) => Task.CompletedTask;

    private sealed class Transaction(RecordingMessages owner) : IMessageTransaction
    {
        private readonly List<OutgoingMessage> _pending = [];

        public Task SendAsync(IReadOnlyList<OutgoingMessage> messages, CancellationToken cancellationToken)
        {
            _pending.AddRange(messages);
            return Task.CompletedTask;
        }

        public Task CommitAsync(CancellationToken cancellationToken)
        {
            lock (owner._sent)
                owner._sent.AddRange(_pending);
            return Task.CompletedTask;
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
