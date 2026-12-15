// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Text;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Gaeco.EventRouter.Api.Data;
using Gaeco.EventRouter.Api.Graph;
using Gaeco.EventRouter.Api.Kafka;
using Gaeco.EventRouter.Api.Options;
using Gaeco.EventRouter.Api.Routing;
using Gaeco.Graph.Contracts;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using MicrosoftOptions = Microsoft.Extensions.Options.Options;

namespace Gaeco.EventRouter.Api.Tests;

using static Gaeco.EventRouter.Api.Tests.TestGraph;

/// <summary>The routing loop against a real broker and PostgreSQL: start positions that cannot be read at first.</summary>
public sealed class InboxRecoveryTests(KafkaFixture kafka) : PostgresTest, IClassFixture<KafkaFixture>
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(45);

    [Fact]
    public async Task StartPositionsThatCannotBeReadAtFirst_AreReadAgain_AndTheInboxIsReadOnce()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        Assert.SkipWhen(kafka.SkipReason is not null, kafka.SkipReason ?? string.Empty);
        var ct = TestContext.Current.CancellationToken;
        var inbox = GraphTopics.Inbox(ExcelModule);
        using (var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = kafka.Address }).Build())
            await admin.CreateTopicsAsync([new TopicSpecification { Name = inbox, NumPartitions = 1, ReplicationFactor = 1 }]);
        using (var producer = new ProducerBuilder<string?, string>(new ProducerConfig { BootstrapServers = kafka.Address }).Build())
        {
            var message = Message(Upsert("b1", values: Values((Name, "A"))), eventId: "e-1");
            var headers = new Headers();
            foreach (var (name, value) in message.Headers)
                headers.Add(name, Encoding.UTF8.GetBytes(value));
            await producer.ProduceAsync(inbox, new Message<string?, string> { Key = message.Key, Value = message.Value, Headers = headers }, ct);
        }

        // The saved positions are read through a context whose database is unreachable at first.
        var reachable = false;
        var options = new KafkaOptions { Address = kafka.Address };
        using var sender = new RouterProducer(MicrosoftOptions.Create(options), MicrosoftOptions.Create(Options), NullLogger<RouterProducer>.Instance);
        var processor = new RouterProcessor(Database, new GraphStore(), Rules, Rules, sender, new TestAssignments(), Activity, Due, MicrosoftOptions.Create(Options),
            TimeProvider.System, NullLogger<RouterProcessor>.Instance);
        await using var services = new ServiceCollection()
            .AddDbContext<RouterDbContext>(o => o.UseNpgsql(reachable ? ConnectionString : "Host=127.0.0.1;Port=1;Database=none;Username=none;Password=none;Timeout=1"))
            .BuildServiceProvider();
        using var loop = new InboxConsumer(services.GetRequiredService<IServiceScopeFactory>(), MicrosoftOptions.Create(options), MicrosoftOptions.Create(Options),
            processor, sender, new RouterWork(), Due, Activity, Rules, NullLogger<InboxConsumer>.Instance);
        await loop.StartAsync(ct);
        try
        {
            await Task.Delay(TimeSpan.FromSeconds(5), ct);
            Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM node"));
            Assert.Equal(0L, await Scalar<long>("SELECT count(*) FROM inbox_checkpoint"));

            reachable = true;
            var deadline = DateTime.UtcNow + Wait;
            while (await Scalar<long>("SELECT count(*) FROM node") == 0)
            {
                Assert.True(DateTime.UtcNow < deadline, "The inbox was not read once the start positions could be read.");
                await Task.Delay(100, ct);
            }
        }
        finally
        {
            await loop.StopAsync(CancellationToken.None);
        }

        Assert.Equal(1L, await Scalar<long>($"SELECT next_offset FROM inbox_checkpoint WHERE topic = '{inbox}'"));
        Assert.Equal("A", (await SavedAsync()).Node("b1")!.Properties[Name].Value);
        Assert.Equal(1L, await Scalar<long>("SELECT count(*) FROM batch WHERE single"));
    }
}
