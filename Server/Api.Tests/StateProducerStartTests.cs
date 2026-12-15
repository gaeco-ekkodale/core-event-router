// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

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

/// <summary>The routing loop against a real broker and PostgreSQL, before it routes anything.</summary>
public sealed class StateProducerStartTests(KafkaFixture kafka) : PostgresTest, IClassFixture<KafkaFixture>
{
    [Fact]
    public async Task TheLoop_InitializesTheStateProducer_AbortingATransactionACrashedRouterLeftOpen()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        Assert.SkipWhen(kafka.SkipReason is not null, kafka.SkipReason ?? string.Empty);
        var options = new KafkaOptions { Address = kafka.Address };
        var topic = GraphTopics.Current(Guid.NewGuid());
        using (var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = kafka.Address }).Build())
        {
            await admin.CreateTopicsAsync([new TopicSpecification
            {
                Name = topic, NumPartitions = 1, ReplicationFactor = 1, Configs = new Dictionary<string, string>(GraphTopics.StateConfigs),
            }]);
        }

        // The crashed router: a fan-out sent, never committed. The broker alone would abort it after 5 minutes.
        using var crashed = new ProducerBuilder<string, string>(new ProducerConfig
        {
            BootstrapServers = kafka.Address,
            TransactionalId = options.StateTransactionalId,
            TransactionTimeoutMs = 300_000,
        }).Build();
        crashed.InitTransactions(TimeSpan.FromSeconds(30));
        crashed.BeginTransaction();
        await crashed.ProduceAsync(topic, new Message<string, string> { Key = GraphKeys.Node("b1"), Value = "{}" }, TestContext.Current.CancellationToken);
        // read_committed readers stop before the open transaction.
        Assert.Equal(0, CommittedEnd(topic));

        // The projections are behind: the loop sends nothing.
        Rules.Ready = false;
        using var producer = new RouterProducer(MicrosoftOptions.Create(options), MicrosoftOptions.Create(Options), NullLogger<RouterProducer>.Instance);
        var processor = new RouterProcessor(Database, new GraphStore(), Rules, Rules, producer, new TestAssignments(), Activity, Due, MicrosoftOptions.Create(Options),
            TimeProvider.System, NullLogger<RouterProcessor>.Instance);
        await using var services = new ServiceCollection()
            .AddDbContext<RouterDbContext>(o => o.UseNpgsql(ConnectionString))
            .BuildServiceProvider();
        using var loop = new InboxConsumer(services.GetRequiredService<IServiceScopeFactory>(), MicrosoftOptions.Create(options), MicrosoftOptions.Create(Options),
            processor, producer, new RouterWork(), Due, Activity, Rules, NullLogger<InboxConsumer>.Instance);
        await loop.StartAsync(TestContext.Current.CancellationToken);
        try
        {
            // Past the aborted message at 0 and the abort marker at 1.
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(20);
            while (CommittedEnd(topic) != 2)
            {
                Assert.True(DateTime.UtcNow < deadline, "The open transaction was not aborted.");
                await Task.Delay(200, TestContext.Current.CancellationToken);
            }
        }
        finally
        {
            await loop.StopAsync(CancellationToken.None);
        }
    }

    /// <summary>Where a <c>read_committed</c> reader of the topic ends: its last stable offset.</summary>
    private long CommittedEnd(string topic)
    {
        using var consumer = new ConsumerBuilder<Ignore, Ignore>(new ConsumerConfig
        {
            BootstrapServers = kafka.Address,
            GroupId = "test-end",
            IsolationLevel = IsolationLevel.ReadCommitted,
        }).Build();
        return consumer.QueryWatermarkOffsets(new TopicPartition(topic, 0), TimeSpan.FromSeconds(10)).High.Value;
    }
}
