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
using Gaeco.EventRouter.Api.Batches;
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

/// <summary>The routing loop against a real broker and PostgreSQL: the inbox order between batches and single changes.</summary>
public sealed class ReadOrderTests(KafkaFixture kafka) : PostgresTest, IClassFixture<KafkaFixture>
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(30);

    [Fact]
    public async Task ASingleChange_DoesNotOvertakeABatchCompletedBeforeIt_InTheSameFetch()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        Assert.SkipWhen(kafka.SkipReason is not null, kafka.SkipReason ?? string.Empty);
        var ct = TestContext.Current.CancellationToken;
        var inbox = GraphTopics.Inbox(ExcelModule);
        using (var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = kafka.Address }).Build())
            await admin.CreateTopicsAsync([new TopicSpecification { Name = inbox, NumPartitions = 1, ReplicationFactor = 1 }]);

        // The batch and, after it, a single change of the same source to the same value: all in the inbox before the loop reads.
        using (var producer = new ProducerBuilder<string?, string>(new ProducerConfig { BootstrapServers = kafka.Address, TransactionalId = "app-excelimport.test" }).Build())
        {
            producer.InitTransactions(Wait);
            producer.BeginTransaction();
            await ProduceAsync(producer, Message(Upsert("b1", values: Values((Name, "from the batch"))), batchId: "r1"));
            await ProduceAsync(producer, Message(Completed("r1")));
            producer.CommitTransaction(Wait);
            producer.BeginTransaction();
            await ProduceAsync(producer, Message(Upsert("b1", values: Values((Name, "from the single change"))), eventId: "e-later"));
            producer.CommitTransaction(Wait);
        }

        var options = new KafkaOptions { Address = kafka.Address };
        using var sender = new RouterProducer(MicrosoftOptions.Create(options), MicrosoftOptions.Create(Options), NullLogger<RouterProducer>.Instance);
        var processor = new RouterProcessor(Database, new GraphStore(), Rules, Rules, sender, new TestAssignments(), Activity, Due, MicrosoftOptions.Create(Options),
            TimeProvider.System, NullLogger<RouterProcessor>.Instance);
        await using var services = new ServiceCollection()
            .AddDbContext<RouterDbContext>(o => o.UseNpgsql(ConnectionString))
            .BuildServiceProvider();
        using var loop = new InboxConsumer(services.GetRequiredService<IServiceScopeFactory>(), MicrosoftOptions.Create(options), MicrosoftOptions.Create(Options),
            processor, sender, new RouterWork(), Due, Activity, Rules, NullLogger<InboxConsumer>.Instance);
        await loop.StartAsync(ct);
        try
        {
            var deadline = DateTime.UtcNow + Wait;
            while (await Scalar<long>($"SELECT count(*) FROM batch WHERE status <> '{BatchStatus.Staging}'") < 2)
            {
                Assert.True(DateTime.UtcNow < deadline, "The loop did not process the inbox.");
                await Task.Delay(100, ct);
            }
        }
        finally
        {
            await loop.StopAsync(CancellationToken.None);
        }

        Assert.Equal("from the single change", (await SavedAsync()).Node("b1")!.Properties[Name].Value);
    }

    private static Task ProduceAsync(IProducer<string?, string> producer, InboxMessage message)
    {
        var headers = new Headers();
        foreach (var (name, value) in message.Headers)
            headers.Add(name, Encoding.UTF8.GetBytes(value));
        return producer.ProduceAsync(message.Topic, new Message<string?, string> { Key = message.Key, Value = message.Value, Headers = headers });
    }
}
