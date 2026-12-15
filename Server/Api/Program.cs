// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Text.Json.Serialization;
using Gaeco.EventRouter.Api.Data;
using Gaeco.EventRouter.Api.Graph;
using Gaeco.EventRouter.Api.Debug;
using Gaeco.EventRouter.Api.Kafka;
using Gaeco.EventRouter.Api.Options;
using Gaeco.EventRouter.Api.Progress;
using Gaeco.EventRouter.Api.Routing;
using Gaeco.Access.Projection;
using Gaeco.Guideline.Projection;
using Gaeco.Ontology.Projection;
using Gaeco.UseCase.Projection;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using Npgsql;

var builder = WebApplication.CreateBuilder(args);
var configuration = builder.Configuration;

var client = AppClient.Read(configuration);
builder.Services.AddOptions<KafkaOptions>().Bind(configuration.GetSection(KafkaOptions.SectionName))
    .Configure(o => (o.ClientId, o.ClientSecret) = (client.Id, client.Secret))
    .ValidateDataAnnotations().ValidateOnStart();
builder.Services.AddOptions<RouterOptions>().Bind(configuration.GetSection(RouterOptions.SectionName))
    .ValidateDataAnnotations().ValidateOnStart();
builder.Services.AddOptions<PostgresOptions>().Bind(configuration.GetSection(PostgresOptions.SectionName))
    .ValidateDataAnnotations().ValidateOnStart();
builder.Services.AddOptions<KeycloakOptions>().Bind(configuration.GetSection(KeycloakOptions.SectionName))
    .Configure(o => o.ClientId = client.Id)
    .ValidateDataAnnotations().ValidateOnStart();
builder.Services.AddAdminAuthorization();
// The debug plugin runs in the PluginHost's page and sends a bearer token, no cookies.
builder.Services.AddCors(o => o.AddDefaultPolicy(p => p.AllowAnyOrigin().AllowAnyHeader().AllowAnyMethod()));

builder.Services.AddDbContext<RouterDbContext>((sp, o) => o.UseNpgsql(sp.GetRequiredService<IOptions<PostgresOptions>>().Value.ConnectionString));
// The routing loop's own connections, for its bulk statements outside EF. Every command and batch on
// them may wait Router:SaveTimeout: paging a large deletion or fan-out takes longer than 30 s on slow disks.
builder.Services.AddSingleton(sp =>
{
    var source = new NpgsqlDataSourceBuilder(sp.GetRequiredService<IOptions<PostgresOptions>>().Value.ConnectionString);
    source.ConnectionStringBuilder.CommandTimeout = (int)sp.GetRequiredService<IOptions<RouterOptions>>().Value.SaveTimeout.TotalSeconds;
    return source.Build();
});

// The projections the changes are checked against, in the router's own database. Each reads its
// topic with a consumer group of the router and logs in like every other Kafka client of it.
var kafka = configuration.GetSection(KafkaOptions.SectionName).Get<KafkaOptions>() ?? new KafkaOptions();
(kafka.ClientId, kafka.ClientSecret) = (client.Id, client.Secret);
builder.Services.AddUseCaseProjection<RouterDbContext>(o =>
{
    o.ConsumerGroup = kafka.ConsumerGroup("usecase");
    o.BootstrapServers = kafka.Address;
    o.ConfigureKafka = kafka.ApplyLogin;
});
// A deleted use case is saved as a request for the routing loop, in the projection's transaction.
builder.Services.AddUseCaseProjectionHandler<UseCaseDeletionHandler>();
// Changed rights are marked in the projections' transactions; the routing loop fans them out.
builder.Services.AddUseCaseProjectionHandler<RightsChangeHandler>();
// An upserted use case gets its state topic, which its readers look for.
builder.Services.AddUseCaseProjectionHandler<StateTopicHandler>();
builder.Services.AddGuidelineProjection<RouterDbContext>(o =>
{
    o.ConsumerGroup = kafka.ConsumerGroup("guideline");
    o.BootstrapServers = kafka.Address;
    o.ConfigureKafka = kafka.ApplyLogin;
});
// The relations the ontologies allow: object properties with domain, range and the class hierarchy.
builder.Services.AddOntologyProjection<RouterDbContext>(o =>
{
    o.ConsumerGroup = kafka.ConsumerGroup("ontology");
    o.BootstrapServers = kafka.Address;
    o.ConfigureKafka = kafka.ApplyLogin;
});
builder.Services.AddAccessProjection<RouterDbContext>(o =>
{
    o.ConsumerGroup = kafka.ConsumerGroup("access");
    o.BootstrapServers = kafka.Address;
    o.ConfigureKafka = kafka.ApplyLogin;
});
builder.Services.AddAccessProjectionHandler<RightsChangeHandler>();

builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddSingleton<GraphStore>();
builder.Services.AddSingleton<ProjectionRules>();
builder.Services.AddSingleton<IGraphRules>(sp => sp.GetRequiredService<ProjectionRules>());
builder.Services.AddSingleton<IRulePreparer>(sp => sp.GetRequiredService<ProjectionRules>());
builder.Services.AddSingleton<RouterActivity>();
builder.Services.AddSingleton<RouterProducer>();
builder.Services.AddSingleton<IMessageSender>(sp => sp.GetRequiredService<RouterProducer>());
builder.Services.AddSingleton<IBrokerView>(sp => sp.GetRequiredService<RouterProducer>());
builder.Services.AddSingleton<IAclView>(sp => sp.GetRequiredService<RouterProducer>());
// A module changes only the use cases it is assigned: those whose state topic its client may read.
builder.Services.AddSingleton<IUseCaseAssignment, UseCaseAssignment>();
builder.Services.AddSingleton<TopicWatch>();
builder.Services.AddSingleton<StateTopicRights>();
builder.Services.AddScoped<IDebugCatalog, ProjectionDebugCatalog>();
builder.Services.AddSingleton<RouterProcessor>();
builder.Services.AddSingleton<RouterWork>();
// The loop's steps that have work in the database; the projections' handlers mark theirs.
builder.Services.AddSingleton<DueSteps>();
builder.Services.AddHostedService<InboxConsumer>();
// The progress hub of every gaeco service: projections, batches and deletions, a few times a second.
builder.Services.AddSignalR();
builder.Services.AddSingleton<ProgressSnapshot>();
builder.Services.AddHostedService<ProgressBroadcastWorker>();
builder.Services.AddMemoryCache();
builder.Services.AddHealthChecks();
builder.Services.ConfigureHttpJsonOptions(o => o.SerializerOptions.Converters.Add(new JsonStringEnumConverter()));

var app = builder.Build();

// Creates the database if it is missing, then brings it to the latest migration.
using (var scope = app.Services.CreateScope())
    await scope.ServiceProvider.GetRequiredService<RouterDbContext>().Database.MigrateAsync();

app.UseCors();
app.UseAuthentication();
app.UseAuthorization();
app.MapHealthChecks("/health");
app.MapDebugApi();
// Unauthenticated by design, see ProgressHub: counts, steps and IDs only.
app.MapHub<ProgressHub>("/hubs/progress").AllowAnonymous();

await app.RunAsync();

/// <summary>The entry point; public so the API tests can host it.</summary>
public partial class Program;
