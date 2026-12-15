// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Gaeco.Graph.Contracts;
using static Gaeco.Graph.Projection.Tests.TestEvents;

namespace Gaeco.Graph.Projection.Tests;

/// <summary>The queries a service runs on the projection, as the README shows them.</summary>
public sealed class GraphQueriesTests(Containers containers) : IAsyncLifetime
{
    private DbProjection _projection = null!;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync()
    {
        _projection = await DbProjection.CreateAsync(containers);
        await _projection.ApplyAsync(UseCase1,
            Node("a"), Node("b"), Node("c", status: NodeStatus.Archived), Node("d") with { Values = new Dictionary<string, string?> { ["Name"] = "Lobby", ["Fire"] = "F90" } },
            Relation("a", "b"), Relation("a", "c"), Relation("a", "ghost"));
        await _projection.ApplyAsync(UseCase2, Node("a"));
        await _projection.DbAsync(async db =>
        {
            db.NodeNotes.Add(new NodeNote { UseCaseId = UseCase1, NodeId = "b", Text = "check" });
            db.NodeNotes.Add(new NodeNote { UseCaseId = UseCase1, NodeId = "gone", Text = "orphan" });
            return await db.SaveChangesAsync(Ct);
        });
    }

    public async ValueTask DisposeAsync()
    {
        if (_projection is not null)
            await _projection.DisposeAsync();
    }

    [Fact]
    public async Task VisibleRelations_HaveBothEndsActive_InTheSameUseCase()
    {
        await using var scope = _projection.Services.CreateAsyncScope();
        var queries = scope.ServiceProvider.GetRequiredService<IGraphQueries>();

        Assert.Equal(3, await queries.Relations.CountAsync(Ct));
        Assert.Equal(["a>b"], (await queries.VisibleRelations.ToListAsync(Ct)).Select(r => $"{r.Subject}>{r.Object}"));
    }

    [Fact]
    public async Task Queries_AreUntracked_AndJoinWithTheServicesOwnTables()
    {
        await using var scope = _projection.Services.CreateAsyncScope();
        var queries = scope.ServiceProvider.GetRequiredService<IGraphQueries>();
        var db = scope.ServiceProvider.GetRequiredService<SampleDbContext>();

        var joined = await (
            from note in db.NodeNotes
            join node in queries.Nodes on new { note.UseCaseId, note.NodeId } equals new { node.UseCaseId, node.NodeId }
            select new { note.Text, node.Classification }).ToListAsync(Ct);
        var orphans = await db.NodeNotes
            .Where(n => !queries.Nodes.Any(p => p.UseCaseId == n.UseCaseId && p.NodeId == n.NodeId))
            .Select(n => n.NodeId).ToListAsync(Ct);

        Assert.Equal(("check", "Room"), (Assert.Single(joined).Text, joined[0].Classification));
        Assert.Equal(["gone"], orphans);
        Assert.Empty(db.ChangeTracker.Entries());
    }

    [Fact]
    public async Task JsonbQueries_TranslateToContainmentAndKeyExistence()
    {
        await using var scope = _projection.Services.CreateAsyncScope();
        var queries = scope.ServiceProvider.GetRequiredService<IGraphQueries>();

        var fire = queries.Nodes.Where(n => n.UseCaseId == UseCase1 && EF.Functions.JsonContains(n.Values, """{"Fire": "F90"}"""));
        var withFire = queries.Nodes.Where(n => EF.Functions.JsonExists(n.Values, "Fire"));
        var emptyArea = queries.Nodes.Where(n => n.UseCaseId == UseCase1 && EF.Functions.JsonContains(n.Values, """{"Area": null}"""));

        Assert.Contains("@>", fire.ToQueryString());
        Assert.Contains("property_values", fire.ToQueryString());
        Assert.Contains("?", withFire.ToQueryString());
        Assert.Equal(["d"], await fire.Select(n => n.NodeId).ToListAsync(Ct));
        Assert.Equal(["d"], await withFire.Select(n => n.NodeId).ToListAsync(Ct));
        Assert.Equal(["a", "b", "c"], await emptyArea.OrderBy(n => n.NodeId).Select(n => n.NodeId).ToListAsync(Ct));
    }

    [Fact]
    public async Task GinIndexOfTheService_IsUsedByContainment()
    {
        var plan = await _projection.DbAsync(async db =>
        {
            await using var transaction = await db.Database.BeginTransactionAsync(Ct);
            await db.Database.ExecuteSqlRawAsync("SET LOCAL enable_seqscan = off", Ct);
            await using var command = db.Database.GetDbConnection().CreateCommand();
            command.Transaction = transaction.GetDbTransaction();
            command.CommandText = """EXPLAIN SELECT node_id FROM graph_node WHERE property_values @> '{"Fire": "F90"}'""";
            await using var reader = await command.ExecuteReaderAsync(Ct);
            var lines = new List<string>();
            while (await reader.ReadAsync(Ct))
                lines.Add(reader.GetString(0));
            return lines;
        });

        Assert.Contains(plan, line => line.Contains("IX_graph_node_property_values", StringComparison.Ordinal));
    }
}
