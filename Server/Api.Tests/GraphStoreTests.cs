// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Gaeco.EventRouter.Api.Graph;

namespace Gaeco.EventRouter.Api.Tests;

using static Gaeco.EventRouter.Api.Tests.TestGraph;

/// <summary>The store's units with a copy limit, and the small collections the nodes are made of.</summary>
public sealed class GraphStoreTests
{
    private static readonly DateTimeOffset At = DateTimeOffset.FromUnixTimeMilliseconds(1_800_000_000_000);

    private static GraphStore WithNodes(params string[] ids)
    {
        var graph = new GraphStore();
        foreach (var id in ids)
            graph.Load(new GraphNode { Id = id, Classification = Building, Version = 1 });
        return graph;
    }

    [Fact]
    public void WithinItsCopyLimit_ARollbackPutsBackWhatTheUnitTouched()
    {
        var graph = WithNodes("b1", "b2");
        graph.Begin(copyLimit: 3);
        graph.EditNode("b1").Version = 7;
        graph.EditNode("b2").Version = 8;
        graph.AddNode("b3", Building, At);
        graph.Rollback();

        Assert.False(graph.Stale);
        Assert.Equal([1L, 1L], graph.Nodes.Select(n => n.Version));
        Assert.Null(graph.Node("b3"));
    }

    [Fact]
    public void PastItsCopyLimit_ARollbackLeavesTheStoreStale_UntilItIsCleared()
    {
        var graph = WithNodes("b1", "b2");
        graph.Begin(copyLimit: 1);
        graph.EditNode("b1").Version = 7;
        graph.EditNode("b2").Version = 8;
        graph.Rollback();

        Assert.True(graph.Stale);
        Assert.Throws<InvalidOperationException>(() => graph.Begin());
        graph.Clear();
        Assert.False(graph.Stale);
        graph.Begin();
        graph.Commit();
    }

    [Fact]
    public void PastItsCopyLimit_ACommitStillSaysWhatTheUnitTouched()
    {
        var graph = WithNodes("b1", "b2");
        graph.Begin(copyLimit: 1);
        graph.EditNode("b1").Version = 2;
        graph.EditNode("b2").Version = 2;
        var changes = graph.Commit();

        Assert.Equal(["b1", "b2"], changes.Nodes.Order());
        Assert.Equal(["b1", "b2"], graph.TakeChanges().Nodes.Order());
    }

    [Fact]
    public void ASmallMap_KeepsTheOrderOfAdding_AndRemovingMovesTheRestUp()
    {
        var map = new SmallMap<int>();
        map["a"] = 1;
        map["b"] = 2;
        map["c"] = 3;
        Assert.False(map.TryAdd("b", 9));
        map["b"] = 20;
        Assert.True(map.Remove("a"));
        Assert.False(map.Remove("a"));
        map["d"] = 4;

        Assert.Equal(["b", "c", "d"], map.Keys);
        Assert.Equal([20, 3, 4], map.Values);
        Assert.Equal(3, map.Count);
        Assert.True(map.ContainsKey(new string('c', 1)));
        Assert.Equal(0, map.GetValueOrDefault("a"));
        Assert.Throws<KeyNotFoundException>(() => map["a"]);
    }

    [Fact]
    public void ACopyOfASmallMap_ChangesApartFromIt()
    {
        var map = new SmallMap<string>(1);
        map["a"] = "1";
        var copy = new SmallMap<string>(map);
        copy["a"] = "2";
        copy["b"] = "3";
        map.Remove("a");

        Assert.Empty(map);
        Assert.Equal([new KeyValuePair<string, string>("a", "2"), new("b", "3")], copy);
    }

    [Fact]
    public void ASmallSet_HoldsEachItemOnce()
    {
        var set = new SmallSet();
        Assert.True(set.Add(Excel));
        Assert.False(set.Add(new string(Excel.ToCharArray())));
        Assert.True(set.Add(Instance));
        var copy = new SmallSet(set);
        Assert.True(set.Remove(Excel));

        Assert.Equal([Instance], set);
        Assert.Equal([Excel, Instance], copy);
        Assert.False(set.Contains(Excel));
    }
}
