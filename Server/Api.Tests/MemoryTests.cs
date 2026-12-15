// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Diagnostics;
using System.Runtime;
using Gaeco.EventRouter.Api.Graph;
using Gaeco.EventRouter.Api.Routing;
using Gaeco.Graph.Contracts;

namespace Gaeco.EventRouter.Api.Tests;

using static Gaeco.EventRouter.Api.Tests.TestGraph;

/// <summary>
/// How much memory the router needs for a graph like the largest one in use: 57 000 nodes with ten
/// values each, half of them with a second source, and 170 000 relations. The graph is built by two
/// runs; then, as after a start, a run of 227 000 events changes a value of every node.
/// Writes the managed heap after a full GC, the working set and the peaks during the runs to the test
/// output. Needs <c>EVENTROUTER_TEST_POSTGRES</c> and <c>EVENTROUTER_TEST_LARGE=1</c>; with
/// <c>EVENTROUTER_TEST_GCDUMP=&lt;folder&gt;</c> it also writes a gcdump of the loaded graph and one
/// while the run is sent (needs <c>dotnet-gcdump</c> on the path; with <c>EVENTROUTER_TEST_DUMP=full</c>
/// a full heap dump by <c>dotnet-dump</c>).
/// </summary>
/// <remarks>The GC settings are the test process's: set <c>DOTNET_gcServer</c> and the like to compare.</remarks>
public sealed class MemoryTests(ITestOutputHelper output) : PostgresTest
{
    private const int NodeCount = 57_000;
    private const int RelationCount = 170_000;
    private const string Ontology = "https://ibpdi.org/ontology/2.0/";
    private const string SourceA = "excel:3f1e9c2a-6b7d-4e8f-9a1b-2c3d4e5f6a7b";
    private const string SourceB = "excel:8a9b0c1d-2e3f-4a5b-6c7d-8e9f0a1b2c3d";

    private static readonly bool Large = Environment.GetEnvironmentVariable("EVENTROUTER_TEST_LARGE") == "1";
    private static readonly string? DumpFolder = Environment.GetEnvironmentVariable("EVENTROUTER_TEST_GCDUMP");

    private static readonly string[] Classes =
        ["Portfolio", "Site", "Land", "Building", "Storey", "Space", "RentalUnit", "Lease", "Contract", "Meter", "Equipment"];

    private static readonly string[] Fields =
        ["Name", "Code", "Description", "Address", "City", "PostalCode", "Area", "Height", "ConstructionYear", "Status", "Note"];

    private static readonly string[] Predicates = Classes.Select(c => $"{Ontology}has{c}").ToArray();

    [Fact]
    [Trait("Category", "Memory")]
    public async Task ARealisticGraph_LoadsAndRunsWithinItsMemory()
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        Assert.SkipWhen(!Large, "EVENTROUTER_TEST_LARGE is not set.");
        foreach (var name in Classes)
        {
            Rules.Defined.Add(Class(name));
            Rules.Released.Add((UseCase, Class(name)));
            Rules.MoreProperties[Class(name)] = Fields.Select(f => Property(name, f)).ToHashSet(StringComparer.Ordinal);
        }
        AddReaders(Classes.Select(Class));
        Sender.Discard = true;
        output.WriteLine($"Use cases reading everything: {Readers}");
        output.WriteLine($"GC: {string.Join(", ", GC.GetConfigurationVariables().Where(v => v.Key is "ServerGC" or "HeapCount" or "ConserveMemory" or "HeapHardLimit" or "ConcurrentGC").Select(v => $"{v.Key}={v.Value}"))}");
        Report("empty");

        await BuildAsync();
        Report("built");
        await DumpAsync("built");

        // As at a start: the router reads what a step needs from the database.
        var graph = new GraphStore();
        var processor = Processor(graph);
        await processor.ResetGraphAsync(CancellationToken.None);
        Report("started");
        await DumpAsync("started");

        await RunAsync(processor, "update", "r-update", Events(changed: true, nodes: true, relations: true), SourceA, dumpWhileSending: true);
        Report("after the update run");
        await DumpAsync("after-update");
        Assert.Equal(NodeCount, await Scalar<long>("SELECT count(*) FROM node"));
        Assert.Equal(RelationCount, await Scalar<long>("SELECT count(*) FROM relation WHERE cardinality(sources) > 0"));
        GC.KeepAlive(graph);
    }

    /// <summary>Source A delivers everything, source B half the nodes with two of A's values and one of its own.</summary>
    private async Task BuildAsync()
    {
        var processor = Processor(new GraphStore());
        await RunAsync(processor, "create", "r-create", Events(changed: false, nodes: true, relations: true), SourceA);
        await RunAsync(processor, "second source", "r-second", SecondSource(), SourceB);
    }

    private async Task RunAsync(RouterProcessor processor, string label, string runId, IEnumerable<InboxEvent> events, string source, bool dumpWhileSending = false)
    {
        var count = 0;
        var watch = Stopwatch.StartNew();
        foreach (var chunk in events.Chunk(Options.ReadSize))
        {
            count += chunk.Length;
            await processor.ProcessMessagesAsync(chunk.Select(e => Message(e, source: source, batchId: runId)).ToList(), CancellationToken.None);
        }
        await processor.ProcessMessagesAsync([Message(Completed(runId), source: source)], CancellationToken.None);
        var staged = watch.ElapsedMilliseconds;
        Collect();

        var sent = Sender.Count;
        if (dumpWhileSending && DumpFolder is not null)
            Sender.OnSend = () => DumpAsync($"{label}-sending").GetAwaiter().GetResult();
        using var sampler = new Sampler();
        watch.Restart();
        var result = Assert.Single(await processor.ProcessReadyBatchesAsync(CancellationToken.None));
        var processed = watch.ElapsedMilliseconds;
        var peak = sampler.Stop();
        Sender.OnSend = null;

        Assert.NotEqual(DecisionOutcome.Rejected, result.Outcome);
        output.WriteLine(
            $"{label}: {count} events staged in {staged} ms, run in {processed} ms; {result.Nodes} nodes, {result.Relations} relations, " +
            $"{Sender.Count - sent} messages; peak during the run: heap {Mb(peak.Heap)}, committed {Mb(peak.Committed)}, working set {Mb(peak.WorkingSet)}, private {Mb(peak.Private)}");
    }

    private static IEnumerable<InboxEvent> Events(bool changed, bool nodes, bool relations)
    {
        if (nodes)
        {
            for (var i = 0; i < NodeCount; i++)
            {
                var name = Classes[i % Classes.Length];
                yield return Upsert(NodeId(i), Class(name), Fields.Take(10).Select((f, k) => (Property(name, f), Value(i, k, changed))).ToDictionary(v => v.Item1, v => (string?)v.Item2));
            }
        }
        if (relations)
        {
            for (var j = 0; j < RelationCount; j++)
            {
                var subject = j % NodeCount;
                yield return Relation(NodeId(subject), NodeId((subject + 1 + 7 * (j / NodeCount)) % NodeCount)) with { Predicate = Predicates[subject % Predicates.Length] };
            }
        }
    }

    private static IEnumerable<InboxEvent> SecondSource()
    {
        for (var i = 0; i < NodeCount; i += 2)
        {
            var name = Classes[i % Classes.Length];
            yield return Upsert(NodeId(i), Class(name), new Dictionary<string, string?>
            {
                [Property(name, Fields[0])] = Value(i, 0, false),
                [Property(name, Fields[1])] = Value(i, 1, false),
                [Property(name, Fields[10])] = $"Checked on site, {i % 28 + 1:D2}.10.2026",
            });
        }
    }

    private static string Class(string name) => Ontology + name;
    private static string Property(string className, string field) => $"{Ontology}{className}/{field}";
    private static string NodeId(int i) => new Guid(i, (short)0x4b2a, unchecked((short)0x9c1d), 0x8e, 0x7f, 0x6a, 0x5b, 0x4c, 0x3d, 0x2e, 0x1f).ToString();

    /// <summary>Values as an import has them: names, codes, addresses, numbers; a changed run moves the height.</summary>
    private static string Value(int i, int field, bool changed) => field switch
    {
        0 => $"{Classes[i % Classes.Length]} {i}",
        1 => $"B-{i:D6}",
        2 => $"Object {i} of the portfolio, maintained by facility team {i % 40}",
        3 => $"Musterstraße {i % 300 + 1}",
        4 => (i % 5) switch { 0 => "Berlin", 1 => "Hamburg", 2 => "München", 3 => "Köln", _ => "Frankfurt am Main" },
        5 => $"{10000 + i % 89999}",
        6 => $"{i % 9000 + 100}.{i % 100:D2}",
        7 => $"{i % 50 + (changed ? 1 : 0)}",
        8 => $"{1900 + i % 120}",
        _ => i % 3 == 0 ? "planned" : "active",
    };

    private void Report(string label)
    {
        Collect();
        var info = GC.GetGCMemoryInfo(GCKind.FullBlocking);
        using var process = Process.GetCurrentProcess();
        output.WriteLine($"{label}: live heap after full GC {Mb(info.HeapSizeBytes - info.FragmentedBytes)} (heap {Mb(info.HeapSizeBytes)}), committed {Mb(info.TotalCommittedBytes)}, working set {Mb(process.WorkingSet64)}, private {Mb(process.PrivateMemorySize64)}");
    }

    private static void Collect()
    {
        GCSettings.LargeObjectHeapCompactionMode = GCLargeObjectHeapCompactionMode.CompactOnce;
        GC.Collect(2, GCCollectionMode.Forced, blocking: true, compacting: true);
        GC.WaitForPendingFinalizers();
        GC.Collect(2, GCCollectionMode.Forced, blocking: true, compacting: true);
    }

    private async Task DumpAsync(string label)
    {
        if (DumpFolder is null)
            return;
        Directory.CreateDirectory(DumpFolder);
        // EVENTROUTER_TEST_DUMP=full writes a full dump instead, for dotnet-dump analyze (dumpheap -stat -live).
        var full = Environment.GetEnvironmentVariable("EVENTROUTER_TEST_DUMP") == "full";
        var path = Path.Combine(DumpFolder, $"{label}.{(full ? "dmp" : "gcdump")}");
        using var dump = Process.Start(new ProcessStartInfo(full ? "dotnet-dump" : "dotnet-gcdump",
            full ? ["collect", "-p", Environment.ProcessId.ToString(), "-o", path, "--type", "Heap"] : ["collect", "-p", Environment.ProcessId.ToString(), "-o", path])
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        })!;
        await dump.WaitForExitAsync();
        output.WriteLine($"gcdump {path}: exit {dump.ExitCode}");
    }

    private static string Mb(long bytes) => $"{bytes / (1024.0 * 1024):0} MB";

    /// <summary>Samples the heap and the process every 20 ms until stopped; returns the maxima.</summary>
    private sealed class Sampler : IDisposable
    {
        private readonly CancellationTokenSource _stop = new();
        private readonly Task<(long Heap, long Committed, long WorkingSet, long Private)> _task;

        public Sampler() => _task = Task.Run(async () =>
        {
            (long Heap, long Committed, long WorkingSet, long Private) peak = default;
            using var process = Process.GetCurrentProcess();
            while (true)
            {
                process.Refresh();
                var info = GC.GetGCMemoryInfo();
                peak = (Math.Max(peak.Heap, GC.GetTotalMemory(false)), Math.Max(peak.Committed, info.TotalCommittedBytes),
                    Math.Max(peak.WorkingSet, process.WorkingSet64), Math.Max(peak.Private, process.PrivateMemorySize64));
                if (_stop.IsCancellationRequested)
                    return peak;
                try
                {
                    await Task.Delay(20, _stop.Token);
                }
                catch (OperationCanceledException)
                {
                }
            }
        });

        public (long Heap, long Committed, long WorkingSet, long Private) Stop()
        {
            _stop.Cancel();
            return _task.GetAwaiter().GetResult();
        }

        public void Dispose() => _stop.Dispose();
    }
}
