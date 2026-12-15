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
using Microsoft.Extensions.Logging;
using Gaeco.EventRouter.Api.Graph;
using Gaeco.EventRouter.Api.Routing;
using Gaeco.Graph.Contracts;

namespace Gaeco.EventRouter.Api.Tests;

using static Gaeco.EventRouter.Api.Tests.TestGraph;

/// <summary>
/// How fast a large run goes through staging and processing against PostgreSQL. Kafka is replaced by
/// a sender that only collects and times the first and the last message; the numbers are written to
/// the test output. The run of 230 000 events needs <c>EVENTROUTER_TEST_LARGE=1</c>.
/// </summary>
public sealed class ThroughputTests(ITestOutputHelper output) : PostgresTest
{
    private static readonly bool Large = Environment.GetEnvironmentVariable("EVENTROUTER_TEST_LARGE") == "1";

    [Theory]
    [Trait("Category", "Throughput")]
    [InlineData(40_000, 10_000)]
    [InlineData(57_000, 173_000)]
    public async Task ALargeRun_IsStagedAndAppliedInBulk(int nodes, int relations)
    {
        Assert.SkipWhen(Server is null, "EVENTROUTER_TEST_POSTGRES is not set.");
        Assert.SkipWhen(nodes + relations > 100_000 && !Large, "EVENTROUTER_TEST_LARGE is not set.");
        AddReaders([Building, Storey]);
        output.WriteLine($"Use cases reading everything: {Readers}");
        var graph = new GraphStore();
        var processor = Processor(graph, new OutputLogger(output));

        var created = await Measure("create", "r-create", Events(nodes, relations, changed: false), processor);
        Assert.Equal(DecisionOutcome.Accepted, created.Outcome);
        Assert.Equal((nodes, relations), await CountsAsync());

        // A source sends its complete state again, with a tenth of the heights changed.
        var updated = await Measure("update", "r-update", Events(nodes, relations, changed: true), processor);
        Assert.Equal(DecisionOutcome.Accepted, updated.Outcome);
        Assert.Equal((nodes, relations), await CountsAsync());
        // Between steps the router holds nothing of the graph.
        Assert.Equal(0, graph.NodeCount);
    }

    private async Task<(int Nodes, int Relations)> CountsAsync() =>
        ((int)await Scalar<long>("SELECT count(*) FROM node"), (int)await Scalar<long>("SELECT count(*) FROM relation WHERE cardinality(sources) > 0"));

    /// <summary>Storeys and buildings; each relation from a node to one of the next ones, all keys distinct.</summary>
    private static List<InboxEvent> Events(int nodes, int relations, bool changed) =>
        Enumerable.Range(0, nodes)
            .Select(i => (InboxEvent)Upsert($"n{i:D6}", i % 10 == 0 ? Storey : Building,
                i % 10 == 0
                    ? Values((Name, $"Storey {i}"))
                    : Values((Name, $"Building {i}"), (Hoehe, (i % 50 + (changed && i % 10 == 1 ? 1 : 0)).ToString()), (Baujahr, (1900 + i % 120).ToString()))))
            .Concat(Enumerable.Range(0, relations).Select(j =>
            {
                var subject = j % nodes;
                return (InboxEvent)Relation($"n{subject:D6}", $"n{(subject + 1 + 7 * (j / nodes)) % nodes:D6}");
            }))
            .ToList();

    /// <summary>Writes the processor's log lines of a run (with its timings) to the test output.</summary>
    private sealed class OutputLogger(ITestOutputHelper output) : ILogger<RouterProcessor>
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Information;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            var line = formatter(state, exception);
            if (!line.StartsWith("Run ", StringComparison.Ordinal) && !line.StartsWith("Loaded", StringComparison.Ordinal))
                return;
            output.WriteLine("  " + line);
        }
    }

    private async Task<UnitResult> Measure(string label, string runId, List<InboxEvent> bodies, RouterProcessor processor)
    {
        var messages = bodies.Select(b => Message(b, batchId: runId)).ToList();
        messages.Add(Message(Completed(runId)));
        Sender.Sent.Clear();

        var watch = Stopwatch.StartNew();
        foreach (var batch in messages.Chunk(Options.ReadSize))
            await processor.ProcessMessagesAsync(batch, CancellationToken.None);
        var staged = watch.ElapsedMilliseconds;

        BatchTimings? timings = null;
        processor.Timings = t => timings = t;
        var run = Stopwatch.StartNew();
        (Sender.Clock, Sender.FirstSentAt, Sender.LastSentAt) = (run, null, null);
        var result = Assert.Single(await processor.ProcessReadyBatchesAsync(CancellationToken.None));
        var processed = run.ElapsedMilliseconds;
        Sender.Clock = null;

        output.WriteLine(
            $"{label}: {bodies.Count} events; staging {staged} ms ({bodies.Count * 1000.0 / staged:0}/s); run {processed} ms: " +
            $"checked and applied at {timings?.AppliedMs}, " +
            $"first state sent at {Sender.FirstSentAt}, last at {Sender.LastSentAt}, saved at {timings?.SavedMs}; " +
            $"staging to last state {staged + Sender.LastSentAt} ms, to saved {staged + processed} ms; " +
            $"{result.Nodes} nodes, {result.Relations} relations, {Sender.Sent.Count} messages");
        return result;
    }
}
