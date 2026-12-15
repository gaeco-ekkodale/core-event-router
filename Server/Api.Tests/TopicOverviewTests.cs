// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Confluent.Kafka.Admin;
using Gaeco.EventRouter.Api.Debug;
using Gaeco.EventRouter.Api.Kafka;
using Gaeco.EventRouter.Api.Options;
using Microsoft.Extensions.Logging.Abstractions;

namespace Gaeco.EventRouter.Api.Tests;

/// <summary>The flow map's view of the broker: who writes and reads which topic, and how fast.</summary>
public sealed class TopicOverviewTests
{
    private const string Router = "core-event-router";
    private const string State = "ekkodale.gaeco.graph.public.1f6b228a-b730-4c95-98d9-d12681a1ac39.current";
    private const string Inbox = "ekkodale.gaeco.graph.inbox.app-excelimport";
    private const string Guidelines = "ekkodale.gaeco.core-guideline.public.guidelines";
    private static readonly DateTimeOffset T0 = new(2026, 11, 5, 12, 0, 0, TimeSpan.Zero);

    private static Dictionary<int, long> At(params long[] offsets) =>
        offsets.Select((o, i) => (o, i)).ToDictionary(x => x.i, x => x.o);

    // ── names ──────────────────────────────────────────────────────────────────

    [Theory]
    [InlineData(Inbox, "inbox", "app-excelimport")]
    [InlineData("ekkodale.gaeco.graph.inbox.app-room-booking", "inbox", "app-room-booking")]
    [InlineData(State, "state", Router)]
    [InlineData(Guidelines, "package", "core-guideline")]
    [InlineData("ekkodale.gaeco.core-access.public.classificationrights", "package", "core-access")]
    [InlineData("ekkodale.gaeco.core-use-case.public.usecases", "package", "core-use-case")]
    [InlineData("ekkodale.gaeco.app-orchestrator.status", "other", "app-orchestrator")]
    [InlineData("ekkodale.gaeco.graph.audit", "other", Router)]
    public void Topic_HasKindAndWriterByItsName(string topic, string kind, string writer)
    {
        Assert.Equal(kind, TopicNames.KindOf(topic));
        Assert.Equal(writer, TopicNames.WriterOf(topic, Router));
    }

    [Theory]
    [InlineData("core-instance.graph-current", "core-instance")]
    [InlineData("core-event-router.inbox", Router)]
    [InlineData("core-use-case.graph", "core-use-case")]
    [InlineData("app-orchestrator.status", "app-orchestrator")]
    [InlineData("app-excelimport.access", "app-excelimport")]
    [InlineData("reports", "reports")]
    [InlineData("legacy.current", "legacy")]
    [InlineData("app-", "app-")]
    public void Group_BelongsToTheAppOfItsClientId(string group, string app) =>
        Assert.Equal(app, TopicNames.AppOfGroup(group));

    // ── rates and estimates ────────────────────────────────────────────────────

    [Fact]
    public void PerSecond_IsTheGrowthOverTheTimeBetweenTwoSamples()
    {
        Assert.Equal(1480, TopicRates.PerSecond(T0, At(280_469), T0.AddSeconds(30), At(280_469 + 44_400)));
        // Summed over the partitions in both samples.
        Assert.Equal(3, TopicRates.PerSecond(T0, At(10, 20), T0.AddSeconds(10), At(30, 30, 99)));
    }

    [Fact]
    public void PerSecond_IsUnknown_TooSoonWithoutCommonPartitionsOrAfterAReset()
    {
        Assert.Null(TopicRates.PerSecond(T0, At(1), T0.AddMilliseconds(500), At(100)));
        Assert.Null(TopicRates.PerSecond(T0, null, T0.AddSeconds(5), At(100)));
        Assert.Null(TopicRates.PerSecond(T0, new Dictionary<int, long> { [1] = 5 }, T0.AddSeconds(5), At(100)));
        Assert.Null(TopicRates.PerSecond(T0, At(500), T0.AddSeconds(5), At(0)));
        // A reset partition does not count; the others do.
        Assert.Equal(2, TopicRates.PerSecond(T0, At(500, 10), T0.AddSeconds(5), At(0, 20)));
    }

    [Fact]
    public void Lag_IsWhatIsLeftUpToTheEnds_PerPartition()
    {
        Assert.Equal(178_236, TopicRates.Lag(At(280_469), At(458_705)));
        Assert.Equal(5, TopicRates.Lag(At(10, 20), At(15, 20)));
        Assert.Equal(0, TopicRates.Lag(At(30), At(20)));
        Assert.Null(TopicRates.Lag(new Dictionary<int, long> { [3] = 1 }, At(5)));
    }

    [Fact]
    public void CatchUp_IsTheLagOverWhatTheReaderGains()
    {
        // instance: 1,480/s, 175,835 behind, about 2 min.
        Assert.Equal(175_835 / 1480.0, TopicRates.CatchUpSeconds(175_835, 1480, 0));
        Assert.Equal(1000 / 80.0, TopicRates.CatchUpSeconds(1000, 100, 20));
        Assert.Equal(0, TopicRates.CatchUpSeconds(0, null, 50));
        // Not gaining, or unknown: no estimate.
        Assert.Null(TopicRates.CatchUpSeconds(1000, 100, 100));
        Assert.Null(TopicRates.CatchUpSeconds(1000, 0, null));
        Assert.Null(TopicRates.CatchUpSeconds(1000, null, null));
        Assert.Null(TopicRates.CatchUpSeconds(null, 100, 0));
    }

    // ── one view from the samples ──────────────────────────────────────────────

    private static BrokerSnapshot Sample(DateTimeOffset at, long stateEnd, long instanceRead, long inboxEnd) => new(
        at,
        [
            new TopicSnapshot(Inbox, 1, At(inboxEnd), "delete"),
            new TopicSnapshot(State, 1, At(stateEnd), "compact"),
            new TopicSnapshot(Guidelines, 1, At(1556), null, CleanupError: "No right to describe it."),
        ],
        [
            new GroupSnapshot("core-instance.graph-current", "Stable", 1, ["rdkafka"],
                new Dictionary<string, IReadOnlyDictionary<int, long>> { [State] = At(instanceRead) }, new HashSet<string> { State }),
            new GroupSnapshot("app-mapviewer.current", "Stable", 1, ["rdkafka"],
                new Dictionary<string, IReadOnlyDictionary<int, long>>(), new HashSet<string> { State }),
            new GroupSnapshot("app-audit.all", null, null, [],
                new Dictionary<string, IReadOnlyDictionary<int, long>>(), new HashSet<string>(), "No right to describe it."),
        ]);

    [Fact]
    public void Compute_GivesWriteAndReadRatesLagAndCatchUp_FromTheFirstAndLatestSample()
    {
        var view = TopicRates.Compute(
        [
            Sample(T0, 458_705, 280_469, 229_000),
            Sample(T0.AddSeconds(5), 458_705, 287_869, 229_100),
            Sample(T0.AddSeconds(30), 458_705, 324_869, 229_336),
        ], Router);

        Assert.Equal((3, 30.0), (view.Samples, view.Seconds));
        var topics = view.Topics.ToDictionary(t => t.Topic.Topic);
        Assert.Equal(("inbox", "app-excelimport", 336 / 30.0), (topics[Inbox].Kind, topics[Inbox].Writer, topics[Inbox].WriteRate));
        Assert.Equal(("state", Router, 0.0), (topics[State].Kind, topics[State].Writer, topics[State].WriteRate));
        Assert.Equal(("package", "core-guideline", "No right to describe it."), (topics[Guidelines].Kind, topics[Guidelines].Writer, topics[Guidelines].Topic.CleanupError));

        var groups = view.Groups.ToDictionary(g => g.Group.Group);
        var instance = groups["core-instance.graph-current"];
        Assert.Equal("core-instance", instance.App);
        var read = Assert.Single(instance.Reads);
        Assert.Equal((State, 324_869L, 133_836L, 1480.0), (read.Topic, read.Committed, read.Lag, read.ReadRate));
        Assert.Equal(133_836 / 1480.0, read.CatchUpSeconds);

        // Assigned but never committed: nothing to measure.
        Assert.Equal(new GroupRead(State, null, null, null, null), Assert.Single(groups["app-mapviewer.current"].Reads));
        Assert.Equal(("app-audit", "No right to describe it."), (groups["app-audit.all"].App, groups["app-audit.all"].Group.Error));
        Assert.Empty(groups["app-audit.all"].Reads);
    }

    [Fact]
    public void Compute_WithOneSample_HasLagButNoRates()
    {
        var view = TopicRates.Compute([Sample(T0, 458_705, 280_469, 229_000)], Router);

        Assert.All(view.Topics, t => Assert.Null(t.WriteRate));
        var read = Assert.Single(view.Groups.Single(g => g.App == "core-instance").Reads);
        Assert.Equal((178_236L, (double?)null, (double?)null), (read.Lag, read.ReadRate, read.CatchUpSeconds));
    }

    [Fact]
    public void Readable_DropsTheCommittedStateTopicOfAClientThatMayNoLongerReadIt()
    {
        static GroupState Group(string group) => new(
            new GroupSnapshot(group, "Empty", 0, [], new Dictionary<string, IReadOnlyDictionary<int, long>> { [State] = At(190), [Guidelines] = At(9) }, new HashSet<string>()),
            TopicNames.AppOfGroup(group),
            [new GroupRead(Guidelines, 9, 0, null, null), new GroupRead(State, 190, 4000, null, null)]);
        var read = new AclBinding
        {
            Pattern = new ResourcePattern { Type = ResourceType.Topic, Name = "ekkodale.gaeco.graph.public.", ResourcePatternType = ResourcePatternType.Prefixed },
            Entry = new AccessControlEntry { Principal = "User:app-map", Host = "*", Operation = AclOperation.Read, PermissionType = AclPermissionType.Allow },
        };
        var rights = new Dictionary<string, IReadOnlyList<AclBinding>?> { [State] = [read] };

        // Withdrawn: the state topic goes, the package stays.
        Assert.Equal([Guidelines], StateTopicRights.Readable(Group("core-instance.graph-current"), own: false, rights).Select(r => r.Topic));
        Assert.Equal([Guidelines, State], StateTopicRights.Readable(Group("app-map.graph"), own: false, rights).Select(r => r.Topic));
        Assert.Equal(2, StateTopicRights.Readable(Group("core-event-router.inbox"), own: true, rights).Count);
        // Rights not known (no authorization on the broker): every read stays.
        Assert.Equal(2, StateTopicRights.Readable(Group("core-instance.graph-current"), own: false, new Dictionary<string, IReadOnlyList<AclBinding>?> { [State] = null }).Count);
    }

    // ── sampling ───────────────────────────────────────────────────────────────

    [Fact]
    public async Task Watch_StartsOnTheFirstRequest_AndAsksTheBrokerOncePerInterval()
    {
        var broker = new CountingBroker();
        using var watch = new TopicWatch(broker, Microsoft.Extensions.Options.Options.Create(new KafkaOptions { ClientId = "core-event-router" }),
            TimeProvider.System, NullLogger<TopicWatch>.Instance);
        Assert.False(watch.Running);

        var view = await watch.CurrentAsync(TestContext.Current.CancellationToken);
        await watch.CurrentAsync(TestContext.Current.CancellationToken);
        await watch.CurrentAsync(TestContext.Current.CancellationToken);

        Assert.True(watch.Running);
        Assert.Equal(1, broker.Rounds);
        Assert.Equal(Router, Assert.Single(view.Topics).Writer);
    }

    [Fact]
    public async Task Watch_ReportsABrokerThatFails_InsteadOfThrowing()
    {
        using var watch = new TopicWatch(new FailingBroker(), Microsoft.Extensions.Options.Options.Create(new KafkaOptions { ClientId = "core-event-router" }),
            TimeProvider.System, NullLogger<TopicWatch>.Instance);

        var view = await watch.CurrentAsync(TestContext.Current.CancellationToken);

        Assert.Empty(view.Topics);
        Assert.Contains("broker down", view.Latest.TopicsError);
    }

    private sealed class CountingBroker : IBrokerView
    {
        private int _rounds;
        public int Rounds => Volatile.Read(ref _rounds);

        public Task<IReadOnlyList<(string Topic, int Partition, long End)>> EndsAsync() => throw new NotSupportedException();

        public Task<BrokerSnapshot> SnapshotAsync(CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _rounds);
            return Task.FromResult(new BrokerSnapshot(DateTimeOffset.UtcNow, [new TopicSnapshot(State, 1, At(42), "compact")], []));
        }
    }

    private sealed class FailingBroker : IBrokerView
    {
        public Task<IReadOnlyList<(string Topic, int Partition, long End)>> EndsAsync() => throw new NotSupportedException();

        public Task<BrokerSnapshot> SnapshotAsync(CancellationToken cancellationToken) => throw new InvalidOperationException("broker down");
    }
}
