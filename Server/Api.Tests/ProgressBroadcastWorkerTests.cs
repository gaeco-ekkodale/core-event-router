// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Gaeco.EventRouter.Api.Batches;
using Gaeco.EventRouter.Api.Progress;
using Gaeco.EventRouter.Api.Routing;
using Gaeco.Access.Projection;
using Gaeco.Guideline.Projection;
using Gaeco.Ontology.Projection;
using Gaeco.UseCase.Projection;
using Microsoft.AspNetCore.SignalR;
using Microsoft.Extensions.Logging.Abstractions;

namespace Gaeco.EventRouter.Api.Tests;

using static Gaeco.EventRouter.Api.Tests.TestGraph;

/// <summary>The progress goes out when it was reported changed, at most once per interval.</summary>
public sealed class ProgressBroadcastWorkerTests
{
    private static readonly BatchKey Key = new("app-excelimport", "r1");

    private readonly RouterActivity _activity = new(TimeProvider.System);
    private readonly Projections _projections = new();
    private readonly RecordingHub _hub = new();

    [Fact]
    public async Task ExecuteAsync_SendsWhenTheLoopReportsAChange()
    {
        await using var worker = await StartAsync();

        // Changed, but not reported: nothing is sent, nothing is compared on a timer.
        _projections.Guidelines = TestProgress.Guidelines(caughtUp: false, pending: 2);
        await Task.Delay(ProgressBroadcastWorker.Interval * 3, TestContext.Current.CancellationToken);
        Assert.Empty(_hub.Sent);

        _activity.Progress.Step(Key, UseCase, BatchStep.Checking, 0, 10);
        await WaitUntilAsync(() => _hub.Sent.Count == 1);
        await Task.Delay(ProgressBroadcastWorker.Interval * 3, TestContext.Current.CancellationToken);

        var sent = Assert.Single(_hub.Sent);
        Assert.Equal(new ConsumptionProgressDto("guidelines", 2, 0, null, false), sent.Streams[0]);
        Assert.Equal(new BatchProgressDto("app-excelimport", "r1", UseCase, "checking", 0, 10), Assert.Single(sent.Batches));
    }

    [Fact]
    public async Task ExecuteAsync_ReportedWithoutVisibleChange_SendsNothing()
    {
        _activity.Progress.Step(Key, UseCase, BatchStep.Checking, 0, 10);
        await using var worker = await StartAsync();

        // Reported, but the state is what was sent.
        _activity.Progress.Step(Key, UseCase, BatchStep.Checking, 0, 10);
        await Task.Delay(ProgressBroadcastWorker.Interval * 2, TestContext.Current.CancellationToken);

        Assert.Empty(_hub.Sent);
    }

    [Fact]
    public async Task ExecuteAsync_ManyChanges_SendsAtMostOncePerInterval_AndTheLastState()
    {
        await using var worker = await StartAsync();

        var messages = Enumerable.Range(0, 1000).Select(i => new OutgoingMessage("topic", $"k{i}", "{}", "NodeUpserted", UseCase, "r1")).ToList();
        var started = DateTime.UtcNow;
        var read = 0;
        foreach (var _ in _activity.Progress.Sending(Key, UseCase, messages))
        {
            if (read++ % 100 == 0)
                await Task.Delay(10, TestContext.Current.CancellationToken);
        }
        var elapsed = DateTime.UtcNow - started;
        await WaitUntilAsync(() => _hub.Sent.LastOrDefault()?.Batches.SingleOrDefault()?.Done == 1000);

        // The first change goes out at once, then at most one message per interval.
        Assert.True(_hub.Sent.Count <= 2 + (int)(elapsed / ProgressBroadcastWorker.Interval), $"{_hub.Sent.Count} messages in {elapsed}");
        Assert.Equal(new BatchProgressDto("app-excelimport", "r1", UseCase, "sending", 1000, 1000), Assert.Single(_hub.Sent[^1].Batches));
    }

    [Fact]
    public async Task ExecuteAsync_SendsWhenTheGuidelineProjectionReportsAChange()
    {
        await using var worker = await StartAsync();

        _projections.Guidelines = TestProgress.Guidelines(caughtUp: false, pending: 2);
        _projections.RaiseGuidelinesChanged();
        await WaitUntilAsync(() => _hub.Sent.Count == 1);
        await Task.Delay(ProgressBroadcastWorker.Interval * 3, TestContext.Current.CancellationToken);

        Assert.Equal(new ConsumptionProgressDto("guidelines", 2, 0, null, false), Assert.Single(_hub.Sent).Streams[0]);
    }

    [Fact]
    public async Task ExecuteAsync_SendsWhenTheAccessProjectionReportsAChange()
    {
        await using var worker = await StartAsync();

        _projections.Access = TestProgress.Access(caughtUp: false, pending: 3);
        _projections.RaiseAccessChanged();
        await WaitUntilAsync(() => _hub.Sent.Count == 1);
        await Task.Delay(ProgressBroadcastWorker.Interval * 3, TestContext.Current.CancellationToken);

        Assert.Equal(new ConsumptionProgressDto("accessRights", 3, 0, null, false), Assert.Single(_hub.Sent).Streams[1]);
    }

    [Fact]
    public async Task ExecuteAsync_SendsWhenTheUseCaseProjectionReportsAChange()
    {
        await using var worker = await StartAsync();

        _projections.UseCases = TestProgress.UseCases(caughtUp: false, pending: 4);
        _projections.RaiseUseCasesChanged();
        await WaitUntilAsync(() => _hub.Sent.Count == 1);
        await Task.Delay(ProgressBroadcastWorker.Interval * 3, TestContext.Current.CancellationToken);

        Assert.Equal(new ConsumptionProgressDto("useCases", 4, 0, null, false), Assert.Single(_hub.Sent).Streams[2]);
    }

    private async Task<RunningWorker> StartAsync()
    {
        var snapshot = new ProgressSnapshot(_activity, _projections, _projections, _projections, _projections);
        var worker = new ProgressBroadcastWorker(snapshot, _hub, NullLogger<ProgressBroadcastWorker>.Instance);
        await worker.StartAsync(TestContext.Current.CancellationToken);
        // The worker takes its first snapshot and subscribes on a thread of its own, which on a busy machine
        // may take longer than any fixed wait; a change raised before would be lost.
        await WaitUntilAsync(() => _projections.Subscribed);
        return new RunningWorker(worker);
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (!condition())
        {
            if (DateTime.UtcNow > deadline)
                throw new TimeoutException("The condition did not become true in time.");
            await Task.Delay(50, TestContext.Current.CancellationToken);
        }
    }

    private sealed class RunningWorker(ProgressBroadcastWorker worker) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync() => await worker.StopAsync(CancellationToken.None);
    }

    /// <summary>The router's projections; each reports a change only when told to.</summary>
    private sealed class Projections :
        IGuidelineProjectionProgress, IAccessProjectionProgress, IUseCaseProjectionProgress, IOntologyProjectionProgress
    {
        private EventHandler? _guidelinesChanged;
        private EventHandler? _accessChanged;
        private EventHandler? _useCasesChanged;

        public GuidelineProjectionProgress Guidelines { get; set; } = TestProgress.Guidelines();
        public AccessProjectionProgress Access { get; set; } = TestProgress.Access();
        public UseCaseProjectionProgress UseCases { get; set; } = TestProgress.UseCases();

        GuidelineProjectionProgress IGuidelineProjectionProgress.Current => Guidelines;
        AccessProjectionProgress IAccessProjectionProgress.Current => Access;
        UseCaseProjectionProgress IUseCaseProjectionProgress.Current => UseCases;
        OntologyProjectionProgress IOntologyProjectionProgress.Current => TestProgress.Ontologies();

        event EventHandler? IGuidelineProjectionProgress.Changed { add => _guidelinesChanged += value; remove => _guidelinesChanged -= value; }
        event EventHandler? IAccessProjectionProgress.Changed { add => _accessChanged += value; remove => _accessChanged -= value; }
        event EventHandler? IUseCaseProjectionProgress.Changed { add => _useCasesChanged += value; remove => _useCasesChanged -= value; }
        event EventHandler? IOntologyProjectionProgress.Changed { add { } remove { } }

        /// <summary>Whether a listener subscribed; the snapshot subscribes the use case projection last.</summary>
        public bool Subscribed => Volatile.Read(ref _useCasesChanged) is not null;

        public void RaiseGuidelinesChanged() => _guidelinesChanged?.Invoke(this, EventArgs.Empty);
        public void RaiseAccessChanged() => _accessChanged?.Invoke(this, EventArgs.Empty);
        public void RaiseUseCasesChanged() => _useCasesChanged?.Invoke(this, EventArgs.Empty);
    }

    /// <summary>Keeps what is sent to all clients.</summary>
    private sealed class RecordingHub : IHubContext<ProgressHub>, IHubClients, IClientProxy
    {
        private readonly List<RouterProgressDto> _sent = [];

        public List<RouterProgressDto> Sent
        {
            get
            {
                lock (_sent)
                    return [.. _sent];
            }
        }

        IHubClients IHubContext<ProgressHub>.Clients => this;
        IGroupManager IHubContext<ProgressHub>.Groups => throw new NotSupportedException();

        IClientProxy IHubClients<IClientProxy>.All => this;
        IClientProxy IHubClients<IClientProxy>.AllExcept(IReadOnlyList<string> excludedConnectionIds) => throw new NotSupportedException();
        IClientProxy IHubClients<IClientProxy>.Client(string connectionId) => throw new NotSupportedException();
        IClientProxy IHubClients<IClientProxy>.Clients(IReadOnlyList<string> connectionIds) => throw new NotSupportedException();
        IClientProxy IHubClients<IClientProxy>.Group(string groupName) => throw new NotSupportedException();
        IClientProxy IHubClients<IClientProxy>.GroupExcept(string groupName, IReadOnlyList<string> excludedConnectionIds) => throw new NotSupportedException();
        IClientProxy IHubClients<IClientProxy>.Groups(IReadOnlyList<string> groupNames) => throw new NotSupportedException();
        IClientProxy IHubClients<IClientProxy>.User(string userId) => throw new NotSupportedException();
        IClientProxy IHubClients<IClientProxy>.Users(IReadOnlyList<string> userIds) => throw new NotSupportedException();

        public Task SendCoreAsync(string method, object?[] args, CancellationToken cancellationToken = default)
        {
            Assert.Equal(ProgressHub.ProgressChangedEvent, method);
            lock (_sent)
                _sent.Add((RouterProgressDto)args[0]!);
            return Task.CompletedTask;
        }
    }
}
