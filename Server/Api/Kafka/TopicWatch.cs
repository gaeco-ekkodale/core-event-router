// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Gaeco.EventRouter.Api.Options;
using Microsoft.Extensions.Options;

namespace Gaeco.EventRouter.Api.Kafka;

/// <summary>
/// Samples the broker for the flow map: one round over all gaeco topics and groups every
/// <see cref="Interval"/>, in memory, and only while someone asks. The first request starts the
/// sampling, <see cref="Idle"/> without a request stops it and drops the samples. The samples of the
/// last <see cref="Window"/> give the write and read rates.
/// </summary>
public sealed class TopicWatch(IBrokerView broker, IOptions<KafkaOptions> kafka, TimeProvider clock, ILogger<TopicWatch> logger) : IDisposable
{
    public static readonly TimeSpan Interval = TimeSpan.FromSeconds(5);
    public static readonly TimeSpan Window = TimeSpan.FromSeconds(30);
    public static readonly TimeSpan Idle = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan FirstWait = TimeSpan.FromSeconds(20);

    private readonly Lock _lock = new();
    private readonly List<BrokerSnapshot> _samples = [];
    private readonly CancellationTokenSource _stop = new();
    private DateTimeOffset _askedAt;
    private TaskCompletionSource? _first;
    private bool _running;

    /// <summary>Whether the sampling runs, i.e. someone asked within <see cref="Idle"/>.</summary>
    public bool Running
    {
        get
        {
            lock (_lock)
                return _running;
        }
    }

    /// <summary>The latest sample with its rates; starts the sampling and waits for its first round if needed.</summary>
    public async Task<TopicView> CurrentAsync(CancellationToken cancellationToken)
    {
        Task first;
        lock (_lock)
        {
            _askedAt = clock.GetUtcNow();
            if (!_running)
            {
                _running = true;
                _first = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                _ = Task.Run(LoopAsync, CancellationToken.None);
            }
            first = _first!.Task;
        }

        try
        {
            await first.WaitAsync(FirstWait, clock, cancellationToken);
        }
        catch (TimeoutException)
        {
            return TopicRates.Compute([new BrokerSnapshot(clock.GetUtcNow(), [], [], "The broker did not answer in time.")], kafka.Value.ClientIdOrDefault);
        }

        lock (_lock)
        {
            if (_samples.Count > 0)
                return TopicRates.Compute(_samples, kafka.Value.ClientIdOrDefault);
        }
        return await CurrentAsync(cancellationToken);
    }

    private async Task LoopAsync()
    {
        try
        {
            while (!_stop.IsCancellationRequested)
            {
                var sample = await SampleAsync();
                lock (_lock)
                {
                    _samples.Add(sample);
                    _samples.RemoveAll(s => sample.At - s.At > Window);
                    _first?.TrySetResult();
                    if (sample.At - _askedAt > Idle)
                    {
                        // A later start must not compute rates across the gap.
                        _samples.Clear();
                        _running = false;
                        return;
                    }
                }
                await Task.Delay(Interval, clock, _stop.Token);
            }
        }
        catch (OperationCanceledException) when (_stop.IsCancellationRequested)
        {
            lock (_lock)
                _running = false;
        }
    }

    private async Task<BrokerSnapshot> SampleAsync()
    {
        var at = clock.GetUtcNow();
        try
        {
            return await broker.SnapshotAsync(_stop.Token) with { At = at };
        }
        catch (Exception exception) when (exception is not OperationCanceledException)
        {
            logger.LogWarning(exception, "Could not ask the broker about the topics.");
            return new BrokerSnapshot(at, [], [], $"The broker could not be asked: {exception.Message}");
        }
    }

    public void Dispose() => _stop.Cancel();
}
