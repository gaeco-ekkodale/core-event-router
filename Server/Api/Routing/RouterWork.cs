// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Threading.Channels;

namespace Gaeco.EventRouter.Api.Routing;

/// <summary>
/// Work for the routing loop from other threads (the debug API): the loop is the graph's only writer,
/// so what changes the graph is queued here and run between two batches.
/// </summary>
public sealed class RouterWork
{
    private readonly Channel<Func<RouterProcessor, CancellationToken, Task>> _queue =
        Channel.CreateUnbounded<Func<RouterProcessor, CancellationToken, Task>>();

    /// <summary>Runs <paramref name="work"/> in the routing loop and returns its result.</summary>
    /// <exception cref="TimeoutException">The loop did not get to it in time, e.g. while it waits for the projections.</exception>
    public async Task<T> RunAsync<T>(Func<RouterProcessor, CancellationToken, Task<T>> work, TimeSpan timeout, CancellationToken cancellationToken)
    {
        var done = new TaskCompletionSource<T>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var abandoned = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        abandoned.CancelAfter(timeout);
        await _queue.Writer.WriteAsync(async (processor, loopToken) =>
        {
            if (abandoned.IsCancellationRequested)
            {
                done.TrySetCanceled();
                return;
            }
            try
            {
                done.TrySetResult(await work(processor, loopToken));
            }
            catch (Exception exception)
            {
                done.TrySetException(exception);
                throw;
            }
        }, cancellationToken);

        try
        {
            return await done.Task.WaitAsync(abandoned.Token);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException("The router did not get to it in time.");
        }
    }

    /// <summary>The next queued work, if any.</summary>
    public bool TryTake(out Func<RouterProcessor, CancellationToken, Task> work) => _queue.Reader.TryRead(out work!);
}
