// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Reflection;
using Confluent.Kafka;
using Gaeco.EventRouter.Api.Kafka;
using Gaeco.EventRouter.Api.Options;
using Microsoft.Extensions.Logging.Abstractions;
using MicrosoftOptions = Microsoft.Extensions.Options.Options;

namespace Gaeco.EventRouter.Api.Tests;

/// <summary>
/// The state producer's transactions when the broker fails, against a scripted producer: a retriable
/// commit is committed again, a transaction that requires an abort is aborted, and a fatal error or an
/// unknown outcome drops the producer. Every failure is thrown, so the caller records nothing.
/// </summary>
public sealed class StateProducerErrorTests : IDisposable
{
    private readonly List<FakeProducer> _built = [];
    private readonly RouterProducer _producer;

    public StateProducerErrorTests()
    {
        _producer = new RouterProducer(
            MicrosoftOptions.Create(new KafkaOptions { Address = "localhost:1" }),
            MicrosoftOptions.Create(new RouterOptions { StateTransactionTimeout = TimeSpan.FromMinutes(1) }),
            NullLogger<RouterProducer>.Instance,
            _ =>
            {
                var fake = FakeProducer.Create(_built.Count == 0 ? First : new Script());
                _built.Add((FakeProducer)(object)fake);
                return fake;
            });
    }

    /// <summary>What the first producer built does.</summary>
    private Script First { get; } = new();

    public void Dispose() => _producer.Dispose();

    private static KafkaException Retriable() => new KafkaRetriableException(new Error(ErrorCode.RequestTimedOut, "timed out"));
    private static KafkaException RequiresAbort() => new KafkaTxnRequiresAbortException(new Error(ErrorCode.InvalidTxnState, "requires abort"));
    private static KafkaException Fatal() => new(new Error(ErrorCode.Local_Fatal, "fenced", true));

    /// <summary>One transaction, committed; true if the commit returned.</summary>
    private async Task<bool> CommitAsync()
    {
        await using var transaction = await _producer.BeginAsync(CancellationToken.None);
        try
        {
            await transaction.CommitAsync(CancellationToken.None);
            return true;
        }
        catch (KafkaException)
        {
            return false;
        }
    }

    [Fact]
    public async Task ARetriableCommit_IsCommittedAgain_NeverAborted()
    {
        First.Commits.Enqueue(Retriable());
        First.Commits.Enqueue(Retriable());

        Assert.True(await CommitAsync());

        var producer = Assert.Single(_built);
        Assert.Equal(3, producer.Script.CommitCalls);
        Assert.Equal(0, producer.Script.AbortCalls);
        Assert.False(producer.Script.Disposed);
    }

    [Fact]
    public async Task ACommitStillRetriableAfterItsAttempts_HasAnUnknownOutcome_AndDropsTheProducer()
    {
        for (var i = 0; i < RouterProducer.CommitAttempts; i++)
            First.Commits.Enqueue(Retriable());

        Assert.False(await CommitAsync());
        Assert.Equal(RouterProducer.CommitAttempts, First.CommitCalls);
        // Not aborted: the commit may have gone through.
        Assert.Equal(0, First.AbortCalls);
        Assert.True(First.Disposed);

        Assert.True(await CommitAsync());
        Assert.Equal(2, _built.Count);
        Assert.Equal(1, _built[1].Script.InitCalls);
    }

    [Fact]
    public async Task ATransactionThatRequiresAnAbort_IsAborted_AndTheProducerKept()
    {
        First.Commits.Enqueue(RequiresAbort());

        Assert.False(await CommitAsync());
        Assert.Equal(1, First.AbortCalls);
        Assert.False(First.Disposed);

        // The next transaction, the step done again, runs on the same producer.
        Assert.True(await CommitAsync());
        Assert.Single(_built);
        Assert.Equal(1, First.InitCalls);
        Assert.Equal(2, First.BeginCalls);
    }

    [Fact]
    public async Task AFailedAbort_DropsTheProducer()
    {
        First.Commits.Enqueue(RequiresAbort());
        First.AbortError = Fatal();

        Assert.False(await CommitAsync());
        Assert.True(First.Disposed);

        Assert.True(await CommitAsync());
        Assert.Equal(2, _built.Count);
    }

    [Fact]
    public async Task AFatalCommit_DropsTheProducer_WithoutAnAbort_AndTheNextTransactionStartsANewOne()
    {
        First.Commits.Enqueue(Fatal());

        Assert.False(await CommitAsync());
        Assert.Equal(0, First.AbortCalls);
        Assert.True(First.Disposed);

        Assert.True(await CommitAsync());
        Assert.Equal(2, _built.Count);
        // The new producer's initialization completes or aborts what the old one left open.
        Assert.Equal(1, _built[1].Script.InitCalls);
    }

    [Fact]
    public async Task ATransactionDisposedUncommitted_IsAborted()
    {
        await using (await _producer.BeginAsync(CancellationToken.None))
        {
        }

        Assert.Equal(1, First.AbortCalls);
        Assert.Equal(0, First.CommitCalls);
    }

    /// <summary>What a scripted producer does and what was asked of it.</summary>
    public sealed class Script
    {
        /// <summary>The errors of the next commits, in order; a commit without one succeeds.</summary>
        public Queue<Exception> Commits { get; } = new();
        public Exception? AbortError { get; set; }
        public int InitCalls { get; set; }
        public int BeginCalls { get; set; }
        public int CommitCalls { get; set; }
        public int AbortCalls { get; set; }
        public bool Disposed { get; set; }
    }

    /// <summary>A producer that follows its <see cref="Script"/>; it never sends anything.</summary>
    public class FakeProducer : DispatchProxy
    {
        public Script Script { get; private set; } = new();

        public static IProducer<string?, string?> Create(Script script)
        {
            var producer = DispatchProxy.Create<IProducer<string?, string?>, FakeProducer>();
            ((FakeProducer)(object)producer).Script = script;
            return producer;
        }

        protected override object? Invoke(MethodInfo? method, object?[]? args)
        {
            switch (method!.Name)
            {
                case nameof(IProducer<string, string>.InitTransactions):
                    Script.InitCalls++;
                    return null;
                case nameof(IProducer<string, string>.BeginTransaction):
                    Script.BeginCalls++;
                    return null;
                case nameof(IProducer<string, string>.CommitTransaction):
                    Script.CommitCalls++;
                    if (Script.Commits.TryDequeue(out var error))
                        throw error;
                    return null;
                case nameof(IProducer<string, string>.AbortTransaction):
                    Script.AbortCalls++;
                    if (Script.AbortError is { } abortError)
                        throw abortError;
                    return null;
                case nameof(IDisposable.Dispose):
                    Script.Disposed = true;
                    return null;
                case "get_Name":
                    return "fake";
                default:
                    throw new NotSupportedException(method.Name);
            }
        }
    }
}
