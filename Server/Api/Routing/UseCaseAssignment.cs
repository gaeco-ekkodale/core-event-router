// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Collections.Concurrent;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Gaeco.EventRouter.Api.Kafka;
using Gaeco.EventRouter.Api.Options;
using Gaeco.Graph.Contracts;
using Gaeco.UseCase.Projection;
using Microsoft.Extensions.Options;

namespace Gaeco.EventRouter.Api.Routing;

/// <summary>Whether a module may change the graph of a use case.</summary>
public interface IUseCaseAssignment
{
    /// <summary>
    /// Null when the module may change the graph of the use case, or when <see cref="RouterOptions.UseCaseAssignment"/>
    /// only warns; otherwise why it may not.
    /// </summary>
    /// <param name="module">The module whose inbox the change came from.</param>
    /// <param name="useCase">An existing use case.</param>
    /// <param name="cancellationToken">A cancellation token.</param>
    Task<string?> RefusalAsync(string module, Guid useCase, CancellationToken cancellationToken);
}

/// <summary>
/// A module is assigned a use case when its client, the module's id, may read the use case's state topic
/// <c>ekkodale.gaeco.graph.public.&lt;useCase&gt;.current</c>: the PlatformConfig Server turns the admin's assignment
/// into these ACLs. The router asks the broker (<see cref="IAclView"/>) only when a change arrives, never in idle, and
/// keeps the ACLs of a state topic for <see cref="CacheTime"/>. A module the kept ACLs do not allow is checked against
/// the broker again before it is refused, so an assignment made a moment ago counts at once; a withdrawn one counts
/// after <see cref="CacheTime"/> at most.
/// </summary>
/// <remarks>
/// A broker without authorization (<see cref="ErrorCode.SecurityDisabled"/>) checks no rights; then neither does the
/// router, which logs that once. Any other failure to ask the broker is thrown, so the step is done again later, unless
/// <see cref="UseCaseAssignmentMode.Warn"/>, which logs it and accepts.
/// </remarks>
public sealed class UseCaseAssignment(
    IAclView acls,
    IServiceScopeFactory scopes,
    IOptions<RouterOptions> options,
    TimeProvider clock,
    ILogger<UseCaseAssignment> logger) : IUseCaseAssignment
{
    /// <summary>How long the ACLs of a state topic are kept.</summary>
    internal static readonly TimeSpan CacheTime = TimeSpan.FromSeconds(30);

    private const string Everyone = "User:*";

    private readonly ConcurrentDictionary<Guid, (IReadOnlyList<AclBinding> Bindings, DateTimeOffset ReadAt)> _cache = new();

    /// <summary>The refusals logged in warn mode, each once while it lasts.</summary>
    private readonly ConcurrentDictionary<(string Module, Guid UseCase), bool> _warned = new();

    private volatile bool _unchecked;

    /// <inheritdoc />
    public async Task<string?> RefusalAsync(string module, Guid useCase, CancellationToken cancellationToken)
    {
        if (_unchecked)
            return null;

        var principal = Principal(module);
        if (_cache.TryGetValue(useCase, out var cached) && clock.GetUtcNow() - cached.ReadAt < CacheTime && MayRead(cached.Bindings, principal))
            return null;

        IReadOnlyList<AclBinding> bindings;
        try
        {
            bindings = await acls.DescribeTopicAclsAsync(GraphTopics.Current(useCase), cancellationToken);
        }
        catch (KafkaException exception) when (CodeOf(exception) == ErrorCode.SecurityDisabled)
        {
            _unchecked = true;
            logger.LogWarning("The broker checks no rights, so the router does not check which use cases a module is assigned.");
            return null;
        }
        catch (KafkaException exception) when (options.Value.UseCaseAssignment == UseCaseAssignmentMode.Warn)
        {
            logger.LogWarning("Could not ask the broker whether module {Module} is assigned use case {UseCase}: {Reason}. Accepted, as Router:UseCaseAssignment is Warn.",
                module, useCase, exception.Message);
            return null;
        }
        _cache[useCase] = (bindings, clock.GetUtcNow());

        if (MayRead(bindings, principal))
        {
            _warned.TryRemove((module, useCase), out _);
            return null;
        }

        var name = await NameAsync(useCase, cancellationToken);
        var reason = $"App {module} is not assigned to use case {useCase}{(name is null ? string.Empty : $" ({name})")}.";
        if (options.Value.UseCaseAssignment == UseCaseAssignmentMode.Reject)
            return reason;
        if (_warned.TryAdd((module, useCase), true))
            logger.LogWarning("{Reason} Accepted, as Router:UseCaseAssignment is Warn.", reason);
        return null;
    }

    /// <summary>The broker's principal of a module: its client id, the name of its inbox.</summary>
    internal static string Principal(string module) => "User:" + module;

    /// <summary>
    /// Whether the ACLs that apply to a topic let the principal read it: an Allow of Read (or All) for it or for
    /// everyone, from any host, and no such Deny.
    /// </summary>
    internal static bool MayRead(IEnumerable<AclBinding> bindings, string principal)
    {
        var reads = bindings
            .Where(b => (b.Entry.Principal == principal || b.Entry.Principal == Everyone)
                        && b.Entry.Host == "*"
                        && b.Entry.Operation is AclOperation.Read or AclOperation.All)
            .ToList();
        return reads.Any(b => b.Entry.PermissionType == AclPermissionType.Allow)
               && !reads.Any(b => b.Entry.PermissionType == AclPermissionType.Deny);
    }

    private static ErrorCode CodeOf(KafkaException exception) =>
        exception is DescribeAclsException { Result: { } result } ? result.Error.Code : exception.Error.Code;

    private async Task<string?> NameAsync(Guid useCase, CancellationToken cancellationToken)
    {
        await using var scope = scopes.CreateAsyncScope();
        return (await scope.ServiceProvider.GetRequiredService<IUseCaseCatalog>().FindUseCaseAsync(useCase, cancellationToken))?.Name;
    }
}
