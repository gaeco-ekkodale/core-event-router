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
using Gaeco.EventRouter.Api.Routing;
using Gaeco.Graph.Contracts;

namespace Gaeco.EventRouter.Api.Debug;

/// <summary>
/// Who may still read a state topic, for the flow map. A group keeps its committed offset on a topic after its
/// client lost the right to read it (the use case was withdrawn from the app), until the broker expires the offset
/// days later; the map shows a read only while the client may read. The ACLs of a state topic are kept for
/// <see cref="CacheTime"/> and asked for only while the map is open.
/// </summary>
public sealed class StateTopicRights(IAclView acls, TimeProvider clock, ILogger<StateTopicRights> logger)
{
    /// <summary>How long the ACLs of a state topic are kept.</summary>
    internal static readonly TimeSpan CacheTime = TimeSpan.FromSeconds(30);

    private readonly ConcurrentDictionary<string, (IReadOnlyList<AclBinding>? Bindings, DateTimeOffset ReadAt)> _cache = new(StringComparer.Ordinal);

    /// <summary>
    /// The ACLs of each state topic the groups read; null for a topic whose rights are not known (a broker
    /// without authorization, or one that did not answer), whose reads all stay.
    /// </summary>
    public async Task<IReadOnlyDictionary<string, IReadOnlyList<AclBinding>?>> OfAsync(IEnumerable<GroupState> groups, CancellationToken cancellationToken)
    {
        var rights = new Dictionary<string, IReadOnlyList<AclBinding>?>(StringComparer.Ordinal);
        foreach (var topic in groups.SelectMany(g => g.Reads).Select(r => r.Topic).Where(IsState).Distinct(StringComparer.Ordinal))
            rights[topic] = await BindingsAsync(topic, cancellationToken);
        return rights;
    }

    /// <summary>
    /// The reads of a group its client may still do: every read of a topic other than a state topic, and of a state
    /// topic whose rights are not known or let the client read. The router's own groups read everything.
    /// </summary>
    internal static IReadOnlyList<GroupRead> Readable(GroupState group, bool own, IReadOnlyDictionary<string, IReadOnlyList<AclBinding>?> rights)
    {
        if (own)
            return group.Reads;
        var principal = "User:" + group.Group.Group.Split('.')[0];
        return group.Reads
            .Where(r => rights.GetValueOrDefault(r.Topic) is not { } bindings || UseCaseAssignment.MayRead(bindings, principal))
            .ToList();
    }

    private static bool IsState(string topic) => GraphTopics.TryParseCurrent(topic, out _);

    private async Task<IReadOnlyList<AclBinding>?> BindingsAsync(string topic, CancellationToken cancellationToken)
    {
        if (_cache.TryGetValue(topic, out var cached) && clock.GetUtcNow() - cached.ReadAt < CacheTime)
            return cached.Bindings;

        IReadOnlyList<AclBinding>? bindings;
        try
        {
            bindings = await acls.DescribeTopicAclsAsync(topic, cancellationToken);
        }
        catch (KafkaException exception)
        {
            // A broker without authorization, or no answer: the reads stay as the broker reports them.
            logger.LogDebug("The rights on {Topic} could not be read for the flow map: {Reason}.", topic, exception.Message);
            bindings = null;
        }
        _cache[topic] = (bindings, clock.GetUtcNow());
        return bindings;
    }
}
