// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Gaeco.Graph.Contracts;

namespace Gaeco.EventRouter.Api.Kafka;

/// <summary>A topic under <see cref="BrokerSnapshot.Prefix"/> as the broker describes it; metadata only.</summary>
/// <param name="Partitions">The number of partitions.</param>
/// <param name="Ends">The end offset per partition the broker told.</param>
/// <param name="Cleanup">The <c>cleanup.policy</c>; null when unknown.</param>
/// <param name="CleanupError">Why the settings could not be read, e.g. no right to describe them.</param>
/// <param name="Error">Why the topic or its end offsets could not be read.</param>
public sealed record TopicSnapshot(
    string Topic,
    int Partitions,
    IReadOnlyDictionary<int, long> Ends,
    string? Cleanup,
    string? CleanupError = null,
    string? Error = null)
{
    /// <summary>The sum of the known end offsets; null when none is known.</summary>
    public long? End => Ends.Count == 0 ? null : Ends.Values.Sum();
}

/// <summary>A consumer group with committed offsets or assignments on topics under <see cref="BrokerSnapshot.Prefix"/>.</summary>
/// <param name="State">The group's state; null when it could not be described.</param>
/// <param name="Members">The number of members; null when it could not be described.</param>
/// <param name="Committed">Per topic, the committed offset per partition.</param>
/// <param name="Assigned">The topics its members are assigned, whether or not they commit.</param>
/// <param name="Error">Why the group or its offsets could not be read, e.g. no right to describe it.</param>
public sealed record GroupSnapshot(
    string Group,
    string? State,
    int? Members,
    IReadOnlyList<string> ClientIds,
    IReadOnlyDictionary<string, IReadOnlyDictionary<int, long>> Committed,
    IReadOnlySet<string> Assigned,
    string? Error = null);

/// <summary>What the broker said about the gaeco topics and the groups reading them, at one moment.</summary>
/// <param name="TopicsError">Why the topics could not be listed at all.</param>
/// <param name="GroupsError">Why the groups could not be listed at all.</param>
public sealed record BrokerSnapshot(
    DateTimeOffset At,
    IReadOnlyList<TopicSnapshot> Topics,
    IReadOnlyList<GroupSnapshot> Groups,
    string? TopicsError = null,
    string? GroupsError = null)
{
    /// <summary>The prefix of every gaeco topic.</summary>
    public const string Prefix = "ekkodale.gaeco.";
}

/// <summary>A topic with its kind, writer and how fast it grows.</summary>
/// <param name="Kind"><c>inbox</c>, <c>state</c>, <c>package</c> or <c>other</c> (<see cref="TopicNames.KindOf"/>).</param>
/// <param name="WriteRate">Messages per second over the samples; null until there are two.</param>
public sealed record TopicState(TopicSnapshot Topic, string Kind, string Writer, double? WriteRate);

/// <summary>How far a group is in one topic and how fast it reads.</summary>
/// <param name="Committed">The committed offsets summed over the partitions; null when the group commits none.</param>
/// <param name="Lag">The messages between the committed offsets and the ends.</param>
/// <param name="ReadRate">Messages per second over the samples; null until there are two or without commits.</param>
/// <param name="CatchUpSeconds">See <see cref="TopicRates.CatchUpSeconds"/>.</param>
public sealed record GroupRead(string Topic, long? Committed, long? Lag, double? ReadRate, double? CatchUpSeconds);

public sealed record GroupState(GroupSnapshot Group, string App, IReadOnlyList<GroupRead> Reads);

/// <summary>The latest sample with the rates over all samples kept.</summary>
/// <param name="Samples">How many samples the rates span.</param>
/// <param name="Seconds">The time between the first and the latest of them.</param>
public sealed record TopicView(
    BrokerSnapshot Latest,
    int Samples,
    double Seconds,
    IReadOnlyList<TopicState> Topics,
    IReadOnlyList<GroupState> Groups);

/// <summary>Who writes a topic and who reads, by the naming conventions of gaeco.</summary>
public static class TopicNames
{
    /// <summary>
    /// <c>inbox</c> (<c>ekkodale.gaeco.graph.inbox.{module}</c>), <c>state</c>
    /// (<c>ekkodale.gaeco.graph.public.{useCase}.current</c>), <c>package</c>
    /// (<c>ekkodale.gaeco.{app}.public.…</c>) or <c>other</c>.
    /// </summary>
    public static string KindOf(string topic)
    {
        if (GraphTopics.ModuleOfInbox(topic) is not null)
            return "inbox";
        if (GraphTopics.TryParseCurrent(topic, out _))
            return "state";
        var parts = Rest(topic).Split('.');
        return parts.Length > 2 && parts[1] == "public" ? "package" : "other";
    }

    /// <summary>
    /// The app that writes a topic: <c>ekkodale.gaeco.{app}.…</c>, since the broker lets an app write
    /// only under its own name. <c>ekkodale.gaeco.graph.…</c> is the router's (<paramref name="router"/>).
    /// </summary>
    public static string WriterOf(string topic, string router)
    {
        if (GraphTopics.ModuleOfInbox(topic) is { } app)
            return app;
        var first = Rest(topic).Split('.')[0];
        return first == "graph" ? router : first;
    }

    /// <summary>The module of a consumer group: <c>{client id}.{name}</c>, since a module may use only groups starting with its client id.</summary>
    public static string AppOfGroup(string group) => group.Split('.')[0];

    private static string Rest(string topic) =>
        topic.StartsWith(BrokerSnapshot.Prefix, StringComparison.Ordinal) ? topic[BrokerSnapshot.Prefix.Length..] : topic;
}

/// <summary>Rates, lags and catch-up estimates from samples of offsets.</summary>
public static class TopicRates
{
    /// <summary>
    /// Messages per second between two samples of offsets per partition, over the partitions in both.
    /// Null when the samples are less than a second apart, share no partition, or every shared
    /// partition went back (offsets reset, topic recreated).
    /// </summary>
    public static double? PerSecond(
        DateTimeOffset fromAt, IReadOnlyDictionary<int, long>? from,
        DateTimeOffset toAt, IReadOnlyDictionary<int, long>? to)
    {
        var seconds = (toAt - fromAt).TotalSeconds;
        if (seconds < 1 || from is null || to is null)
            return null;
        long moved = 0;
        var known = false;
        foreach (var (partition, offset) in to)
        {
            if (!from.TryGetValue(partition, out var before) || offset < before)
                continue;
            moved += offset - before;
            known = true;
        }
        return known ? moved / seconds : null;
    }

    /// <summary>The messages between the committed offsets and the ends, over the partitions with both.</summary>
    public static long? Lag(IReadOnlyDictionary<int, long> committed, IReadOnlyDictionary<int, long> ends)
    {
        long lag = 0;
        var known = false;
        foreach (var (partition, offset) in committed)
        {
            if (!ends.TryGetValue(partition, out var end))
                continue;
            lag += Math.Max(0, end - offset);
            known = true;
        }
        return known ? lag : null;
    }

    /// <summary>
    /// Seconds until a reader has caught up: the lag over what it gains per second (its read rate less
    /// the write rate). 0 without lag; null when it is unknown or the reader does not gain.
    /// </summary>
    public static double? CatchUpSeconds(long? lag, double? readRate, double? writeRate)
    {
        if (lag is null)
            return null;
        if (lag == 0)
            return 0;
        var gain = readRate - (writeRate ?? 0);
        return gain > 0 ? lag / gain : null;
    }

    /// <summary>The latest sample with rates between the first and the latest of <paramref name="samples"/> (oldest first).</summary>
    /// <param name="router">The router's module, the writer of the graph topics.</param>
    public static TopicView Compute(IReadOnlyList<BrokerSnapshot> samples, string router)
    {
        var latest = samples[^1];
        var first = samples[0];
        var firstTopics = first.Topics.ToDictionary(t => t.Topic, StringComparer.Ordinal);
        var firstGroups = first.Groups.ToDictionary(g => g.Group, StringComparer.Ordinal);

        var topics = latest.Topics
            .Select(t => new TopicState(
                t,
                TopicNames.KindOf(t.Topic),
                TopicNames.WriterOf(t.Topic, router),
                PerSecond(first.At, firstTopics.GetValueOrDefault(t.Topic)?.Ends, latest.At, t.Ends)))
            .ToList();
        var byTopic = topics.ToDictionary(t => t.Topic.Topic, StringComparer.Ordinal);

        var groups = latest.Groups.Select(group =>
        {
            var before = firstGroups.GetValueOrDefault(group.Group);
            var reads = group.Committed.Keys.Union(group.Assigned).Order(StringComparer.Ordinal).Select(topic =>
            {
                if (!group.Committed.TryGetValue(topic, out var committed) || committed.Count == 0)
                    return new GroupRead(topic, null, null, null, null);
                var state = byTopic.GetValueOrDefault(topic);
                var lag = state is null ? null : Lag(committed, state.Topic.Ends);
                var readRate = PerSecond(first.At, before?.Committed.GetValueOrDefault(topic), latest.At, committed);
                return new GroupRead(topic, committed.Values.Sum(), lag, readRate, CatchUpSeconds(lag, readRate, state?.WriteRate));
            }).ToList();
            return new GroupState(group, TopicNames.AppOfGroup(group.Group), reads);
        }).ToList();

        return new TopicView(latest, samples.Count, (latest.At - first.At).TotalSeconds, topics, groups);
    }
}
