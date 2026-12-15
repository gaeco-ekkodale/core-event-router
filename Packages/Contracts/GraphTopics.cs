// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Collections.ObjectModel;
using System.Globalization;
using System.Text.RegularExpressions;

namespace Gaeco.Graph.Contracts;

/// <summary>
/// The Kafka topics of the graph, with the settings of the contract. Every topic has
/// <see cref="Partitions"/> partition.
/// </summary>
/// <remarks>
/// A module writes into its own <see cref="Inbox"/>; the PluginHost creates it and the event router
/// keeps its settings (<see cref="InboxConfigs"/>). The router applies what arrives and publishes the
/// result on the state topic of each use case (<see cref="Current"/>, <see cref="StateConfigs"/>); there
/// is no answer to the module.
/// </remarks>
public static partial class GraphTopics
{
    /// <summary>The number of partitions of every graph topic.</summary>
    public const int Partitions = 1;

    /// <summary>The start of every inbox name; the rest is the module.</summary>
    public const string InboxPrefix = "ekkodale.gaeco.graph.inbox.";

    /// <summary>Matches every inbox, by <see cref="InboxPrefix"/>; the first group is the module.</summary>
    public const string InboxPattern = @"^ekkodale\.gaeco\.graph\.inbox\.(.+)$";

    /// <summary>The last part of the name of a state topic.</summary>
    public const string StateSuffix = "current";

    /// <summary>The name of the state topic of a use case, with the use case id in place of <c>{0}</c>.</summary>
    public const string CurrentFormat = "ekkodale.gaeco.graph.public.{0}." + StateSuffix;

    /// <summary>
    /// Matches the name of a state topic; the first group is the use case id. A reader subscribes to it:
    /// the broker shows a client only the state topics of the use cases assigned to it.
    /// </summary>
    public const string CurrentPattern = @"^ekkodale\.gaeco\.graph\.public\.([^.]+)\." + StateSuffix + "$";

    /// <summary>How long an inbox keeps a message: 7 days, in milliseconds.</summary>
    public const long InboxRetentionMs = 604_800_000;

    /// <summary>
    /// The settings of an inbox: deleted after <see cref="InboxRetentionMs"/>, never compacted, as a
    /// compacted inbox would drop events of a batch.
    /// </summary>
    public static IReadOnlyDictionary<string, string> InboxConfigs { get; } = new ReadOnlyDictionary<string, string>(new Dictionary<string, string>
    {
        ["cleanup.policy"] = "delete",
        ["retention.ms"] = InboxRetentionMs.ToString(CultureInfo.InvariantCulture),
    });

    /// <summary>
    /// The settings of a state topic: compacted, tombstones kept for 7 days (a reader with unread
    /// messages older than that reads from the start), a replaced or deleted value gone within about two
    /// hours, so that a rebuild reads little history.
    /// </summary>
    public static IReadOnlyDictionary<string, string> StateConfigs { get; } = new ReadOnlyDictionary<string, string>(new Dictionary<string, string>
    {
        ["cleanup.policy"] = "compact",
        ["delete.retention.ms"] = "604800000",
        ["segment.ms"] = "3600000",
        ["max.compaction.lag.ms"] = "3600000",
    });

    /// <summary>
    /// The inbox of a module: <see cref="InboxEvent"/>s, written by the module, read by the event router.
    /// </summary>
    /// <param name="module">
    /// The module: its Keycloak client id, e.g. <c>app-room-booking</c>. Only <c>a-z</c>, <c>0-9</c> and <c>-</c>.
    /// </param>
    public static string Inbox(string module) => InboxPrefix + module;

    /// <summary>The module an inbox belongs to, the rest of its name; null when <paramref name="topic"/> is no inbox.</summary>
    public static string? ModuleOfInbox(string topic) =>
        topic.Length > InboxPrefix.Length && topic.StartsWith(InboxPrefix, StringComparison.Ordinal) ? topic[InboxPrefix.Length..] : null;

    /// <summary>
    /// The state of one use case: <see cref="NodeState"/>, <see cref="RelationState"/> and
    /// <see cref="BatchApplied"/> under the keys of <see cref="GraphKeys"/>, and tombstones. Written by
    /// the event router only, read by everyone.
    /// </summary>
    /// <param name="useCaseId">The use case id, as in <see cref="InboxEvent.UseCaseId"/>; lower-case with hyphens in the name.</param>
    public static string Current(Guid useCaseId) =>
        string.Format(CultureInfo.InvariantCulture, CurrentFormat, useCaseId.ToString("D"));

    /// <summary>
    /// Reads the use case of a state topic. False when <paramref name="topic"/> is no state topic, or
    /// its use case part is not a GUID as <see cref="Current"/> writes it (lower-case with hyphens), so
    /// one use case has exactly one state topic.
    /// </summary>
    /// <param name="topic">The topic name.</param>
    /// <param name="useCaseId">The use case.</param>
    public static bool TryParseCurrent(string? topic, out Guid useCaseId)
    {
        useCaseId = Guid.Empty;
        if (topic is null || CurrentRegex().Match(topic) is not { Success: true } match)
            return false;
        var id = match.Groups[1].Value;
        if (!Guid.TryParseExact(id, "D", out var parsed) || parsed.ToString("D") != id)
            return false;
        useCaseId = parsed;
        return true;
    }

    [GeneratedRegex(CurrentPattern)]
    private static partial Regex CurrentRegex();
}
