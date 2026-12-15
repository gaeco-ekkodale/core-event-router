// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Globalization;
using Gaeco.Graph.Projection.Entities;
using Gaeco.Graph.Contracts;

namespace Gaeco.Graph.Projection.Internal;

/// <summary>Where the reader starts on a topic assigned to it: at the stored position, or at the start of the topic.</summary>
internal static class StartPosition
{
    /// <summary>The topic setting of how long compaction keeps a tombstone.</summary>
    internal const string DeleteRetentionSetting = "delete.retention.ms";

    /// <summary><see cref="DeleteRetentionSetting"/> of the state topics, from the contract (<see cref="GraphTopics.StateConfigs"/>).</summary>
    internal static readonly TimeSpan DeleteRetention =
        TimeSpan.FromMilliseconds(long.Parse(GraphTopics.StateConfigs[DeleteRetentionSetting], NumberStyles.None, CultureInfo.InvariantCulture));

    /// <summary>
    /// Why the topic is read anew from its start, or null to read on at the stored position: no position is
    /// stored; the topic was recreated (another <paramref name="topicId"/>); the position is outside the
    /// partition (<paramref name="low"/> to <paramref name="high"/>), e.g. a deletion of the rows was
    /// interrupted; or unread messages are older than <see cref="DeleteRetention"/>
    /// (<paramref name="retainedFrom"/> is the first offset of a younger message, <paramref name="high"/> if
    /// there is none), so compaction may have removed tombstones among them.
    /// </summary>
    public static string? ReadAnewBecause(GraphCheckpoint? checkpoint, string? topicId, long low, long high, long retainedFrom) =>
        checkpoint is null ? "no position is stored"
        : checkpoint.TopicId != topicId ? $"the topic was recreated (id {topicId ?? "none"}, stored {checkpoint.TopicId ?? "none"})"
        : checkpoint.NextOffset < low || checkpoint.NextOffset > high
            ? $"the stored position {checkpoint.NextOffset} is outside the partition ({low} to {high})"
        : checkpoint.NextOffset < high && checkpoint.NextOffset < retainedFrom
            ? $"unread messages from {checkpoint.NextOffset} on are older than {DeleteRetentionSetting} of the state topics ({DeleteRetention.TotalDays:0.#} days), so compaction may have removed tombstones among them"
        : null;
}
