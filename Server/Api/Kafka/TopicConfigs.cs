// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Confluent.Kafka;
using Confluent.Kafka.Admin;

namespace Gaeco.EventRouter.Api.Kafka;

/// <summary>Brings the settings of the topics the router owns to what the contract says.</summary>
public static class TopicConfigs
{
    /// <summary>
    /// Sets every setting of <paramref name="wanted"/> that a topic has otherwise; leaves the others as
    /// they are. Returns the topics it corrected.
    /// </summary>
    public static async Task<IReadOnlyList<string>> CorrectAsync(
        IAdminClient admin, IReadOnlyCollection<string> topics, IReadOnlyDictionary<string, string> wanted, ILogger logger)
    {
        if (topics.Count == 0)
            return [];
        var described = await admin.DescribeConfigsAsync(topics.Select(t => new ConfigResource { Type = ResourceType.Topic, Name = t }));
        var corrections = new Dictionary<ConfigResource, List<ConfigEntry>>();
        foreach (var result in described)
        {
            var differing = wanted
                .Where(w => result.Entries.GetValueOrDefault(w.Key)?.Value != w.Value)
                .Select(w => new ConfigEntry { Name = w.Key, Value = w.Value, IncrementalOperation = AlterConfigOpType.Set })
                .ToList();
            if (differing.Count == 0)
                continue;
            corrections[result.ConfigResource] = differing;
            logger.LogWarning("Topic {Topic} has {Settings}; correcting it to {Wanted}.", result.ConfigResource.Name,
                string.Join(", ", differing.Select(d => $"{d.Name}={result.Entries.GetValueOrDefault(d.Name)?.Value ?? "(unset)"}")),
                string.Join(", ", differing.Select(d => $"{d.Name}={d.Value}")));
        }
        if (corrections.Count > 0)
            await admin.IncrementalAlterConfigsAsync(corrections);
        return corrections.Keys.Select(k => k.Name).ToList();
    }
}
