// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

namespace Gaeco.Graph.Contracts;

/// <summary>
/// The effective source the router keeps existence, values and relations under: <c>{module}/{Source}</c>,
/// or <c>{module}</c> without a <see cref="InboxEvent.Source"/>. The module comes from the inbox topic,
/// so a module can only speak for, and withdraw, its own sources.
/// </summary>
public static class GraphSources
{
    /// <summary>The effective source of an event of <paramref name="module"/> with the sub-source <paramref name="source"/>.</summary>
    public static string Effective(string module, string? source)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(module);
        return string.IsNullOrEmpty(source) ? module : module + "/" + source;
    }

    /// <summary>Whether <paramref name="effectiveSource"/> is <paramref name="module"/> itself or one of its sub-sources.</summary>
    public static bool BelongsTo(string effectiveSource, string module) =>
        effectiveSource.Length >= module.Length
        && effectiveSource.StartsWith(module, StringComparison.Ordinal)
        && (effectiveSource.Length == module.Length || effectiveSource[module.Length] == '/');
}
