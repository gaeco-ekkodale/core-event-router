// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Gaeco.Access.Contracts;
using Gaeco.Access.Projection;
using Gaeco.Guideline.Contracts;
using Gaeco.Guideline.Projection;
using Gaeco.Ontology.Contracts;
using Gaeco.Ontology.Projection;
using Gaeco.UseCase.Contracts;
using Gaeco.UseCase.Projection;

namespace Gaeco.EventRouter.Api.Tests;

/// <summary>The progress of the router's projections as their readers report it: per topic.</summary>
internal static class TestProgress
{
    public static UseCaseProjectionProgress UseCases(bool caughtUp = true, bool rebuilding = false, long position = 0, long pending = 0) => new()
    {
        Topics = new Dictionary<string, UseCaseTopicProgress>
        {
            [UseCaseTopics.UseCases] = new() { CaughtUp = caughtUp, Rebuilding = rebuilding, Position = position, Pending = pending },
        },
    };

    public static GuidelineProjectionProgress Guidelines(bool caughtUp = true, bool rebuilding = false, long position = 0, long pending = 0) => new()
    {
        Topics = new Dictionary<string, GuidelineTopicProgress>
        {
            [GuidelineTopics.Guidelines] = new() { CaughtUp = caughtUp, Rebuilding = rebuilding, Position = position, Pending = pending },
        },
    };

    public static OntologyProjectionProgress Ontologies(bool caughtUp = true, bool rebuilding = false, long position = 0, long pending = 0) => new()
    {
        Topics = new Dictionary<string, OntologyTopicProgress>
        {
            [OntologyTopics.Ontologies] = new() { CaughtUp = caughtUp, Rebuilding = rebuilding, Position = position, Pending = pending },
        },
    };

    /// <summary>Both topics caught up or not; <paramref name="pending"/> counts in the rights topic.</summary>
    public static AccessProjectionProgress Access(
        bool caughtUp = true, bool rebuilding = false, long rightsPosition = 0, long userGroupsPosition = 0, long pending = 0) => new()
    {
        Topics = new Dictionary<string, AccessTopicProgress>
        {
            [AccessTopics.ClassificationRights] = new() { CaughtUp = caughtUp, Rebuilding = rebuilding, Position = rightsPosition, Pending = pending },
            [AccessTopics.UserGroups] = new() { CaughtUp = caughtUp, Position = userGroupsPosition },
        },
    };
}
