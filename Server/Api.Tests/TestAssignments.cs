// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Gaeco.EventRouter.Api.Routing;

namespace Gaeco.EventRouter.Api.Tests;

/// <summary>Use case assignments for tests: every module may use every use case, except those refused here.</summary>
internal sealed class TestAssignments : IUseCaseAssignment
{
    /// <summary>The refusals per module and use case.</summary>
    public Dictionary<(string Module, Guid UseCase), string> Refused { get; } = [];

    /// <summary>The modules and use cases asked about.</summary>
    public List<(string Module, Guid UseCase)> Asked { get; } = [];

    public Task<string?> RefusalAsync(string module, Guid useCase, CancellationToken cancellationToken)
    {
        Asked.Add((module, useCase));
        return Task.FromResult(Refused.GetValueOrDefault((module, useCase)));
    }
}
