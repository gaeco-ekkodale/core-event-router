// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Gaeco.Access.Projection;
using Gaeco.Guideline.Projection;
using Gaeco.UseCase.Projection;
using Microsoft.EntityFrameworkCore;

namespace Gaeco.EventRouter.Api.Debug;

/// <summary>A use case for the pick lists of the debug UI.</summary>
public sealed record DebugUseCase(Guid Id, string Name);

/// <summary>A classification a use case releases; <see cref="Defined"/> false when no guideline defines it.</summary>
public sealed record DebugClassification(string Identifier, string? Name, bool Defined);

/// <summary>What the pick lists of the debug UI offer, from the projections the router reads.</summary>
public interface IDebugCatalog
{
    Task<IReadOnlyList<DebugUseCase>> UseCasesAsync(CancellationToken cancellationToken);

    /// <summary>The classifications the use case releases: some user group has a right on them there.</summary>
    Task<IReadOnlyList<DebugClassification>> ClassificationsAsync(Guid useCase, CancellationToken cancellationToken);

    /// <summary>The keys a value of the classification is stored under, as the router checks them.</summary>
    Task<IReadOnlyList<string>> PropertiesAsync(string classification, CancellationToken cancellationToken);
}

/// <summary>The pick lists from the UseCase, Access and Guideline projections.</summary>
public sealed class ProjectionDebugCatalog(IUseCaseCatalog useCases, IAccessQueries access, IGuidelineCatalog guidelines) : IDebugCatalog
{
    public async Task<IReadOnlyList<DebugUseCase>> UseCasesAsync(CancellationToken cancellationToken) =>
        (await useCases.GetUseCasesAsync(cancellationToken))
            .Select(u => new DebugUseCase(u.UseCaseId, u.Name))
            .OrderBy(u => u.Name)
            .ToList();

    public async Task<IReadOnlyList<DebugClassification>> ClassificationsAsync(Guid useCase, CancellationToken cancellationToken)
    {
        var released = await access.ClassificationRights
            .Where(r => r.UseCaseId == useCase)
            .Select(r => r.ClassificationIdentifier)
            .Distinct()
            .ToListAsync(cancellationToken);
        var names = (await guidelines.GetClassificationsAsync(cancellationToken: cancellationToken))
            .GroupBy(c => c.Identifier)
            .ToDictionary(g => g.Key, g => g.First().Name);
        return released
            .Select(identifier => new DebugClassification(identifier, names.GetValueOrDefault(identifier), names.ContainsKey(identifier)))
            .OrderBy(c => c.Name ?? c.Identifier)
            .ToList();
    }

    public async Task<IReadOnlyList<string>> PropertiesAsync(string classification, CancellationToken cancellationToken) =>
        (await guidelines.GetPropertiesAsync(classification, cancellationToken))
            .Select(p => p.Property?.Identifier ?? p.Identifier)
            .OfType<string>()
            .Distinct()
            .Order()
            .ToList();
}
