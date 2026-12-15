// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Design;

namespace Gaeco.EventRouter.Api.Data;

/// <summary>Creates the context for <c>dotnet ef</c>, which needs no running database or broker.</summary>
public sealed class RouterDbContextFactory : IDesignTimeDbContextFactory<RouterDbContext>
{
    public RouterDbContext CreateDbContext(string[] args) =>
        new(new DbContextOptionsBuilder<RouterDbContext>()
            .UseNpgsql("Host=localhost;Database=eventrouter_v3;Username=eventrouter;Password=design-time")
            .Options);
}
