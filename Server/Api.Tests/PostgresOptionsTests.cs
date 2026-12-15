// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Gaeco.EventRouter.Api.Options;
using Npgsql;

namespace Gaeco.EventRouter.Api.Tests;

public sealed class PostgresOptionsTests
{
    [Fact]
    public void TheConnectionString_KeepsAPasswordWithSeparators()
    {
        var options = new PostgresOptions { Host = "db", Port = 5433, Database = "eventrouter_v3", User = "router", Password = "a;b=c'd\"e" };

        var parsed = new NpgsqlConnectionStringBuilder(options.ConnectionString);

        Assert.Equal(("db", 5433, "eventrouter_v3", "router", "a;b=c'd\"e"), (parsed.Host, parsed.Port, parsed.Database, parsed.Username, parsed.Password));
    }
}
