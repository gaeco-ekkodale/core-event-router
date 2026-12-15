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
using Microsoft.Extensions.Configuration;

namespace Gaeco.EventRouter.Api.Tests;

public class AppClientTests
{
    private static IConfiguration Configuration(string? id, string? secret) =>
        new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?> { [AppClient.IdKey] = id, [AppClient.SecretKey] = secret })
            .Build();

    [Fact]
    public void Read_TakesTheClientFromTheTwoVariables()
    {
        var client = AppClient.Read(Configuration("core-event-router", "s"));

        Assert.Equal(("core-event-router", "s"), (client.Id, client.Secret));
    }

    [Theory]
    [InlineData(null, "s", "KEYCLOAK_CLIENT_ID")]
    [InlineData("core-event-router", "", "KEYCLOAK_CLIENT_SECRET")]
    [InlineData(null, null, "KEYCLOAK_CLIENT_ID and KEYCLOAK_CLIENT_SECRET")]
    public void Read_FailsNamingWhatIsMissing(string? id, string? secret, string missing)
    {
        var error = Assert.Throws<InvalidOperationException>(() => AppClient.Read(Configuration(id, secret)));

        Assert.StartsWith($"Missing {missing}:", error.Message);
    }
}
