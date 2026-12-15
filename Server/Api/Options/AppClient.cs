// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

namespace Gaeco.EventRouter.Api.Options;

/// <summary>
/// The router's Keycloak client <c>core-event-router</c>: its Kafka login and the client whose roles make
/// an admin. The AppOrchestrator sets both variables in the container.
/// </summary>
public sealed class AppClient
{
    public const string IdKey = "KEYCLOAK_CLIENT_ID";
    public const string SecretKey = "KEYCLOAK_CLIENT_SECRET";

    private AppClient(string id, string secret) => (Id, Secret) = (id, secret);

    public string Id { get; }
    public string Secret { get; }

    /// <summary>Reads the client and fails when a variable is missing.</summary>
    public static AppClient Read(IConfiguration configuration)
    {
        string[] keys = [IdKey, SecretKey];
        var missing = keys.Where(key => string.IsNullOrWhiteSpace(configuration[key])).ToList();
        if (missing.Count > 0)
            throw new InvalidOperationException(
                $"Missing {string.Join(" and ", missing)}: the router's Keycloak client, which the AppOrchestrator sets in the container.");
        return new AppClient(configuration[IdKey]!, configuration[SecretKey]!);
    }
}
