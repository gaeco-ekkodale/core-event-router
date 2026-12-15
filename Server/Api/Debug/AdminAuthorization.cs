// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Security.Claims;
using System.Text.Json;
using Gaeco.EventRouter.Api.Options;
using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.AspNetCore.Authorization;
using Microsoft.Extensions.Options;
using Microsoft.IdentityModel.Tokens;

namespace Gaeco.EventRouter.Api.Debug;

/// <summary>
/// Bearer tokens of the realm for the router's client, and the policy that lets only admins of that client in:
/// the debug API shows every claim and sends claims on the router's behalf.
/// </summary>
public static class AdminAuthorization
{
    public const string Admin = "Admin";

    public static IServiceCollection AddAdminAuthorization(this IServiceCollection services)
    {
        services.AddAuthentication(JwtBearerDefaults.AuthenticationScheme).AddJwtBearer();
        services.AddOptions<JwtBearerOptions>(JwtBearerDefaults.AuthenticationScheme)
            .Configure<IOptions<KeycloakOptions>>((jwt, keycloak) =>
            {
                jwt.Authority = keycloak.Value.RealmUrl;
                jwt.RequireHttpsMetadata = keycloak.Value.RealmUrl.StartsWith("https://", StringComparison.Ordinal);
                jwt.TokenValidationParameters = new TokenValidationParameters
                {
                    // A token of the realm (issuer, signature) meant for the router: the plugin tokens the
                    // PluginHost exchanges name the router's client in aud.
                    ValidateAudience = true,
                    ValidAudience = keycloak.Value.Audience,
                    ValidateIssuer = true,
                    ValidIssuers = keycloak.Value.Issuers,
                    ValidateIssuerSigningKey = true,
                    ValidateLifetime = true,
                };
            });

        services.AddSingleton<IAuthorizationHandler, AdminRoleHandler>();
        services.AddAuthorizationBuilder()
            .AddPolicy(Admin, policy => policy.RequireAuthenticatedUser().AddRequirements(new AdminRequirement()));
        return services;
    }

    /// <summary>
    /// The Keycloak <c>sub</c> of the user, the actor of what they change (the handler maps it to
    /// <see cref="ClaimTypes.NameIdentifier"/>); null without one.
    /// </summary>
    public static string? ActorOf(ClaimsPrincipal user) =>
        user.FindFirst("sub")?.Value ?? user.FindFirst(ClaimTypes.NameIdentifier)?.Value;

    /// <summary>The user's name as the token carries it (<c>name</c>, else <c>preferred_username</c>); null without one.</summary>
    public static string? NameOf(ClaimsPrincipal user) =>
        user.FindFirst("name")?.Value ?? user.FindFirst("preferred_username")?.Value;
}

public sealed class AdminRequirement : IAuthorizationRequirement;

/// <summary>Succeeds when <c>resource_access.&lt;client&gt;.roles</c> holds the admin role.</summary>
public sealed class AdminRoleHandler(IOptionsMonitor<KeycloakOptions> keycloak) : AuthorizationHandler<AdminRequirement>
{
    protected override Task HandleRequirementAsync(AuthorizationHandlerContext context, AdminRequirement requirement)
    {
        var options = keycloak.CurrentValue;
        if (context.User.FindAll("resource_access").Any(claim => HasRole(claim, options.ClientId, KeycloakOptions.AdminRole)))
            context.Succeed(requirement);
        return Task.CompletedTask;
    }

    internal static bool HasRole(Claim claim, string clientId, string role)
    {
        try
        {
            using var json = JsonDocument.Parse(claim.Value);
            return json.RootElement.ValueKind == JsonValueKind.Object
                   && json.RootElement.TryGetProperty(clientId, out var client)
                   && client.ValueKind == JsonValueKind.Object
                   && client.TryGetProperty("roles", out var roles)
                   && roles.ValueKind == JsonValueKind.Array
                   && roles.EnumerateArray().Any(r => r.ValueKind == JsonValueKind.String && r.GetString() == role);
        }
        catch (JsonException)
        {
            return false;
        }
    }
}
