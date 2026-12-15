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
using Gaeco.EventRouter.Api.Debug;
using Gaeco.EventRouter.Api.Options;
using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.AspNetCore.Authorization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Microsoft.IdentityModel.JsonWebTokens;
using Microsoft.IdentityModel.Tokens;

namespace Gaeco.EventRouter.Api.Tests;

/// <summary>
/// The debug API accepts only tokens of the realm that name the router's client in <c>aud</c>, and of those only
/// the admins of that client.
/// </summary>
public class DebugAuthenticationTests
{
    private const string Issuer = "http://keycloak.test/realms/gaeco";
    private const string PublicIssuer = "http://localhost:9345/realms/gaeco";
    private const string Client = "core-event-router";
    private static readonly SymmetricSecurityKey Key = new(new byte[32]);

    private static ServiceProvider Services(string? audience = null)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddOptions<KeycloakOptions>().Configure(o =>
        {
            o.ServerUrl = "http://keycloak.test";
            o.PublicUrl = "http://localhost:9345";
            o.Realm = "gaeco";
            o.ClientId = Client;
            o.Audience = audience;
        });
        services.AddAdminAuthorization();
        return services.BuildServiceProvider();
    }

    private static string Token(string issuer, string[] audiences, params string[] roles)
    {
        var claims = new Dictionary<string, object>
        {
            ["resource_access"] = new Dictionary<string, object> { [Client] = new Dictionary<string, object> { ["roles"] = roles } },
        };
        if (audiences.Length > 0)
            claims["aud"] = audiences;
        return new JsonWebTokenHandler().CreateToken(new SecurityTokenDescriptor
        {
            Issuer = issuer,
            Expires = DateTime.UtcNow.AddMinutes(5),
            Claims = claims,
            SigningCredentials = new SigningCredentials(Key, SecurityAlgorithms.HmacSha256),
        });
    }

    /// <summary>Validates as the scheme does, with the test key in place of the realm's keys.</summary>
    private static async Task<TokenValidationResult> ValidateAsync(ServiceProvider services, string token)
    {
        var parameters = services.GetRequiredService<IOptionsMonitor<JwtBearerOptions>>()
            .Get(JwtBearerDefaults.AuthenticationScheme).TokenValidationParameters.Clone();
        parameters.IssuerSigningKey = Key;
        return await new JsonWebTokenHandler().ValidateTokenAsync(token, parameters);
    }

    private static async Task<bool> IsAdminAsync(ServiceProvider services, ClaimsIdentity identity)
    {
        var policy = await services.GetRequiredService<IAuthorizationPolicyProvider>().GetPolicyAsync(AdminAuthorization.Admin);
        return (await services.GetRequiredService<IAuthorizationService>().AuthorizeAsync(new ClaimsPrincipal(identity), policy!)).Succeeded;
    }

    /// <summary>The router's plugin token: the router's client among the audiences, issued under either address.</summary>
    [Theory]
    [InlineData(Issuer)]
    [InlineData(PublicIssuer)]
    public async Task ATokenForTheRoutersClient_IsAccepted_AndItsAdminGetsIn(string issuer)
    {
        using var services = Services();

        var result = await ValidateAsync(services, Token(issuer, [Client, "account", "core-instance"], KeycloakOptions.AdminRole));

        Assert.True(result.IsValid);
        Assert.True(await IsAdminAsync(services, result.ClaimsIdentity));
    }

    [Fact]
    public async Task AUserOfTheRoutersClient_IsAuthenticated_ButNoAdmin()
    {
        using var services = Services();

        var result = await ValidateAsync(services, Token(Issuer, [Client], "user"));

        Assert.True(result.IsValid);
        Assert.False(await IsAdminAsync(services, result.ClaimsIdentity));
    }

    /// <summary>A token for another client is refused even when it carries the router's admin role.</summary>
    [Fact]
    public async Task ATokenForAnotherClient_IsRejected()
    {
        using var services = Services();

        Assert.False((await ValidateAsync(services, Token(Issuer, ["core-instance", "account"], KeycloakOptions.AdminRole))).IsValid);
    }

    [Fact]
    public async Task ATokenWithoutAudience_IsRejected()
    {
        using var services = Services();

        Assert.False((await ValidateAsync(services, Token(Issuer, [], KeycloakOptions.AdminRole))).IsValid);
    }

    /// <summary><c>Keycloak:Audience</c> replaces the client id as audience.</summary>
    [Fact]
    public async Task TheConfiguredAudience_ReplacesTheClient()
    {
        using var services = Services("router-api");

        Assert.True((await ValidateAsync(services, Token(Issuer, ["router-api"], KeycloakOptions.AdminRole))).IsValid);
        Assert.False((await ValidateAsync(services, Token(Issuer, [Client], KeycloakOptions.AdminRole))).IsValid);
    }
}
