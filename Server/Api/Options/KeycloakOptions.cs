// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.ComponentModel.DataAnnotations;

namespace Gaeco.EventRouter.Api.Options;

/// <summary>The realm whose bearer tokens guard the debug API, and who counts as admin.</summary>
public class KeycloakOptions
{
    public const string SectionName = "Keycloak";

    /// <summary>Keycloak as the router reaches it, without <c>/realms</c>.</summary>
    [Required]
    public string ServerUrl { get; set; } = string.Empty;

    [Required]
    public string Realm { get; set; } = string.Empty;

    /// <summary>
    /// Keycloak as the browser reaches it, when that differs from <see cref="ServerUrl"/> (locally
    /// <c>http://localhost:9345</c>): the tokens name it as their issuer.
    /// </summary>
    public string? PublicUrl { get; set; }

    /// <summary>
    /// The client whose roles in the token's <c>resource_access</c> decide who is an admin: the router's
    /// own, from <see cref="AppClient"/>.
    /// </summary>
    public string ClientId { get; set; } = string.Empty;

    /// <summary>
    /// The audience a token of the debug API must name in its <c>aud</c> claim (<c>Keycloak:Audience</c>): the
    /// router's own client. Empty: <see cref="ClientId"/>.
    /// </summary>
    public string? Audience
    {
        get => string.IsNullOrEmpty(_audience) ? ClientId : _audience;
        set => _audience = value;
    }

    private string? _audience;

    /// <summary>The client role that makes a user an admin, declared by the label <c>app.client.role.admin</c>.</summary>
    public const string AdminRole = "admin";

    public string RealmUrl => $"{ServerUrl.TrimEnd('/')}/realms/{Realm}";

    /// <summary>The issuers a token may name.</summary>
    public IEnumerable<string> Issuers =>
        string.IsNullOrWhiteSpace(PublicUrl) ? [RealmUrl] : [RealmUrl, $"{PublicUrl.TrimEnd('/')}/realms/{Realm}"];
}
