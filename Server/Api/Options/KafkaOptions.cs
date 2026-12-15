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
using Confluent.Kafka;

namespace Gaeco.EventRouter.Api.Options;

/// <summary>
/// Kafka configuration: the broker address and the login. Topics, consumer groups and tuning are
/// fixed in code because they are never an environment decision.
/// </summary>
public class KafkaOptions
{
    public const string SectionName = "Kafka";

    /// <summary>The largest message the router sends or fetches; the broker accepts 50 MB.</summary>
    public const int MessageMaxBytes = 10 * 1024 * 1024;

    /// <summary>The Kafka broker address.</summary>
    [Required]
    public string Address { get; set; } = string.Empty;

    /// <summary>
    /// The router's Keycloak client, which it logs in to the broker with, from <see cref="AppClient"/>.
    /// The broker lets the router write the topics <c>ekkodale.gaeco.core-event-router.*</c> and
    /// <c>ekkodale.gaeco.graph.public.*</c> and use only the consumer groups starting with this id.
    /// </summary>
    public string ClientId { get; set; } = string.Empty;

    /// <summary>The secret of <see cref="ClientId"/>.</summary>
    public string ClientSecret { get; set; } = string.Empty;

    /// <summary>The Keycloak token endpoint: <c>&lt;keycloak&gt;/realms/&lt;realm&gt;/protocol/openid-connect/token</c>.</summary>
    [Required]
    public string TokenEndpoint { get; set; } = string.Empty;

    /// <summary>A consumer group of the router: the client id, a dot and the name.</summary>
    public string ConsumerGroup(string name) => $"{ClientId}.{name}";

    /// <summary>The client id, or <c>core-event-router</c> without one (a test broker without login).</summary>
    public string ClientIdOrDefault => string.IsNullOrEmpty(ClientId) ? "core-event-router" : ClientId;

    /// <summary>
    /// The one fixed <c>transactional.id</c> of the state producer, <c>core-event-router.state</c>: Kafka
    /// lets only one producer with it write at a time. The broker grants the router the prefix
    /// <c>core-event-router.</c>.
    /// </summary>
    public string StateTransactionalId => $"{ClientIdOrDefault}.state";

    /// <summary>
    /// Adds the login to the broker: an access token of the client's service account with the
    /// scope "kafka". Without a client id nothing is added (e.g. a test broker without login).
    /// </summary>
    public void ApplyLogin(ClientConfig config)
    {
        if (string.IsNullOrEmpty(ClientId))
            return;

        config.SecurityProtocol = SecurityProtocol.SaslPlaintext;
        config.SaslMechanism = SaslMechanism.OAuthBearer;
        config.SaslOauthbearerMethod = SaslOauthbearerMethod.Oidc;
        config.SaslOauthbearerTokenEndpointUrl = TokenEndpoint;
        config.SaslOauthbearerClientId = ClientId;
        config.SaslOauthbearerClientSecret = ClientSecret;
        config.SaslOauthbearerScope = "kafka";
    }
}
