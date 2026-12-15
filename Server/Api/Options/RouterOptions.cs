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
using Npgsql;

namespace Gaeco.EventRouter.Api.Options;

/// <summary>Settings of the router itself.</summary>
public class RouterOptions
{
    public const string SectionName = "Router";

    /// <summary>The most inbox messages read and saved in one database transaction.</summary>
    [Range(1, 50_000)]
    public int ReadSize { get; set; } = 5000;

    /// <summary>How many staged events of a batch are read and validated at a time.</summary>
    [Range(100, 100_000)]
    public int BlockSize { get; set; } = 5000;

    /// <summary>How long one statement that saves a batch or what was read may wait for the database.</summary>
    public TimeSpan SaveTimeout { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>
    /// The <c>transaction.timeout.ms</c> of the state producer: the longest one fan-out may take. The
    /// broker refuses more than its <c>transaction.max.timeout.ms</c> (15 minutes by default).
    /// </summary>
    public TimeSpan StateTransactionTimeout { get; set; } = TimeSpan.FromMinutes(15);

    /// <summary>
    /// Deletes the state topic of a deleted use case once its tombstones are sent. Off by default:
    /// deleting a topic crashes a broker whose data directory is a Windows bind mount.
    /// </summary>
    public bool DeleteStateTopics { get; set; }

    /// <summary>
    /// What happens to a change of a module for a use case it is not assigned (<see cref="Routing.UseCaseAssignment"/>):
    /// rejected (the default), or only logged as a warning and checked like any other.
    /// </summary>
    public UseCaseAssignmentMode UseCaseAssignment { get; set; } = UseCaseAssignmentMode.Reject;

    /// <summary>
    /// What happens to a relation the ontologies do not allow (<see cref="Routing.OntologyRelations"/>): rejected
    /// (the default), or only logged as a warning and accepted.
    /// </summary>
    public RelationCheckMode RelationCheck { get; set; } = RelationCheckMode.Reject;
}

/// <summary>What the router does with a change of a module for a use case it is not assigned.</summary>
public enum UseCaseAssignmentMode
{
    /// <summary>Rejects it.</summary>
    Reject,

    /// <summary>Logs a warning and checks it like any other.</summary>
    Warn,
}

/// <summary>What the router does with a relation the ontologies do not allow.</summary>
public enum RelationCheckMode
{
    /// <summary>Rejects it.</summary>
    Reject,

    /// <summary>Logs a warning once per module, predicate and reason, and accepts it.</summary>
    Warn,
}

/// <summary>The connection to the router's database.</summary>
public class PostgresOptions
{
    public const string SectionName = "Postgres";

    [Required] public string Host { get; set; } = string.Empty;
    public int Port { get; set; } = 5432;

    /// <summary>The router's own database; created at the start if missing.</summary>
    [Required] public string Database { get; set; } = "eventrouter_v3";
    [Required] public string User { get; set; } = string.Empty;
    [Required] public string Password { get; set; } = string.Empty;

    /// <summary>The connection string; a value with <c>;</c> or <c>=</c>, e.g. in the password, is quoted.</summary>
    public string ConnectionString => new NpgsqlConnectionStringBuilder
    {
        Host = Host,
        Port = Port,
        Database = Database,
        Username = User,
        Password = Password,
    }.ConnectionString;
}
