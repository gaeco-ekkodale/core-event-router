// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Gaeco.Graph.Projection.Entities;
using Microsoft.EntityFrameworkCore;

namespace Gaeco.Graph.Projection;

/// <summary>Maps the projection tables into the service's DbContext.</summary>
public static class GraphProjectionModelBuilderExtensions
{
    /// <summary>The column of the generation that last read a row, a shadow property of nodes, relations and batches.</summary>
    internal const string Generation = "Generation";

    /// <summary>
    /// Maps the tables <c>{tablePrefix}node</c>, <c>{tablePrefix}relation</c>, <c>{tablePrefix}batch</c>
    /// and <c>{tablePrefix}checkpoint</c>, e.g. <c>graph_node</c> for <c>"graph_"</c>. Call it from
    /// <c>OnModelCreating</c>, then add a migration. PostgreSQL only. There are no foreign keys, as a
    /// relation may arrive before its ends.
    /// </summary>
    /// <param name="modelBuilder">The model builder of the DbContext.</param>
    /// <param name="tablePrefix">Lowercase letters, digits and <c>_</c>, ending with <c>_</c>, e.g. <c>"graph_"</c>.</param>
    /// <param name="schema">The database schema of the tables, or null for the default schema.</param>
    /// <returns>The model builder, for chaining.</returns>
    /// <exception cref="ArgumentException"><paramref name="tablePrefix"/> is not such a prefix.</exception>
    public static ModelBuilder ApplyGraphProjection(this ModelBuilder modelBuilder, string tablePrefix, string? schema = null)
    {
        ArgumentNullException.ThrowIfNull(modelBuilder);
        ValidateTablePrefix(tablePrefix);

        modelBuilder.Entity<ProjectedNode>(e =>
        {
            e.ToTable(tablePrefix + "node", schema);
            e.HasKey(n => new { n.UseCaseId, n.NodeId });
            e.HasIndex(n => new { n.UseCaseId, n.Classification });
            e.Property(n => n.UseCaseId).HasColumnName("use_case_id");
            e.Property(n => n.NodeId).HasColumnName("node_id").UseCollation("C");
            e.Property(n => n.Classification).HasColumnName("classification").UseCollation("C");
            e.Property(n => n.Status).HasColumnName("status");
            e.Property(n => n.Version).HasColumnName("version");
            e.Property(n => n.Values).HasColumnName("property_values").HasColumnType("jsonb");
            e.Property(n => n.Sources).HasColumnName("sources").HasColumnType("jsonb");
            e.Property(n => n.ArchivedBy).HasColumnName("archived_by").UseCollation("C");
            e.Property(n => n.ArchivedAt).HasColumnName("archived_at");
            e.Property(n => n.ArchivedCause).HasColumnName("archived_cause");
            e.Property(n => n.CausedBy).HasColumnName("caused_by").UseCollation("C");
            e.Property(n => n.UpdatedAt).HasColumnName("updated_at");
            e.Property<long>(Generation).HasColumnName("generation");
        });

        modelBuilder.Entity<ProjectedBatch>(e =>
        {
            e.ToTable(tablePrefix + "batch", schema);
            e.HasKey(b => new { b.UseCaseId, b.BatchId });
            e.Property(b => b.UseCaseId).HasColumnName("use_case_id");
            e.Property(b => b.BatchId).HasColumnName("batch_id").UseCollation("C");
            e.Property(b => b.App).HasColumnName("app").UseCollation("C");
            e.Property(b => b.Source).HasColumnName("source").UseCollation("C");
            e.Property(b => b.Nodes).HasColumnName("nodes");
            e.Property(b => b.Relations).HasColumnName("relations");
            e.Property(b => b.Conflicts).HasColumnName("conflicts");
            e.Property(b => b.UpdatedAt).HasColumnName("updated_at");
            e.Property<long>(Generation).HasColumnName("generation");
        });

        modelBuilder.Entity<ProjectedRelation>(e =>
        {
            e.ToTable(tablePrefix + "relation", schema);
            e.HasKey(r => new { r.UseCaseId, r.Subject, r.Predicate, r.Object });
            e.HasIndex(r => new { r.UseCaseId, r.Object });
            e.Property(r => r.UseCaseId).HasColumnName("use_case_id");
            e.Property(r => r.Subject).HasColumnName("subject").UseCollation("C");
            e.Property(r => r.Predicate).HasColumnName("predicate").UseCollation("C");
            e.Property(r => r.Object).HasColumnName("object").UseCollation("C");
            e.Property(r => r.Version).HasColumnName("version");
            e.Property(r => r.UpdatedAt).HasColumnName("updated_at");
            e.Property<long>(Generation).HasColumnName("generation");
        });

        modelBuilder.Entity<GraphCheckpoint>(e =>
        {
            e.ToTable(tablePrefix + "checkpoint", schema);
            e.HasKey(c => new { c.Topic, c.Partition });
            e.Property(c => c.Topic).HasColumnName("topic").UseCollation("C");
            e.Property(c => c.Partition).HasColumnName("partition");
            e.Property(c => c.TopicId).HasColumnName("topic_id");
            e.Property(c => c.NextOffset).HasColumnName("next_offset");
            e.Property(c => c.Generation).HasColumnName("generation");
            e.Property(c => c.Rebuilding).HasColumnName("rebuilding");
            e.Property(c => c.ConsumerGroup).HasColumnName("consumer_group");
            e.Property(c => c.UpdatedAt).HasColumnName("updated_at");
        });

        return modelBuilder;
    }

    internal static void ValidateTablePrefix(string tablePrefix)
    {
        ArgumentNullException.ThrowIfNull(tablePrefix);
        if (tablePrefix.Length < 2 || tablePrefix[^1] != '_'
            || !tablePrefix.All(c => c is (>= 'a' and <= 'z') or (>= '0' and <= '9') or '_'))
        {
            throw new ArgumentException(
                $"The table prefix \"{tablePrefix}\" is invalid: use lowercase letters, digits and '_', ending with '_' after at least one other character, e.g. \"graph_\".",
                nameof(tablePrefix));
        }
    }
}
