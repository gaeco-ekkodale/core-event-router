// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Gaeco.EventRouter.Api.Batches;
using Gaeco.Access.Projection;
using Gaeco.Guideline.Projection;
using Gaeco.Ontology.Projection;
using Gaeco.UseCase.Projection;
using Microsoft.EntityFrameworkCore;

namespace Gaeco.EventRouter.Api.Data;

/// <summary>
/// The router's database: the saved graph and conflicts, the batches with their staged events, the
/// outbox, where it stands in the inboxes, and the projections it checks changes against.
/// </summary>
public class RouterDbContext(DbContextOptions<RouterDbContext> options) : DbContext(options)
{
    public DbSet<StoredNode> Nodes => Set<StoredNode>();
    public DbSet<StoredRelation> Relations => Set<StoredRelation>();
    public DbSet<StoredConflict> Conflicts => Set<StoredConflict>();
    public DbSet<BatchRecord> Batches => Set<BatchRecord>();
    public DbSet<StagedEvent> StagedEvents => Set<StagedEvent>();
    public DbSet<OutboxMessage> Outbox => Set<OutboxMessage>();
    public DbSet<SeenEvent> SeenEvents => Set<SeenEvent>();
    public DbSet<InboxCheckpoint> InboxCheckpoints => Set<InboxCheckpoint>();
    public DbSet<UseCaseDeletion> UseCaseDeletions => Set<UseCaseDeletion>();
    public DbSet<SourceUseCase> SourceUseCases => Set<SourceUseCase>();
    public DbSet<PublishedRight> PublishedRights => Set<PublishedRight>();
    public DbSet<RightsChange> RightsChanges => Set<RightsChange>();
    public DbSet<FanoutJob> FanoutJobs => Set<FanoutJob>();
    public DbSet<FanoutTask> FanoutTasks => Set<FanoutTask>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.ApplyUseCaseProjection("usecase_");
        modelBuilder.ApplyGuidelineProjection("guideline_");
        modelBuilder.ApplyOntologyProjection("ontology_");
        modelBuilder.ApplyAccessProjection("access_");

        modelBuilder.Entity<StoredNode>(e =>
        {
            e.ToTable("node");
            e.HasKey(x => x.Id);
            e.Property(x => x.Id).HasColumnName("id");
            e.Property(x => x.Classification).HasColumnName("classification");
            e.Property(x => x.Version).HasColumnName("version");
            e.Property(x => x.Status).HasColumnName("status");
            e.Property(x => x.State).HasColumnName("state");
            e.Property(x => x.UpdatedAt).HasColumnName("updated_at");
            e.Property(x => x.Provenance).HasColumnName("provenance");
            // The nodes of a classification, in pages: a change of rights sends or removes them.
            e.HasIndex(x => new { x.Classification, x.Id });
            e.HasIndex(x => x.Provenance).HasMethod("gin");
        });

        modelBuilder.Entity<StoredRelation>(e =>
        {
            e.ToTable("relation");
            e.HasKey(x => new { x.SubjectId, x.Predicate, x.ObjectId });
            e.Property(x => x.SubjectId).HasColumnName("subject_id");
            e.Property(x => x.Predicate).HasColumnName("predicate");
            e.Property(x => x.ObjectId).HasColumnName("object_id");
            e.Property(x => x.Sources).HasColumnName("sources");
            e.Property(x => x.Provenance).HasColumnName("provenance");
            e.Property(x => x.Version).HasColumnName("version");
            e.Property(x => x.UpdatedAt).HasColumnName("updated_at");
            e.Property(x => x.RemovedBy).HasColumnName("removed_by");
            e.Property(x => x.RemovedAt).HasColumnName("removed_at");
            e.HasIndex(x => x.ObjectId);
            e.HasIndex(x => x.Provenance).HasMethod("gin");
        });

        modelBuilder.Entity<StoredConflict>(e =>
        {
            e.ToTable("conflict");
            e.HasKey(x => x.Id);
            e.Property(x => x.Id).HasColumnName("id");
            e.Property(x => x.Seq).HasColumnName("seq");
            e.Property(x => x.UseCaseId).HasColumnName("use_case_id");
            e.Property(x => x.NodeId).HasColumnName("node_id");
            e.Property(x => x.Status).HasColumnName("status");
            e.Property(x => x.Body).HasColumnName("body");
            e.Property(x => x.CreatedAt).HasColumnName("created_at");
            e.Property(x => x.Kind).HasColumnName("kind").HasDefaultValue(Graph.ConflictKind.Value);
            e.Property(x => x.CausedBy).HasColumnName("caused_by");
            e.HasIndex(x => new { x.UseCaseId, x.Status });
            e.HasIndex(x => x.NodeId);
            e.HasIndex(x => x.CausedBy);
        });

        modelBuilder.Entity<BatchRecord>(e =>
        {
            e.ToTable("batch");
            e.HasKey(x => new { x.Module, x.BatchId });
            e.Property(x => x.Module).HasColumnName("module");
            e.Property(x => x.BatchId).HasColumnName("batch_id");
            e.Property(x => x.Single).HasColumnName("single");
            e.Property(x => x.Source).HasColumnName("source");
            e.Property(x => x.UseCaseId).HasColumnName("use_case_id");
            e.Property(x => x.Actor).HasColumnName("actor");
            e.Property(x => x.Status).HasColumnName("status");
            e.Property(x => x.Mode).HasColumnName("mode");
            e.Property(x => x.Staged).HasColumnName("staged");
            e.Property(x => x.StartedAt).HasColumnName("started_at");
            e.Property(x => x.LastEventAt).HasColumnName("last_event_at");
            e.Property(x => x.ClosedAt).HasColumnName("closed_at");
            e.Property(x => x.Nodes).HasColumnName("nodes");
            e.Property(x => x.Relations).HasColumnName("relations");
            e.Property(x => x.Conflicts).HasColumnName("conflicts");
            e.Property(x => x.Reasons).HasColumnName("reasons");
            e.Property(x => x.DecidedAt).HasColumnName("decided_at");
            e.Property(x => x.ConflictSeed).HasColumnName("conflict_seed");
            e.Property(x => x.CompletedSeq).HasColumnName("completed_seq");
            // A new batch has written to no use case's topic yet.
            e.Property(x => x.UseCases).HasColumnName("use_cases").HasDefaultValueSql("'{}'");
            e.HasIndex(x => x.Status);
            e.HasIndex(x => x.StartedAt);
            // The highest number given, for the next completion.
            e.HasIndex(x => x.CompletedSeq);
            // The oldest finished batch that may be forgotten, and forgetting it.
            e.HasIndex(x => x.ClosedAt).HasFilter(BatchStore.Forgettable).HasDatabaseName("IX_batch_closed_at_forgettable");
        });

        modelBuilder.Entity<StagedEvent>(e =>
        {
            e.ToTable("batch_event");
            e.HasKey(x => new { x.Module, x.BatchId, x.EventId });
            // Compared only for equality; byte order keeps the keys of a large staging cheap to index.
            e.Property(x => x.Module).HasColumnName("module").UseCollation("C");
            e.Property(x => x.BatchId).HasColumnName("batch_id").UseCollation("C");
            e.Property(x => x.EventId).HasColumnName("event_id").UseCollation("C");
            e.Property(x => x.Seq).HasColumnName("seq").UseIdentityByDefaultColumn();
            e.Property(x => x.EventType).HasColumnName("event_type");
            e.Property(x => x.Body).HasColumnName("body");
            e.HasIndex(x => new { x.Module, x.BatchId, x.Seq });
        });

        modelBuilder.Entity<OutboxMessage>(e =>
        {
            e.ToTable("outbox");
            e.HasKey(x => x.Id);
            e.Property(x => x.Id).HasColumnName("id").UseIdentityByDefaultColumn();
            e.Property(x => x.Batch).HasColumnName("batch");
            e.Property(x => x.Topic).HasColumnName("topic");
            e.Property(x => x.Key).HasColumnName("key");
            e.Property(x => x.Value).HasColumnName("value");
            e.Property(x => x.IsState).HasColumnName("is_state");
            e.Property(x => x.EventType).HasColumnName("event_type");
            e.Property(x => x.UseCaseId).HasColumnName("use_case_id");
            e.Property(x => x.CausedBy).HasColumnName("caused_by");
            e.Property(x => x.Origin).HasColumnName("origin");
            e.HasIndex(x => x.Batch);
        });

        modelBuilder.Entity<SeenEvent>(e =>
        {
            e.ToTable("seen_event");
            e.HasKey(x => new { x.Module, x.EventId });
            e.Property(x => x.Module).HasColumnName("module");
            e.Property(x => x.EventId).HasColumnName("event_id");
            e.Property(x => x.SeenAt).HasColumnName("seen_at");
            // The oldest seen change, and forgetting it.
            e.HasIndex(x => x.SeenAt);
        });

        modelBuilder.Entity<InboxCheckpoint>(e =>
        {
            e.ToTable("inbox_checkpoint");
            e.HasKey(x => new { x.Topic, x.Partition });
            e.Property(x => x.Topic).HasColumnName("topic");
            e.Property(x => x.Partition).HasColumnName("partition");
            e.Property(x => x.NextOffset).HasColumnName("next_offset");
            e.Property(x => x.TopicId).HasColumnName("topic_id");
            e.Property(x => x.UpdatedAt).HasColumnName("updated_at");
        });

        modelBuilder.Entity<UseCaseDeletion>(e =>
        {
            e.ToTable("use_case_deletion");
            e.HasKey(x => x.Id);
            e.Property(x => x.Id).HasColumnName("id").UseIdentityByDefaultColumn();
            e.Property(x => x.UseCaseId).HasColumnName("use_case_id");
            e.Property(x => x.Status).HasColumnName("status");
            e.Property(x => x.RequestedAt).HasColumnName("requested_at");
            e.Property(x => x.ClearedAt).HasColumnName("cleared_at");
            e.Property(x => x.DoneAt).HasColumnName("done_at");
            e.Property(x => x.Nodes).HasColumnName("nodes");
            e.Property(x => x.Relations).HasColumnName("relations");
            e.Property(x => x.Conflicts).HasColumnName("conflicts");
            e.Property(x => x.Batches).HasColumnName("batches");
            e.Property(x => x.RejectedBatches).HasColumnName("rejected_batches");
            e.Property(x => x.Tombstones).HasColumnName("tombstones");
            e.Property(x => x.TopicDeleted).HasColumnName("topic_deleted");
            e.Property(x => x.DecidedAt).HasColumnName("decided_at");
            e.Property(x => x.Cursor).HasColumnName("cursor");
            e.HasIndex(x => x.Status);
        });

        modelBuilder.Entity<SourceUseCase>(e =>
        {
            e.ToTable("source_use_case");
            e.HasKey(x => new { x.UseCaseId, x.Source });
            e.Property(x => x.UseCaseId).HasColumnName("use_case_id");
            e.Property(x => x.Source).HasColumnName("source");
        });

        modelBuilder.Entity<PublishedRight>(e =>
        {
            e.ToTable("published_right");
            e.HasKey(x => new { x.Classification, x.UseCaseId });
            e.Property(x => x.UseCaseId).HasColumnName("use_case_id");
            e.Property(x => x.Classification).HasColumnName("classification");
            e.Property(x => x.Properties).HasColumnName("properties");
            e.HasIndex(x => x.UseCaseId);
        });

        modelBuilder.Entity<RightsChange>(e =>
        {
            e.ToTable("rights_change");
            e.HasKey(x => x.Id);
            e.Property(x => x.Id).HasColumnName("id").UseIdentityByDefaultColumn();
            e.Property(x => x.Classification).HasColumnName("classification");
            e.Property(x => x.CreatedAt).HasColumnName("created_at");
        });

        modelBuilder.Entity<FanoutJob>(e =>
        {
            e.ToTable("fanout_job");
            e.HasKey(x => x.Id);
            e.Property(x => x.Id).HasColumnName("id").UseIdentityByDefaultColumn();
            e.Property(x => x.Stage).HasColumnName("stage");
            e.Property(x => x.CreatedAt).HasColumnName("created_at");
            e.Property(x => x.DoneAt).HasColumnName("done_at");
            e.Property(x => x.Tasks).HasColumnName("tasks");
            e.Property(x => x.Sent).HasColumnName("sent");
            e.HasIndex(x => x.Stage);
        });

        modelBuilder.Entity<FanoutTask>(e =>
        {
            e.ToTable("fanout_task");
            e.HasKey(x => new { x.JobId, x.Seq });
            e.Property(x => x.JobId).HasColumnName("job_id");
            e.Property(x => x.Seq).HasColumnName("seq");
            e.Property(x => x.UseCaseId).HasColumnName("use_case_id");
            e.Property(x => x.Classification).HasColumnName("classification");
            e.Property(x => x.Action).HasColumnName("action");
            e.Property(x => x.Properties).HasColumnName("properties");
            e.HasOne<FanoutJob>().WithMany().HasForeignKey(x => x.JobId).OnDelete(DeleteBehavior.Cascade);
        });
    }
}
