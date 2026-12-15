using System;
using System.Collections.Generic;
using Microsoft.EntityFrameworkCore.Migrations;
using Npgsql.EntityFrameworkCore.PostgreSQL.Metadata;

#nullable disable

namespace Gaeco.EventRouter.Api.Data.Migrations
{
    /// <inheritdoc />
    public partial class InitialCreate : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.CreateTable(
                name: "access_checkpoint",
                columns: table => new
                {
                    topic = table.Column<string>(type: "text", nullable: false, collation: "C"),
                    partition = table.Column<int>(type: "integer", nullable: false),
                    next_offset = table.Column<long>(type: "bigint", nullable: false),
                    topic_id = table.Column<string>(type: "text", nullable: true),
                    generation = table.Column<long>(type: "bigint", nullable: false),
                    rebuilding = table.Column<bool>(type: "boolean", nullable: false),
                    consumer_group = table.Column<string>(type: "text", nullable: false),
                    updated_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_access_checkpoint", x => new { x.topic, x.partition });
                });

            migrationBuilder.CreateTable(
                name: "access_classification_rights",
                columns: table => new
                {
                    use_case_id = table.Column<Guid>(type: "uuid", nullable: false),
                    user_group_id = table.Column<Guid>(type: "uuid", nullable: false),
                    classification_identifier = table.Column<string>(type: "text", nullable: false, collation: "C"),
                    properties = table.Column<string>(type: "jsonb", nullable: false),
                    updated_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false),
                    content_hash = table.Column<string>(type: "text", nullable: false),
                    generation = table.Column<long>(type: "bigint", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_access_classification_rights", x => new { x.use_case_id, x.user_group_id, x.classification_identifier });
                });

            migrationBuilder.CreateTable(
                name: "access_classification_rights_rebuild",
                columns: table => new
                {
                    use_case_id = table.Column<Guid>(type: "uuid", nullable: false),
                    user_group_id = table.Column<Guid>(type: "uuid", nullable: false),
                    classification_identifier = table.Column<string>(type: "text", nullable: false, collation: "C"),
                    content_hash = table.Column<string>(type: "text", nullable: true)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_access_classification_rights_rebuild", x => new { x.use_case_id, x.user_group_id, x.classification_identifier });
                });

            migrationBuilder.CreateTable(
                name: "access_user_group",
                columns: table => new
                {
                    user_group_id = table.Column<Guid>(type: "uuid", nullable: false),
                    name = table.Column<string>(type: "text", nullable: false),
                    path = table.Column<string>(type: "text", nullable: false, collation: "C"),
                    updated_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false),
                    content_hash = table.Column<string>(type: "text", nullable: false),
                    generation = table.Column<long>(type: "bigint", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_access_user_group", x => x.user_group_id);
                });

            migrationBuilder.CreateTable(
                name: "access_user_group_rebuild",
                columns: table => new
                {
                    user_group_id = table.Column<Guid>(type: "uuid", nullable: false),
                    content_hash = table.Column<string>(type: "text", nullable: true)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_access_user_group_rebuild", x => x.user_group_id);
                });

            migrationBuilder.CreateTable(
                name: "batch",
                columns: table => new
                {
                    module = table.Column<string>(type: "text", nullable: false),
                    batch_id = table.Column<string>(type: "text", nullable: false),
                    single = table.Column<bool>(type: "boolean", nullable: false),
                    source = table.Column<string>(type: "text", nullable: false),
                    use_case_id = table.Column<Guid>(type: "uuid", nullable: false),
                    actor = table.Column<string>(type: "text", nullable: true),
                    status = table.Column<string>(type: "text", nullable: false),
                    mode = table.Column<string>(type: "text", nullable: true),
                    staged = table.Column<long>(type: "bigint", nullable: false),
                    started_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false),
                    last_event_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: true),
                    closed_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: true),
                    nodes = table.Column<int>(type: "integer", nullable: false),
                    relations = table.Column<int>(type: "integer", nullable: false),
                    conflicts = table.Column<int>(type: "integer", nullable: false),
                    reasons = table.Column<string>(type: "text", nullable: false),
                    decided_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: true),
                    conflict_seed = table.Column<long>(type: "bigint", nullable: true),
                    use_cases = table.Column<List<Guid>>(type: "uuid[]", nullable: false, defaultValueSql: "'{}'")
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_batch", x => new { x.module, x.batch_id });
                });

            migrationBuilder.CreateTable(
                name: "batch_event",
                columns: table => new
                {
                    module = table.Column<string>(type: "text", nullable: false, collation: "C"),
                    batch_id = table.Column<string>(type: "text", nullable: false, collation: "C"),
                    event_id = table.Column<string>(type: "text", nullable: false, collation: "C"),
                    seq = table.Column<long>(type: "bigint", nullable: false)
                        .Annotation("Npgsql:ValueGenerationStrategy", NpgsqlValueGenerationStrategy.IdentityByDefaultColumn),
                    event_type = table.Column<string>(type: "text", nullable: false),
                    body = table.Column<string>(type: "text", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_batch_event", x => new { x.module, x.batch_id, x.event_id });
                });

            migrationBuilder.CreateTable(
                name: "conflict",
                columns: table => new
                {
                    id = table.Column<string>(type: "text", nullable: false),
                    seq = table.Column<long>(type: "bigint", nullable: false),
                    use_case_id = table.Column<Guid>(type: "uuid", nullable: false),
                    node_id = table.Column<string>(type: "text", nullable: false),
                    status = table.Column<string>(type: "text", nullable: false),
                    kind = table.Column<string>(type: "text", nullable: false, defaultValue: "value"),
                    caused_by = table.Column<string>(type: "text", nullable: true),
                    body = table.Column<string>(type: "text", nullable: false),
                    created_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_conflict", x => x.id);
                });

            migrationBuilder.CreateTable(
                name: "fanout_job",
                columns: table => new
                {
                    id = table.Column<long>(type: "bigint", nullable: false)
                        .Annotation("Npgsql:ValueGenerationStrategy", NpgsqlValueGenerationStrategy.IdentityByDefaultColumn),
                    stage = table.Column<string>(type: "text", nullable: false),
                    created_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false),
                    done_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: true),
                    tasks = table.Column<int>(type: "integer", nullable: false),
                    sent = table.Column<long>(type: "bigint", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_fanout_job", x => x.id);
                });

            migrationBuilder.CreateTable(
                name: "guideline_checkpoint",
                columns: table => new
                {
                    topic = table.Column<string>(type: "text", nullable: false, collation: "C"),
                    partition = table.Column<int>(type: "integer", nullable: false),
                    next_offset = table.Column<long>(type: "bigint", nullable: false),
                    topic_id = table.Column<string>(type: "text", nullable: true),
                    generation = table.Column<long>(type: "bigint", nullable: false),
                    rebuilding = table.Column<bool>(type: "boolean", nullable: false),
                    consumer_group = table.Column<string>(type: "text", nullable: false),
                    updated_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_guideline_checkpoint", x => new { x.topic, x.partition });
                });

            migrationBuilder.CreateTable(
                name: "guideline_classification",
                columns: table => new
                {
                    guideline_id = table.Column<Guid>(type: "uuid", nullable: false),
                    identifier = table.Column<string>(type: "text", nullable: false, collation: "C"),
                    id = table.Column<string>(type: "text", nullable: true),
                    name = table.Column<string>(type: "text", nullable: true),
                    description = table.Column<string>(type: "text", nullable: true),
                    definition = table.Column<string>(type: "text", nullable: true),
                    status = table.Column<string>(type: "text", nullable: true),
                    version = table.Column<string>(type: "text", nullable: true),
                    code = table.Column<string>(type: "text", nullable: true),
                    parent = table.Column<string>(type: "text", nullable: true),
                    children = table.Column<string>(type: "jsonb", nullable: true),
                    property_count = table.Column<int>(type: "integer", nullable: false),
                    updated_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false),
                    content_hash = table.Column<string>(type: "text", nullable: false),
                    generation = table.Column<long>(type: "bigint", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_guideline_classification", x => new { x.guideline_id, x.identifier });
                });

            migrationBuilder.CreateTable(
                name: "guideline_classification_property",
                columns: table => new
                {
                    guideline_id = table.Column<Guid>(type: "uuid", nullable: false),
                    classification_identifier = table.Column<string>(type: "text", nullable: false, collation: "C"),
                    position = table.Column<int>(type: "integer", nullable: false),
                    id = table.Column<string>(type: "text", nullable: true),
                    identifier = table.Column<string>(type: "text", nullable: true),
                    definition = table.Column<string>(type: "text", nullable: true),
                    status = table.Column<string>(type: "text", nullable: true),
                    version = table.Column<string>(type: "text", nullable: true),
                    is_required = table.Column<bool>(type: "boolean", nullable: false),
                    is_readonly = table.Column<bool>(type: "boolean", nullable: false),
                    sort_number = table.Column<int>(type: "integer", nullable: false),
                    default_value = table.Column<string>(type: "text", nullable: true),
                    reference = table.Column<string>(type: "text", nullable: true),
                    property_identifier = table.Column<string>(type: "text", nullable: true, collation: "C"),
                    property_set_identifier = table.Column<string>(type: "text", nullable: true, collation: "C"),
                    unkeyed_property = table.Column<string>(type: "jsonb", nullable: true),
                    unkeyed_property_set = table.Column<string>(type: "jsonb", nullable: true),
                    has_assignment = table.Column<bool>(type: "boolean", nullable: false),
                    assignment_id = table.Column<string>(type: "text", nullable: true),
                    assignment_kind = table.Column<string>(type: "text", nullable: true),
                    assignment_min = table.Column<string>(type: "text", nullable: true),
                    assignment_min_is_inclusive = table.Column<bool>(type: "boolean", nullable: false),
                    assignment_max = table.Column<string>(type: "text", nullable: true),
                    assignment_max_is_inclusive = table.Column<bool>(type: "boolean", nullable: false),
                    assignment_selected_enum_id = table.Column<string>(type: "text", nullable: true),
                    assignment_free_text_enabled = table.Column<bool>(type: "boolean", nullable: false),
                    has_assignment_parent = table.Column<bool>(type: "boolean", nullable: false),
                    assignment_parent_classification_identifier = table.Column<string>(type: "text", nullable: true),
                    assignment_parent_classification_property_id = table.Column<string>(type: "text", nullable: true)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_guideline_classification_property", x => new { x.guideline_id, x.classification_identifier, x.position });
                });

            migrationBuilder.CreateTable(
                name: "guideline_classification_rebuild",
                columns: table => new
                {
                    guideline_id = table.Column<Guid>(type: "uuid", nullable: false),
                    identifier = table.Column<string>(type: "text", nullable: false, collation: "C"),
                    content_hash = table.Column<string>(type: "text", nullable: true),
                    property_identifiers = table.Column<string[]>(type: "text[]", nullable: true)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_guideline_classification_rebuild", x => new { x.guideline_id, x.identifier });
                });

            migrationBuilder.CreateTable(
                name: "guideline_guideline",
                columns: table => new
                {
                    guideline_id = table.Column<Guid>(type: "uuid", nullable: false),
                    name = table.Column<string>(type: "text", nullable: false),
                    schema_version = table.Column<string>(type: "text", nullable: true),
                    guideline_element_id = table.Column<string>(type: "text", nullable: true),
                    guideline_identifier = table.Column<string>(type: "text", nullable: true),
                    guideline_name = table.Column<string>(type: "text", nullable: true),
                    guideline_description = table.Column<string>(type: "text", nullable: true),
                    guideline_definition = table.Column<string>(type: "text", nullable: true),
                    guideline_status = table.Column<string>(type: "text", nullable: true),
                    guideline_version = table.Column<string>(type: "text", nullable: true),
                    domain_id = table.Column<string>(type: "text", nullable: true),
                    domain_identifier = table.Column<string>(type: "text", nullable: true),
                    domain_name = table.Column<string>(type: "text", nullable: true),
                    domain_description = table.Column<string>(type: "text", nullable: true),
                    domain_definition = table.Column<string>(type: "text", nullable: true),
                    domain_status = table.Column<string>(type: "text", nullable: true),
                    domain_version = table.Column<string>(type: "text", nullable: true),
                    complex_data = table.Column<string>(type: "jsonb", nullable: true),
                    updated_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false),
                    publication_version = table.Column<long>(type: "bigint", nullable: false),
                    content_hash = table.Column<string>(type: "text", nullable: false),
                    generation = table.Column<long>(type: "bigint", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_guideline_guideline", x => x.guideline_id);
                });

            migrationBuilder.CreateTable(
                name: "guideline_guideline_rebuild",
                columns: table => new
                {
                    guideline_id = table.Column<Guid>(type: "uuid", nullable: false),
                    content_hash = table.Column<string>(type: "text", nullable: true),
                    name = table.Column<string>(type: "text", nullable: true)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_guideline_guideline_rebuild", x => x.guideline_id);
                });

            migrationBuilder.CreateTable(
                name: "guideline_property",
                columns: table => new
                {
                    guideline_id = table.Column<Guid>(type: "uuid", nullable: false),
                    identifier = table.Column<string>(type: "text", nullable: false, collation: "C"),
                    id = table.Column<string>(type: "text", nullable: true),
                    name = table.Column<string>(type: "text", nullable: true),
                    description = table.Column<string>(type: "text", nullable: true),
                    definition = table.Column<string>(type: "text", nullable: true),
                    status = table.Column<string>(type: "text", nullable: true),
                    version = table.Column<string>(type: "text", nullable: true),
                    kind = table.Column<string>(type: "text", nullable: false),
                    storage_type = table.Column<string>(type: "text", nullable: true),
                    unit_type = table.Column<string>(type: "text", nullable: true),
                    unit_abbreviation = table.Column<string>(type: "text", nullable: true),
                    code = table.Column<string>(type: "text", nullable: true),
                    min = table.Column<string>(type: "text", nullable: true),
                    min_is_inclusive = table.Column<bool>(type: "boolean", nullable: false),
                    max = table.Column<string>(type: "text", nullable: true),
                    max_is_inclusive = table.Column<bool>(type: "boolean", nullable: false),
                    enums = table.Column<string>(type: "jsonb", nullable: true),
                    item = table.Column<string>(type: "jsonb", nullable: true),
                    level = table.Column<int>(type: "integer", nullable: false),
                    referenced_only = table.Column<bool>(type: "boolean", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_guideline_property", x => new { x.guideline_id, x.identifier });
                });

            migrationBuilder.CreateTable(
                name: "guideline_property_references",
                columns: table => new
                {
                    guideline_id = table.Column<Guid>(type: "uuid", nullable: false),
                    identifier = table.Column<string>(type: "text", nullable: false, collation: "C"),
                    count = table.Column<int>(type: "integer", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_guideline_property_references", x => new { x.guideline_id, x.identifier });
                });

            migrationBuilder.CreateTable(
                name: "guideline_property_set",
                columns: table => new
                {
                    guideline_id = table.Column<Guid>(type: "uuid", nullable: false),
                    identifier = table.Column<string>(type: "text", nullable: false, collation: "C"),
                    id = table.Column<string>(type: "text", nullable: true),
                    name = table.Column<string>(type: "text", nullable: true),
                    description = table.Column<string>(type: "text", nullable: true),
                    definition = table.Column<string>(type: "text", nullable: true),
                    status = table.Column<string>(type: "text", nullable: true),
                    version = table.Column<string>(type: "text", nullable: true),
                    referenced_only = table.Column<bool>(type: "boolean", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_guideline_property_set", x => new { x.guideline_id, x.identifier });
                });

            migrationBuilder.CreateTable(
                name: "guideline_property_set_references",
                columns: table => new
                {
                    guideline_id = table.Column<Guid>(type: "uuid", nullable: false),
                    identifier = table.Column<string>(type: "text", nullable: false, collation: "C"),
                    count = table.Column<int>(type: "integer", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_guideline_property_set_references", x => new { x.guideline_id, x.identifier });
                });

            migrationBuilder.CreateTable(
                name: "inbox_checkpoint",
                columns: table => new
                {
                    topic = table.Column<string>(type: "text", nullable: false),
                    partition = table.Column<int>(type: "integer", nullable: false),
                    next_offset = table.Column<long>(type: "bigint", nullable: false),
                    topic_id = table.Column<string>(type: "text", nullable: true),
                    updated_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_inbox_checkpoint", x => new { x.topic, x.partition });
                });

            migrationBuilder.CreateTable(
                name: "node",
                columns: table => new
                {
                    id = table.Column<string>(type: "text", nullable: false),
                    classification = table.Column<string>(type: "text", nullable: false),
                    version = table.Column<long>(type: "bigint", nullable: false),
                    status = table.Column<string>(type: "text", nullable: false),
                    state = table.Column<string>(type: "text", nullable: false),
                    provenance = table.Column<List<string>>(type: "text[]", nullable: false),
                    updated_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_node", x => x.id);
                });

            migrationBuilder.CreateTable(
                name: "outbox",
                columns: table => new
                {
                    id = table.Column<long>(type: "bigint", nullable: false)
                        .Annotation("Npgsql:ValueGenerationStrategy", NpgsqlValueGenerationStrategy.IdentityByDefaultColumn),
                    batch = table.Column<Guid>(type: "uuid", nullable: false),
                    topic = table.Column<string>(type: "text", nullable: false),
                    key = table.Column<string>(type: "text", nullable: false),
                    value = table.Column<string>(type: "text", nullable: true),
                    is_state = table.Column<bool>(type: "boolean", nullable: false),
                    event_type = table.Column<string>(type: "text", nullable: false),
                    use_case_id = table.Column<Guid>(type: "uuid", nullable: false),
                    caused_by = table.Column<string>(type: "text", nullable: false),
                    origin = table.Column<string>(type: "text", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_outbox", x => x.id);
                });

            migrationBuilder.CreateTable(
                name: "published_right",
                columns: table => new
                {
                    use_case_id = table.Column<Guid>(type: "uuid", nullable: false),
                    classification = table.Column<string>(type: "text", nullable: false),
                    properties = table.Column<List<string>>(type: "text[]", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_published_right", x => new { x.classification, x.use_case_id });
                });

            migrationBuilder.CreateTable(
                name: "relation",
                columns: table => new
                {
                    subject_id = table.Column<string>(type: "text", nullable: false),
                    predicate = table.Column<string>(type: "text", nullable: false),
                    object_id = table.Column<string>(type: "text", nullable: false),
                    sources = table.Column<List<string>>(type: "text[]", nullable: false),
                    provenance = table.Column<List<string>>(type: "text[]", nullable: false),
                    version = table.Column<long>(type: "bigint", nullable: false),
                    updated_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_relation", x => new { x.subject_id, x.predicate, x.object_id });
                });

            migrationBuilder.CreateTable(
                name: "rights_change",
                columns: table => new
                {
                    id = table.Column<long>(type: "bigint", nullable: false)
                        .Annotation("Npgsql:ValueGenerationStrategy", NpgsqlValueGenerationStrategy.IdentityByDefaultColumn),
                    classification = table.Column<string>(type: "text", nullable: false),
                    created_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_rights_change", x => x.id);
                });

            migrationBuilder.CreateTable(
                name: "seen_event",
                columns: table => new
                {
                    module = table.Column<string>(type: "text", nullable: false),
                    event_id = table.Column<string>(type: "text", nullable: false),
                    seen_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_seen_event", x => new { x.module, x.event_id });
                });

            migrationBuilder.CreateTable(
                name: "source_use_case",
                columns: table => new
                {
                    use_case_id = table.Column<Guid>(type: "uuid", nullable: false),
                    source = table.Column<string>(type: "text", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_source_use_case", x => new { x.use_case_id, x.source });
                });

            migrationBuilder.CreateTable(
                name: "use_case_deletion",
                columns: table => new
                {
                    id = table.Column<long>(type: "bigint", nullable: false)
                        .Annotation("Npgsql:ValueGenerationStrategy", NpgsqlValueGenerationStrategy.IdentityByDefaultColumn),
                    use_case_id = table.Column<Guid>(type: "uuid", nullable: false),
                    status = table.Column<string>(type: "text", nullable: false),
                    requested_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false),
                    cleared_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: true),
                    done_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: true),
                    nodes = table.Column<int>(type: "integer", nullable: false),
                    relations = table.Column<int>(type: "integer", nullable: false),
                    conflicts = table.Column<int>(type: "integer", nullable: false),
                    batches = table.Column<int>(type: "integer", nullable: false),
                    rejected_batches = table.Column<int>(type: "integer", nullable: false),
                    tombstones = table.Column<int>(type: "integer", nullable: false),
                    topic_deleted = table.Column<bool>(type: "boolean", nullable: false),
                    decided_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: true),
                    cursor = table.Column<string>(type: "text", nullable: true)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_use_case_deletion", x => x.id);
                });

            migrationBuilder.CreateTable(
                name: "usecase_checkpoint",
                columns: table => new
                {
                    topic = table.Column<string>(type: "text", nullable: false, collation: "C"),
                    partition = table.Column<int>(type: "integer", nullable: false),
                    next_offset = table.Column<long>(type: "bigint", nullable: false),
                    topic_id = table.Column<string>(type: "text", nullable: true),
                    generation = table.Column<long>(type: "bigint", nullable: false),
                    rebuilding = table.Column<bool>(type: "boolean", nullable: false),
                    consumer_group = table.Column<string>(type: "text", nullable: false),
                    updated_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_usecase_checkpoint", x => new { x.topic, x.partition });
                });

            migrationBuilder.CreateTable(
                name: "usecase_use_case",
                columns: table => new
                {
                    use_case_id = table.Column<Guid>(type: "uuid", nullable: false),
                    name = table.Column<string>(type: "text", nullable: false),
                    description = table.Column<string>(type: "text", nullable: true),
                    updated_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false),
                    content_hash = table.Column<string>(type: "text", nullable: false),
                    generation = table.Column<long>(type: "bigint", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_usecase_use_case", x => x.use_case_id);
                });

            migrationBuilder.CreateTable(
                name: "usecase_use_case_rebuild",
                columns: table => new
                {
                    use_case_id = table.Column<Guid>(type: "uuid", nullable: false),
                    content_hash = table.Column<string>(type: "text", nullable: true)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_usecase_use_case_rebuild", x => x.use_case_id);
                });

            migrationBuilder.CreateTable(
                name: "fanout_task",
                columns: table => new
                {
                    job_id = table.Column<long>(type: "bigint", nullable: false),
                    seq = table.Column<int>(type: "integer", nullable: false),
                    use_case_id = table.Column<Guid>(type: "uuid", nullable: false),
                    classification = table.Column<string>(type: "text", nullable: false),
                    action = table.Column<string>(type: "text", nullable: false),
                    properties = table.Column<List<string>>(type: "text[]", nullable: true)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_fanout_task", x => new { x.job_id, x.seq });
                    table.ForeignKey(
                        name: "FK_fanout_task_fanout_job_job_id",
                        column: x => x.job_id,
                        principalTable: "fanout_job",
                        principalColumn: "id",
                        onDelete: ReferentialAction.Cascade);
                });

            migrationBuilder.CreateIndex(
                name: "IX_access_classification_rights_classification_identifier",
                table: "access_classification_rights",
                column: "classification_identifier");

            migrationBuilder.CreateIndex(
                name: "IX_access_user_group_path",
                table: "access_user_group",
                column: "path");

            migrationBuilder.CreateIndex(
                name: "IX_batch_started_at",
                table: "batch",
                column: "started_at");

            migrationBuilder.CreateIndex(
                name: "IX_batch_status",
                table: "batch",
                column: "status");

            migrationBuilder.CreateIndex(
                name: "IX_batch_event_module_batch_id_seq",
                table: "batch_event",
                columns: new[] { "module", "batch_id", "seq" });

            migrationBuilder.CreateIndex(
                name: "IX_conflict_caused_by",
                table: "conflict",
                column: "caused_by");

            migrationBuilder.CreateIndex(
                name: "IX_conflict_node_id",
                table: "conflict",
                column: "node_id");

            migrationBuilder.CreateIndex(
                name: "IX_conflict_use_case_id_status",
                table: "conflict",
                columns: new[] { "use_case_id", "status" });

            migrationBuilder.CreateIndex(
                name: "IX_fanout_job_stage",
                table: "fanout_job",
                column: "stage");

            migrationBuilder.CreateIndex(
                name: "IX_guideline_classification_identifier",
                table: "guideline_classification",
                column: "identifier");

            migrationBuilder.CreateIndex(
                name: "IX_node_classification_id",
                table: "node",
                columns: new[] { "classification", "id" });

            migrationBuilder.CreateIndex(
                name: "IX_node_provenance",
                table: "node",
                column: "provenance")
                .Annotation("Npgsql:IndexMethod", "gin");

            migrationBuilder.CreateIndex(
                name: "IX_outbox_batch",
                table: "outbox",
                column: "batch");

            migrationBuilder.CreateIndex(
                name: "IX_published_right_use_case_id",
                table: "published_right",
                column: "use_case_id");

            migrationBuilder.CreateIndex(
                name: "IX_relation_object_id",
                table: "relation",
                column: "object_id");

            migrationBuilder.CreateIndex(
                name: "IX_relation_provenance",
                table: "relation",
                column: "provenance")
                .Annotation("Npgsql:IndexMethod", "gin");

            migrationBuilder.CreateIndex(
                name: "IX_use_case_deletion_status",
                table: "use_case_deletion",
                column: "status");

            // Statistics for the planner from the start.
            migrationBuilder.Sql("ANALYZE;");
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.DropTable(
                name: "access_checkpoint");

            migrationBuilder.DropTable(
                name: "access_classification_rights");

            migrationBuilder.DropTable(
                name: "access_classification_rights_rebuild");

            migrationBuilder.DropTable(
                name: "access_user_group");

            migrationBuilder.DropTable(
                name: "access_user_group_rebuild");

            migrationBuilder.DropTable(
                name: "batch");

            migrationBuilder.DropTable(
                name: "batch_event");

            migrationBuilder.DropTable(
                name: "conflict");

            migrationBuilder.DropTable(
                name: "fanout_task");

            migrationBuilder.DropTable(
                name: "guideline_checkpoint");

            migrationBuilder.DropTable(
                name: "guideline_classification");

            migrationBuilder.DropTable(
                name: "guideline_classification_property");

            migrationBuilder.DropTable(
                name: "guideline_classification_rebuild");

            migrationBuilder.DropTable(
                name: "guideline_guideline");

            migrationBuilder.DropTable(
                name: "guideline_guideline_rebuild");

            migrationBuilder.DropTable(
                name: "guideline_property");

            migrationBuilder.DropTable(
                name: "guideline_property_references");

            migrationBuilder.DropTable(
                name: "guideline_property_set");

            migrationBuilder.DropTable(
                name: "guideline_property_set_references");

            migrationBuilder.DropTable(
                name: "inbox_checkpoint");

            migrationBuilder.DropTable(
                name: "node");

            migrationBuilder.DropTable(
                name: "outbox");

            migrationBuilder.DropTable(
                name: "published_right");

            migrationBuilder.DropTable(
                name: "relation");

            migrationBuilder.DropTable(
                name: "rights_change");

            migrationBuilder.DropTable(
                name: "seen_event");

            migrationBuilder.DropTable(
                name: "source_use_case");

            migrationBuilder.DropTable(
                name: "use_case_deletion");

            migrationBuilder.DropTable(
                name: "usecase_checkpoint");

            migrationBuilder.DropTable(
                name: "usecase_use_case");

            migrationBuilder.DropTable(
                name: "usecase_use_case_rebuild");

            migrationBuilder.DropTable(
                name: "fanout_job");
        }
    }
}
