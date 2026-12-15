using System;
using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace Gaeco.EventRouter.Api.Data.Migrations
{
    /// <inheritdoc />
    public partial class OntologyProjection : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.CreateTable(
                name: "ontology_checkpoint",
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
                    table.PrimaryKey("PK_ontology_checkpoint", x => new { x.topic, x.partition });
                });

            migrationBuilder.CreateTable(
                name: "ontology_class",
                columns: table => new
                {
                    ontology_id = table.Column<Guid>(type: "uuid", nullable: false),
                    uri = table.Column<string>(type: "text", nullable: false, collation: "C"),
                    label = table.Column<string>(type: "text", nullable: true)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_ontology_class", x => new { x.ontology_id, x.uri });
                });

            migrationBuilder.CreateTable(
                name: "ontology_ontology",
                columns: table => new
                {
                    ontology_id = table.Column<Guid>(type: "uuid", nullable: false),
                    name = table.Column<string>(type: "text", nullable: false),
                    updated_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false),
                    content_hash = table.Column<string>(type: "text", nullable: false),
                    generation = table.Column<long>(type: "bigint", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_ontology_ontology", x => x.ontology_id);
                });

            migrationBuilder.CreateTable(
                name: "ontology_ontology_rebuild",
                columns: table => new
                {
                    ontology_id = table.Column<Guid>(type: "uuid", nullable: false),
                    content_hash = table.Column<string>(type: "text", nullable: true)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_ontology_ontology_rebuild", x => x.ontology_id);
                });

            migrationBuilder.CreateTable(
                name: "ontology_predicate",
                columns: table => new
                {
                    ontology_id = table.Column<Guid>(type: "uuid", nullable: false),
                    uri = table.Column<string>(type: "text", nullable: false, collation: "C"),
                    label = table.Column<string>(type: "text", nullable: true)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_ontology_predicate", x => new { x.ontology_id, x.uri });
                });

            migrationBuilder.CreateTable(
                name: "ontology_relation_class",
                columns: table => new
                {
                    ontology_id = table.Column<Guid>(type: "uuid", nullable: false),
                    property_uri = table.Column<string>(type: "text", nullable: false, collation: "C"),
                    role = table.Column<string>(type: "character varying(1)", maxLength: 1, nullable: false),
                    class_uri = table.Column<string>(type: "text", nullable: false, collation: "C")
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_ontology_relation_class", x => new { x.ontology_id, x.property_uri, x.role, x.class_uri });
                });

            migrationBuilder.CreateTable(
                name: "ontology_subclass_of",
                columns: table => new
                {
                    ontology_id = table.Column<Guid>(type: "uuid", nullable: false),
                    class_uri = table.Column<string>(type: "text", nullable: false, collation: "C"),
                    parent_uri = table.Column<string>(type: "text", nullable: false, collation: "C")
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_ontology_subclass_of", x => new { x.ontology_id, x.class_uri, x.parent_uri });
                });

            migrationBuilder.CreateIndex(
                name: "IX_ontology_class_uri",
                table: "ontology_class",
                column: "uri");

            migrationBuilder.CreateIndex(
                name: "IX_ontology_relation_class_class_uri_role",
                table: "ontology_relation_class",
                columns: new[] { "class_uri", "role" });

            migrationBuilder.CreateIndex(
                name: "IX_ontology_subclass_of_class_uri",
                table: "ontology_subclass_of",
                column: "class_uri");
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.DropTable(
                name: "ontology_checkpoint");

            migrationBuilder.DropTable(
                name: "ontology_class");

            migrationBuilder.DropTable(
                name: "ontology_ontology");

            migrationBuilder.DropTable(
                name: "ontology_ontology_rebuild");

            migrationBuilder.DropTable(
                name: "ontology_predicate");

            migrationBuilder.DropTable(
                name: "ontology_relation_class");

            migrationBuilder.DropTable(
                name: "ontology_subclass_of");
        }
    }
}
