using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace Gaeco.EventRouter.Api.Data.Migrations
{
    /// <inheritdoc />
    public partial class RetentionIndexes : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.CreateIndex(
                name: "IX_seen_event_seen_at",
                table: "seen_event",
                column: "seen_at");

            migrationBuilder.CreateIndex(
                name: "IX_batch_closed_at_forgettable",
                table: "batch",
                column: "closed_at",
                filter: "status IN ('applied', 'rejected') AND (single OR coalesce(cardinality(use_cases), 0) = 0)");
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.DropIndex(
                name: "IX_seen_event_seen_at",
                table: "seen_event");

            migrationBuilder.DropIndex(
                name: "IX_batch_closed_at_forgettable",
                table: "batch");
        }
    }
}
