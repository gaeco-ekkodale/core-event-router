using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace Gaeco.EventRouter.Api.Data.Migrations
{
    /// <inheritdoc />
    public partial class BatchCompletionOrder : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.AddColumn<long>(
                name: "completed_seq",
                table: "batch",
                type: "bigint",
                nullable: true);

            migrationBuilder.CreateIndex(
                name: "IX_batch_completed_seq",
                table: "batch",
                column: "completed_seq");
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.DropIndex(
                name: "IX_batch_completed_seq",
                table: "batch");

            migrationBuilder.DropColumn(
                name: "completed_seq",
                table: "batch");
        }
    }
}
