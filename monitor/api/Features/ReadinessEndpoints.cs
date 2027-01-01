using WorkflowCore.Scaling.PostgreSQL;

namespace WorkflowCore.Scaling.Api;

internal static class ReadinessEndpoints
{
    public static void MapReadinessEndpoints(this WebApplication app)
    {
        app.MapGet("/health/ready", GetReadiness);

        async Task<IResult> GetReadiness(FencedWorkQueue queue, CancellationToken ct)
        {
            try
            {
                await using var command = queue.DataSource.CreateCommand("SELECT 1");
                await command.ExecuteScalarAsync(ct);
                return Results.Ok(new { status = "healthy" });
            }
            catch { return Results.StatusCode(503); }
        }
    }
}
