using static WorkflowCore.Monitor.Api.HubMonitorClient;

namespace WorkflowCore.Monitor.Api;

internal static class ReadinessEndpoints
{
    public static void MapReadinessEndpoints(this WebApplication app)
    {
        app.MapGet("/health/ready", GetReadiness);

        async Task<IResult> GetReadiness()
        {
            if (!HubConfigured)
                return ErrorResult("Workflow Hub connection is not configured on the monitor server", 503);
            try
            {
                await GetHubAsync("diagnostics", 5);
                return Results.Ok(new { status = "healthy", hub = "connected" });
            }
            catch { return ErrorResult("Workflow Hub is unavailable", 503); }
        }
    }
}
