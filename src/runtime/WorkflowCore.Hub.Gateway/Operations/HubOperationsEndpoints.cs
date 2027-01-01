using WorkflowCore.Hub;

namespace WorkflowCore.Hub.Gateway;

internal static class HubOperationsEndpoints
{
    internal static void MapOperations(this RouteGroupBuilder routes)
    {
        routes.MapGet("/operations", async (string? hub, int? windowMinutes,
            HubOperationsStore operations, CancellationToken ct) =>
        {
            try { return Results.Ok(await operations.SnapshotAsync(hub, windowMinutes ?? 60, ct)); }
            catch (ArgumentException ex) { return Results.BadRequest(new { error = ex.Message }); }
        });
        routes.MapGet("/diagnostics", async (HubTaskStore store, CancellationToken ct) =>
            Results.Ok(await store.DiagnosticsAsync(ct)));
    }
}
