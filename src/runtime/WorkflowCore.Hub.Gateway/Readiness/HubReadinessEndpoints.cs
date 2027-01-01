using System.Text.Json;

namespace WorkflowCore.Hub.Gateway;

internal static class HubReadinessEndpoints
{
    internal static void MapReadiness(this RouteGroupBuilder routes)
    {
        routes.MapGet("/workers/events", async (
            HttpContext context, HubReadinessBroadcaster readiness) =>
        {
            var hubs = context.Request.Query["hub"].ToString()
                .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
                .Distinct(StringComparer.Ordinal).ToArray();
            if (hubs.Length is < 1 or > 32 ||
                hubs.Any(h => h.Length > 80 || h.Length == 0))
            {
                context.Response.StatusCode = StatusCodes.Status400BadRequest;
                return;
            }
            context.Response.ContentType = "text/event-stream";
            context.Response.Headers.CacheControl = "no-cache, no-transform";
            context.Response.Headers["X-Accel-Buffering"] = "no";
            await context.Response.StartAsync(context.RequestAborted);
            await foreach (var hub in readiness.Subscribe(hubs, context.RequestAborted))
            {
                var text = hub.Length == 0 ? ": keepalive\n\n" :
                    $"event: tasks.available\ndata: {JsonSerializer.Serialize(new { hubId = hub })}\n\n";
                await context.Response.WriteAsync(text, context.RequestAborted);
                await context.Response.Body.FlushAsync(context.RequestAborted);
            }
        });
    }
}
