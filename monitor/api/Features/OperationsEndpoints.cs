using System.Text.Json.Nodes;
using static WorkflowCore.Monitor.Api.HubMonitorClient;

namespace WorkflowCore.Monitor.Api;

internal static class OperationsEndpoints
{
    public static void MapOperationsEndpoint(this WebApplication app)
    {
        app.MapGet("/api/operations", (Delegate)Operations);
    }

    private static async Task<IResult> Operations(HttpContext ctx)
    {
        DisableCaching(ctx);
        if (!HubQueriesEnabled)
            return Results.Json(new
            {
                hubQueriesEnabled = false,
                observedAt = DateTimeOffset.UtcNow,
                processMetrics = await PrometheusMetrics.ReadAsync()
            });
        if (!HubConfigured) return ErrorResult("Hub connection is not configured on the monitor server", 503);
        var hub = ctx.Request.Query["hub"].FirstOrDefault() ?? "";
        var window = ctx.Request.Query["windowMinutes"].FirstOrDefault() ?? "60";
        if (hub.Length > 80 || !new[] { "60", "360", "1440" }.Contains(window))
            return ErrorResult("Invalid monitor filter", 400);
        try
        {
            var path = "operations?windowMinutes=" + window + (hub.Length > 0 ? "&hub=" + EscapeQueryValue(hub) : "");
            var response = await GetHubAsync(path, 15) as JsonObject ?? new JsonObject();
            response["processMetrics"] = System.Text.Json.JsonSerializer.SerializeToNode(await PrometheusMetrics.ReadAsync());
            return Results.Json(response);
        }
        catch (HttpRequestException ex) when (ex.StatusCode is not null)
        {
            var code = (int)ex.StatusCode.Value;
            return ErrorResult("Hub monitoring gateway returned HTTP " + code, code >= 500 ? 502 : code);
        }
        catch
        {
            return ErrorResult("Hub monitoring gateway is unavailable", 502);
        }
    }
}
