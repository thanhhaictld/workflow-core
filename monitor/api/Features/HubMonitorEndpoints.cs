using static WorkflowCore.Scaling.Api.HubMonitorClient;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;

namespace WorkflowCore.Scaling.Api;

internal static class HubMonitorEndpoints
{
    public static void MapMonitorEndpoints(this WebApplication app)
    {
        app.MapGet("/api/workflow-feed", (Delegate)Feed);
        app.MapGet("/api/hub-workflows/{id}", Workflow);
        app.MapGet("/api/hub-definitions", (Delegate)Definitions);
        app.MapGet("/api/hub-affinity", (Delegate)Affinity);
        app.MapGet("/api/hub-overview", (Delegate)Overview);
        app.MapOperationsEndpoint();
    }

    private static async Task<IResult> Feed(HttpContext ctx)
    {
        DisableCaching(ctx);
        if (!HubQueriesEnabled) return QueriesDisabledResult();
        var query = ctx.Request.Query;
        var hub = query["hub"].FirstOrDefault() ?? "all";
        var status = query["status"].FirstOrDefault() ?? "All";
        var search = (query["search"].FirstOrDefault() ?? "").Trim();
        if (!Regex.IsMatch(hub, "^[a-zA-Z0-9_.:-]{1,80}$") ||
            !int.TryParse(query["page"].FirstOrDefault() ?? "1", out var page) || page < 1 || page > 100 ||
            !int.TryParse(query["take"].FirstOrDefault() ?? "20", out var take) || take < 1 || take > 100 || search.Length > 200 ||
            !new[] { "All", "Runnable", "Ready", "Running", "Complete", "Suspended", "Failed", "Terminated" }.Contains(status))
            return ErrorResult("Invalid workflow list filters", 400);
        if (!HubConfigured) return ErrorResult("Workflow Hub is not configured; Hub executions are omitted.", 503);
        try
        {
            var hubId = hub is "all" or "hub" ? null : hub;
            var hubsTask = GetHubAsync("hubs");
            var statsTask = GetHubAsync("workflow-overview" + (hubId is null ? "" : "?hub=" + EscapeQueryValue(hubId)));
            await Task.WhenAll(hubsTask, statsTask);
            var stats = statsTask.Result;
            var filter = "&search=" + EscapeQueryValue(search) + (hubId is null ? "" : "&hub=" + EscapeQueryValue(hubId)) + (status == "All" ? "" : "&status=" + EscapeQueryValue(status));
            var first = await GetHubAsync("workflows?page=1&take=1" + filter);
            var total = ReadNumber(first, "total");
            var rows = new List<JsonNode>();
            var pages = (int)Math.Ceiling(Math.Min(page * take, total) / 100.0);
            for (var p = 1; p <= pages; p++)
            {
                var result = await GetHubAsync($"workflows?page={p}&take=100" + filter);
                foreach (var item in result?["items"]?.AsArray() ?? new JsonArray())
                {
                    if (item is null) continue;
                    rows.Add(new JsonObject
                    {
                        ["id"] = ReadText(item, "id"),
                        ["definitionId"] = ReadText(item, "definitionId"),
                        ["version"] = ReadNumber(item, "version"),
                        ["reference"] = item["runId"]?.DeepClone(),
                        ["description"] = null,
                        ["status"] = ReadText(item, "state"),
                        ["createdAt"] = item["createdAt"]?.DeepClone(),
                        ["completedAt"] = item["completedAt"]?.DeepClone(),
                        ["errorCount"] = ReadText(item, "state") == "Failed" ? 1 : 0,
                        ["source"] = "hub",
                        ["hubId"] = ReadText(item, "hubId")
                    });
                }
            }
            return Results.Json(new
            {
                items = rows.OrderByDescending(x => ReadText(x, "createdAt"), StringComparer.Ordinal)
                    .ThenBy(x => ReadText(x, "id"), StringComparer.Ordinal)
                    .Skip((page - 1) * take).Take(take),
                total,
                page,
                take,
                overview = new
                {
                    total = ReadNumber(stats, "total"),
                    running = ReadNumber(stats, "running") + ReadNumber(stats, "ready"),
                    completed = ReadNumber(stats, "completed"),
                    suspended = ReadNumber(stats, "suspended"),
                    terminated = ReadNumber(stats, "terminated"),
                    withErrors = ReadNumber(stats, "failed"),
                    created24h = ReadNumber(stats, "created24h"),
                    completed24h = ReadNumber(stats, "completed24h"),
                    asOf = DateTimeOffset.UtcNow
                },
                hubs = hubsTask.Result,
                warnings = Array.Empty<string>()
            });
        }
        catch
        {
            return ErrorResult("Workflow Hub is unavailable; Hub executions are omitted.", 503);
        }
    }

    private static async Task<IResult> Workflow(HttpContext ctx, string id)
    {
        DisableCaching(ctx);
        if (!HubQueriesEnabled) return QueriesDisabledResult();
        if (!Guid.TryParseExact(id, "D", out _)) return ErrorResult("Invalid workflow ID", 400);
        if (!HubConfigured) return ErrorResult("Workflow Hub is not configured", 503);
        try
        {
            var workflow = await GetHubAsync("workflows/" + id, allow404: true);
            if (workflow is null) return ErrorResult("Workflow not found", 404);
            var history = GetHubAsync("workflows/" + id + "/history", allow404: true);
            var trace = GetHubAsync("workflows/" + id + "/trace", allow404: true);
            var definitions = GetHubAsync("definitions", allow404: true);
            var native = ReadText(workflow, "executionMode") == "native"
                ? GetHubAsync("workflows/" + id + "/native-runtime", allow404: true)
                : Task.FromResult<JsonNode?>(null);
            await Task.WhenAll(history, trace, definitions, native);
            var definition = (definitions.Result as JsonArray)?.FirstOrDefault(x =>
                ReadText(x, "hubId") == ReadText(workflow, "hubId") &&
                ReadText(x, "definitionId") == ReadText(workflow, "definitionId") &&
                ReadNumber(x, "version") == ReadNumber(workflow, "version"));
            return Results.Json(new { workflow, history = history.Result ?? new JsonArray(), trace = trace.Result ?? new JsonArray(), definition, nativeRuntime = native.Result });
        }
        catch
        {
            return ErrorResult("Could not retrieve Hub workflow and its history", 502);
        }
    }

    private static async Task<IResult> Definitions(HttpContext ctx)
    {
        DisableCaching(ctx);
        if (!HubQueriesEnabled) return QueriesDisabledResult();
        if (!HubConfigured) return ErrorResult("Workflow Hub connection is not configured", 503);
        try
        {
            var data = await GetHubAsync("definitions");
            return data is JsonArray ? Results.Json(data) : ErrorResult("Invalid Hub definition catalog", 502);
        }
        catch
        {
            return ErrorResult("Could not retrieve Hub workflow definitions", 502);
        }
    }

    private static async Task<IResult> Affinity(HttpContext ctx)
    {
        DisableCaching(ctx);
        if (!HubQueriesEnabled) return QueriesDisabledResult();
        if (!HubConfigured) return ErrorResult("Hub connection is not configured", 503);
        try
        {
            var data = await GetHubAsync("workers/affinity-diagnostics", 8, true);
            return data is null ? ErrorResult("Affinity diagnostics unavailable", 404) : Results.Json(data);
        }
        catch
        {
            return ErrorResult("Affinity diagnostics unavailable", 502);
        }
    }

    private static async Task<IResult> Overview(HttpContext ctx)
    {
        DisableCaching(ctx);
        if (!HubQueriesEnabled) return QueriesDisabledResult();
        if (!HubConfigured) return ErrorResult("Hub connection is not configured in the monitor server", 503);
        try
        {
            var diagnostics = GetHubAsync("diagnostics", 8);
            var runs = GetHubAsync("runs?take=20", 8);
            await Task.WhenAll(diagnostics, runs);
            return Results.Json(new { diagnostics = diagnostics.Result, runs = runs.Result, observedAt = DateTimeOffset.UtcNow });
        }
        catch
        {
            return ErrorResult("Hub gateway unavailable. Check the Hub and monitor container logs.", 502);
        }
    }

}
