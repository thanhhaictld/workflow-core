using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using Microsoft.Extensions.FileProviders;

namespace WorkflowCore.Scaling.Api;

internal static class MonitorEndpoints
{
    private static readonly HttpClient Client = new();
    private static readonly Dictionary<string, string> PromQueries = new()
    {
        ["sseConnections"] = @"sum(workflow_hub_sse_connections)",
        ["hubClaimP95Seconds"] = @"histogram_quantile(0.95,sum by (le) (rate(workflow_hub_claim_duration_seconds_bucket[5m])))",
        ["workerExecutionP95Seconds"] = @"histogram_quantile(0.95,sum by (le) (rate(workflow_hub_worker_execution_duration_seconds_bucket[5m])))",
        ["httpP95Seconds"] = @"histogram_quantile(0.95,sum by (le) (rate(http_server_request_duration_seconds_bucket{service_name=""workflow-hub""}[5m])))",
        ["timerLagP95Seconds"] = @"histogram_quantile(0.95,sum by (le) (rate(workflow_hub_timer_fire_lag_seconds_bucket[5m])))",
        ["timerSchedulerErrors5m"] = @"sum(increase(workflow_hub_timer_scheduler_errors_total[5m]))",
        ["workerInflight"] = @"sum(workflow_hub_worker_inflight)",
        ["taskClaimsPerSecond"] = @"sum(rate(workflow_hub_tasks_claimed_total[5m]))",
        ["workflowCompletionsPerSecond"] = @"sum(rate(workflow_hub_workflows_completed_total[1m]))",
        ["workflowFailures5m"] = @"sum(increase(workflow_hub_workflows_failed_total[5m]))",
        ["postgresCpuPercent"] = @"100 * sum(rate(namedprocess_namegroup_cpu_seconds_total{job=""postgres-process"",groupname=""postgres""}[1m]))",
        ["postgresDatabaseBytes"] = @"sum(postgresql_db_size_bytes)",
        ["postgresDeadTaskRows"] = @"sum(postgresql_rows{postgresql_table_name=""wfc_scale.hub_task"",state=""dead""})",
        ["postgresCommitsPerSecond"] = @"sum(rate(postgresql_commits_total[1m]))",
        ["postgresRollbacksPerSecond"] = @"sum(rate(postgresql_rollbacks_total[1m]))",
        ["taskSeqRowsPerSecond"] = @"sum(rate(workflow_postgres_table_seq_rows_read_total{schemaname=""wfc_scale"",relname=""hub_task""}[1m]))",
        ["taskSeqScansPerSecond"] = @"sum(rate(workflow_postgres_table_seq_scans_total{schemaname=""wfc_scale"",relname=""hub_task""}[1m]))",
        ["taskIndexRowsPerSecond"] = @"sum(rate(workflow_postgres_table_index_rows_fetched_total{schemaname=""wfc_scale"",relname=""hub_task""}[1m]))",
        ["taskIndexScansPerSecond"] = @"sum(rate(workflow_postgres_table_index_scans_total{schemaname=""wfc_scale"",relname=""hub_task""}[1m]))",
        ["workflowSeqRowsPerSecond"] = @"sum(rate(workflow_postgres_table_seq_rows_read_total{schemaname=""wfc_scale"",relname=""hub_workflow""}[1m]))",
        ["workflowSeqScansPerSecond"] = @"sum(rate(workflow_postgres_table_seq_scans_total{schemaname=""wfc_scale"",relname=""hub_workflow""}[1m]))",
        ["workflowIndexRowsPerSecond"] = @"sum(rate(workflow_postgres_table_index_rows_fetched_total{schemaname=""wfc_scale"",relname=""hub_workflow""}[1m]))",
        ["workflowIndexScansPerSecond"] = @"sum(rate(workflow_postgres_table_index_scans_total{schemaname=""wfc_scale"",relname=""hub_workflow""}[1m]))",
    };

    public static void MapMonitorEndpoints(this WebApplication app)
    {
        app.Use(async (context, next) => {
            if (context.Request.Path.StartsWithSegments("/backend", out var rest))
                context.Request.Path = "/api" + rest;
            await next();
        });
        app.UseRouting();
        app.MapGet("/api/workflow-feed", (Delegate)Feed);
        app.MapGet("/api/hub-workflows/{id}", Workflow);
        app.MapGet("/api/hub-definitions", (Delegate)Definitions);
        app.MapGet("/api/hub-affinity", (Delegate)Affinity);
        app.MapGet("/api/hub-overview", (Delegate)Overview);
        app.MapGet("/api/operations", (Delegate)Operations);
    }

    public static void UseMonitorSpa(this WebApplication app)
    {
        var published = Path.Combine(app.Environment.ContentRootPath, "wwwroot");
        var local = Path.GetFullPath(Path.Combine(app.Environment.ContentRootPath, "..", "dist"));
        var root = File.Exists(Path.Combine(published, "index.html")) ? published : local;
        app.MapFallback("/api/{**path}", () => Results.NotFound());
        if (!Directory.Exists(root)) return;
        var files = new PhysicalFileProvider(root);
        app.UseStaticFiles(new StaticFileOptions { FileProvider = files });
        async Task SendSpa(HttpContext context)
        {
            context.Response.ContentType = "text/html; charset=utf-8";
            await context.Response.SendFileAsync(Path.Combine(root, "index.html"));
        }
        // Definition IDs may contain dots, which the default non-file fallback excludes.
        app.MapFallback("/definitions/hub/{hub}/{id}", SendSpa);
        app.MapFallback(SendSpa);
    }

    private static bool Enabled => !new[] { "false", "0" }.Contains(Environment.GetEnvironmentVariable("WORKFLOW_HUB_QUERIES_ENABLED")?.Trim().ToLowerInvariant());
    private static bool Configured => !string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("WORKFLOW_HUB_URL")) && !string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("WORKFLOW_HUB_TOKEN"));
    private static IResult Error(string message, int status) => Results.Json(new { error = message }, statusCode: status);
    private static IResult Disabled() => Error("Hub monitor queries are disabled. Use Operations for Prometheus metrics.", 503);
    private static string Q(string value) => Uri.EscapeDataString(value);
    private static async Task<JsonNode?> GetHub(string path, int seconds = 12, bool allow404 = false)
    {
        using var message = new HttpRequestMessage(HttpMethod.Get, Environment.GetEnvironmentVariable("WORKFLOW_HUB_URL")!.TrimEnd('/') + "/api/hub/" + path);
        message.Headers.Authorization = new AuthenticationHeaderValue("Bearer", Environment.GetEnvironmentVariable("WORKFLOW_HUB_TOKEN"));
        message.Headers.Accept.ParseAdd("application/json");
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(seconds));
        using var response = await Client.SendAsync(message, timeout.Token);
        if (allow404 && response.StatusCode == HttpStatusCode.NotFound) return null;
        response.EnsureSuccessStatusCode();
        return JsonNode.Parse(await response.Content.ReadAsStringAsync(timeout.Token));
    }
    private static void NoCache(HttpContext ctx) => ctx.Response.Headers.CacheControl = "no-store";
    private static long Number(JsonNode? node, string key) => node?[key]?.GetValue<long>() ?? 0;
    private static string? Text(JsonNode? node, string key) => node?[key]?.GetValue<string>();

    private static async Task<IResult> Feed(HttpContext ctx)
    {
        NoCache(ctx);
        if (!Enabled) return Disabled();
        var query = ctx.Request.Query;
        var hub = query["hub"].FirstOrDefault() ?? "all";
        var status = query["status"].FirstOrDefault() ?? "All";
        var search = (query["search"].FirstOrDefault() ?? "").Trim();
        if (!Regex.IsMatch(hub, "^[a-zA-Z0-9_.:-]{1,80}$") ||
            !int.TryParse(query["page"].FirstOrDefault() ?? "1", out var page) || page < 1 || page > 100 ||
            !int.TryParse(query["take"].FirstOrDefault() ?? "20", out var take) || take < 1 || take > 100 || search.Length > 200 ||
            !new[] { "All", "Runnable", "Ready", "Running", "Complete", "Suspended", "Failed", "Terminated" }.Contains(status))
            return Error("Invalid workflow list filters", 400);
        if (!Configured) return Error("Workflow Hub is not configured; Hub executions are omitted.", 503);
        try
        {
            var hubId = hub is "all" or "hub" ? null : hub;
            var hubsTask = GetHub("hubs");
            var statsTask = GetHub("workflow-overview" + (hubId is null ? "" : "?hub=" + Q(hubId)));
            await Task.WhenAll(hubsTask, statsTask);
            var stats = statsTask.Result;
            var filter = "&search=" + Q(search) + (hubId is null ? "" : "&hub=" + Q(hubId)) + (status == "All" ? "" : "&status=" + Q(status));
            var first = await GetHub("workflows?page=1&take=1" + filter);
            var total = Number(first, "total");
            var rows = new List<JsonNode>();
            var pages = (int)Math.Ceiling(Math.Min(page * take, total) / 100.0);
            for (var p = 1; p <= pages; p++)
            {
                var result = await GetHub($"workflows?page={p}&take=100" + filter);
                foreach (var item in result?["items"]?.AsArray() ?? new JsonArray())
                {
                    if (item is null) continue;
                    rows.Add(new JsonObject { ["id"] = Text(item,"id"), ["definitionId"] = Text(item,"definitionId"), ["version"] = Number(item,"version"), ["reference"] = item["runId"]?.DeepClone(), ["description"] = null, ["status"] = Text(item,"state"), ["createdAt"] = item["createdAt"]?.DeepClone(), ["completedAt"] = item["completedAt"]?.DeepClone(), ["errorCount"] = Text(item,"state") == "Failed" ? 1 : 0, ["source"] = "hub", ["hubId"] = Text(item,"hubId") });
                }
            }
            return Results.Json(new { items = rows.OrderByDescending(x => Text(x,"createdAt"), StringComparer.Ordinal).ThenBy(x => Text(x,"id"), StringComparer.Ordinal).Skip((page-1)*take).Take(take), total, page, take, overview = new { total = Number(stats,"total"), running = Number(stats,"running") + Number(stats,"ready"), completed = Number(stats,"completed"), suspended = Number(stats,"suspended"), terminated = Number(stats,"terminated"), withErrors = Number(stats,"failed"), created24h = Number(stats,"created24h"), completed24h = Number(stats,"completed24h"), asOf = DateTimeOffset.UtcNow }, hubs = hubsTask.Result, warnings = Array.Empty<string>() });
        }
        catch { return Error("Workflow Hub is unavailable; Hub executions are omitted.", 503); }
    }

    private static async Task<IResult> Workflow(HttpContext ctx, string id)
    {
        NoCache(ctx);
        if (!Enabled) return Disabled();
        if (!Guid.TryParseExact(id, "D", out _)) return Error("Invalid workflow ID", 400);
        if (!Configured) return Error("Workflow Hub is not configured", 503);
        try
        {
            var workflow = await GetHub("workflows/" + id, allow404: true);
            if (workflow is null) return Error("Workflow not found", 404);
            var history = GetHub("workflows/" + id + "/history", allow404: true);
            var trace = GetHub("workflows/" + id + "/trace", allow404: true);
            var definitions = GetHub("definitions", allow404: true);
            var native = Text(workflow,"executionMode") == "native" ? GetHub("workflows/" + id + "/native-runtime", allow404: true) : Task.FromResult<JsonNode?>(null);
            await Task.WhenAll(history, trace, definitions, native);
            var definition = (definitions.Result as JsonArray)?.FirstOrDefault(x => Text(x,"hubId") == Text(workflow,"hubId") && Text(x,"definitionId") == Text(workflow,"definitionId") && Number(x,"version") == Number(workflow,"version"));
            return Results.Json(new { workflow, history = history.Result ?? new JsonArray(), trace = trace.Result ?? new JsonArray(), definition, nativeRuntime = native.Result });
        }
        catch { return Error("Could not retrieve Hub workflow and its history", 502); }
    }
    private static async Task<IResult> Definitions(HttpContext ctx)
    {
        NoCache(ctx); if (!Enabled) return Disabled(); if (!Configured) return Error("Workflow Hub connection is not configured", 503);
        try { var data = await GetHub("definitions"); return data is JsonArray ? Results.Json(data) : Error("Invalid Hub definition catalog", 502); }
        catch { return Error("Could not retrieve Hub workflow definitions", 502); }
    }
    private static async Task<IResult> Affinity(HttpContext ctx)
    {
        NoCache(ctx); if (!Enabled) return Disabled(); if (!Configured) return Error("Hub connection is not configured", 503);
        try { var data = await GetHub("workers/affinity-diagnostics", 8, true); return data is null ? Error("Affinity diagnostics unavailable", 404) : Results.Json(data); }
        catch { return Error("Affinity diagnostics unavailable", 502); }
    }
    private static async Task<IResult> Overview(HttpContext ctx)
    {
        NoCache(ctx); if (!Enabled) return Disabled(); if (!Configured) return Error("Hub connection is not configured in the monitor server", 503);
        try { var diagnostics = GetHub("diagnostics", 8); var runs = GetHub("runs?take=20", 8); await Task.WhenAll(diagnostics, runs); return Results.Json(new { diagnostics = diagnostics.Result, runs = runs.Result, observedAt = DateTimeOffset.UtcNow }); }
        catch { return Error("Hub gateway unavailable. Check the Hub and monitor container logs.", 502); }
    }
    private static async Task<object> Metrics()
    {
        var endpoint = Environment.GetEnvironmentVariable("WORKFLOW_PROMETHEUS_URL");
        if (string.IsNullOrWhiteSpace(endpoint)) return new { available = false, scope = "global", values = new Dictionary<string, double?>() };
        var results = await Task.WhenAll(PromQueries.Select(async pair => {
            try {
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(3));
                var json = JsonNode.Parse(await Client.GetStringAsync(endpoint.TrimEnd('/') + "/api/v1/query?query=" + Q(pair.Value), timeout.Token));
                if (Text(json,"status") != "success") return (pair.Key, value: (double?)null, success: false);
                var raw = json?["data"]?["result"]?.AsArray().FirstOrDefault()?["value"]?.AsArray().Skip(1).FirstOrDefault()?.GetValue<string>();
                return (pair.Key, value: double.TryParse(raw, NumberStyles.Float, CultureInfo.InvariantCulture, out var n) && double.IsFinite(n) ? (double?)n : null, success: true);
            } catch { return (pair.Key, value: (double?)null, success: false); }
        }));
        return new { available = results.Any(x => x.success), scope = "global", values = results.ToDictionary(x => x.Key, x => x.value) };
    }
    private static async Task<IResult> Operations(HttpContext ctx)
    {
        NoCache(ctx);
        if (!Enabled) return Results.Json(new { hubQueriesEnabled = false, observedAt = DateTimeOffset.UtcNow, processMetrics = await Metrics() });
        if (!Configured) return Error("Hub connection is not configured on the monitor server", 503);
        var hub = ctx.Request.Query["hub"].FirstOrDefault() ?? "";
        var window = ctx.Request.Query["windowMinutes"].FirstOrDefault() ?? "60";
        if (hub.Length > 80 || !new[] { "60", "360", "1440" }.Contains(window)) return Error("Invalid monitor filter", 400);
        try {
            var response = await GetHub("operations?windowMinutes=" + window + (hub.Length > 0 ? "&hub=" + Q(hub) : ""), 15) as JsonObject ?? new JsonObject();
            response["processMetrics"] = System.Text.Json.JsonSerializer.SerializeToNode(await Metrics());
            return Results.Json(response);
        } catch (HttpRequestException ex) when (ex.StatusCode is not null) { var code = (int)ex.StatusCode.Value; return Error("Hub monitoring gateway returned HTTP " + code, code >= 500 ? 502 : code); }
        catch { return Error("Hub monitoring gateway is unavailable", 502); }
    }
}
