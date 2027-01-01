using System.Net;
using System.Net.Http.Headers;
using System.Text.Json.Nodes;

namespace WorkflowCore.Scaling.Api;

internal static class HubMonitorClient
{
    private static readonly HttpClient Client = new();

    internal static bool HubQueriesEnabled => !new[] { "false", "0" }.Contains(Environment.GetEnvironmentVariable("WORKFLOW_HUB_QUERIES_ENABLED")?.Trim().ToLowerInvariant());
    internal static bool HubConfigured => !string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("WORKFLOW_HUB_URL")) && !string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("WORKFLOW_HUB_TOKEN"));
    internal static IResult ErrorResult(string message, int status) => Results.Json(new { error = message }, statusCode: status);
    internal static IResult QueriesDisabledResult() => ErrorResult("Hub monitor queries are disabled. Use Operations for Prometheus metrics.", 503);
    internal static string EscapeQueryValue(string value) => Uri.EscapeDataString(value);
    internal static async Task<JsonNode?> GetHubAsync(string path, int seconds = 12, bool allow404 = false)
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
    internal static void DisableCaching(HttpContext ctx) => ctx.Response.Headers.CacheControl = "no-store";
    internal static long ReadNumber(JsonNode? node, string key) => node?[key]?.GetValue<long>() ?? 0;
    internal static string? ReadText(JsonNode? node, string key) => node?[key]?.GetValue<string>();

}
