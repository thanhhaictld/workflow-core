using System.Globalization;
using System.Text.Json.Nodes;
using static WorkflowCore.Scaling.Api.HubMonitorClient;

namespace WorkflowCore.Scaling.Api;

internal static class PrometheusMetrics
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

    internal static async Task<object> ReadAsync()
    {
        var endpoint = Environment.GetEnvironmentVariable("WORKFLOW_PROMETHEUS_URL");
        if (string.IsNullOrWhiteSpace(endpoint))
            return new { available = false, scope = "global", values = new Dictionary<string, double?>() };
        var results = await Task.WhenAll(PromQueries.Select(async pair =>
        {
            try
            {
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(3));
                var json = JsonNode.Parse(await Client.GetStringAsync(endpoint.TrimEnd('/') + "/api/v1/query?query=" + EscapeQueryValue(pair.Value), timeout.Token));
                if (ReadText(json, "status") != "success")
                    return (pair.Key, value: (double?)null, success: false);
                var raw = json?["data"]?["result"]?.AsArray().FirstOrDefault()?["value"]?.AsArray().Skip(1).FirstOrDefault()?.GetValue<string>();
                return (pair.Key, value: double.TryParse(raw, NumberStyles.Float, CultureInfo.InvariantCulture, out var n) && double.IsFinite(n) ? (double?)n : null, success: true);
            }
            catch
            {
                return (pair.Key, value: (double?)null, success: false);
            }
        }));
        return new { available = results.Any(x => x.success), scope = "global", values = results.ToDictionary(x => x.Key, x => x.value) };
    }
}
