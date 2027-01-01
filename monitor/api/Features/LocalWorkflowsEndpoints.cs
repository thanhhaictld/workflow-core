using Microsoft.EntityFrameworkCore;
using WorkflowCore.Persistence.EntityFramework.Models;
using WorkflowCore.Persistence.PostgreSQL;
using WorkflowCore.Scaling.PostgreSQL;
using WorkflowCore.Scaling.Samples;

namespace WorkflowCore.Scaling.Api;

// Development API only: workflow history requires authentication and per-tenant authorization in a real SaaS application.
internal static class LocalWorkflowsEndpoints
{
    public static void MapLocalWorkflowsEndpoints(this WebApplication app, string connectionString)
    {
        app.MapPost("/api/workflows", StartWorkflow);
        app.MapGet("/api/workflows/{id:guid}", GetWorkflow);
        app.MapGet("/api/workflows/{id:guid}/history", GetHistory);

        async Task<IResult> StartWorkflow(
            StartRequest request, HttpContext http, DistributedWorkflowEngine engine,
            CancellationToken ct)
        {
            if (string.IsNullOrWhiteSpace(request.TenantId))
                return Results.BadRequest("tenantId is required");
            var idempotencyKey = http.Request.Headers["Idempotency-Key"].FirstOrDefault();
            var id = await engine.StartAsync("benchmark", new BenchmarkProvisionState
            {
                TenantId = request.TenantId
            }, reference: request.TenantId, idempotencyKey: idempotencyKey, ct: ct);
            return Results.Accepted($"/api/workflows/{id}", new { workflowId = id });
        }

        async Task<IResult> GetWorkflow(Guid id, CancellationToken ct)
        {
            await using var db = new PostgresContext(connectionString, "wfc");
            var row = await db.Set<PersistedWorkflow>().AsNoTracking()
                .Where(w => w.InstanceId == id)
                .Select(w => new { w.InstanceId, w.WorkflowDefinitionId, w.Status, w.NextExecution })
                .FirstOrDefaultAsync(ct);
            return row is null ? Results.NotFound() : Results.Ok(row);
        }

        async Task<IResult> GetHistory(
            Guid id, long? after, int? take, ExecutionHistoryStore history, CancellationToken ct)
        {
            if (after < 0 || take is < 1 or > 1000)
                return Results.BadRequest("after must be nonnegative; take must be 1..1000");
            await using var db = new PostgresContext(connectionString, "wfc");
            var exists = await db.Set<PersistedWorkflow>().AsNoTracking()
                .AnyAsync(w => w.InstanceId == id, ct);
            if (!exists) return Results.NotFound();

            var entries = await history.ReadAsync(id, after ?? 0, take ?? 100, ct);
            return Results.Ok(new
            {
                items = entries,
                nextAfter = entries.Count == 0 ? after ?? 0 : entries[^1].HistoryId
            });
        }
    }
}

public sealed record StartRequest(string TenantId);
