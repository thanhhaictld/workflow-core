using Microsoft.EntityFrameworkCore;
using WorkflowCore.Models;
using WorkflowCore.Persistence.EntityFramework.Models;
using WorkflowCore.Persistence.PostgreSQL;
using WorkflowCore.Scaling.PostgreSQL;

namespace WorkflowCore.Scaling.Api;

// Dev-only instance management uses the runtime workflow fence and an expected status to prevent stale operations.
internal static class WorkflowManagementEndpoints
{
    public static void MapWorkflowManagementEndpoints(this WebApplication app, string connectionString, bool managementWritesEnabled)
    {
        app.MapGet("/api/manage/capabilities", GetCapabilities);
        app.MapPost("/api/manage/workflows/{id:guid}/status", ChangeStatus);

        IResult GetCapabilities() => Results.Ok(new { writesEnabled = managementWritesEnabled });

        async Task<IResult> ChangeStatus(
            Guid id, ManagedStatusRequest request, DistributedWorkflowEngine engine,
            CancellationToken ct)
        {
            if (!managementWritesEnabled)
                return Results.Problem("Management writes disabled", statusCode: 403);

            await using var db = new PostgresContext(connectionString, "wfc");
            var current = await db.Set<PersistedWorkflow>().AsNoTracking()
                .Where(w => w.InstanceId == id).Select(w => (WorkflowStatus?)w.Status)
                .FirstOrDefaultAsync(ct);
            if (!current.HasValue) return Results.NotFound();

            var transition = (request.Action, current.Value) switch
            {
                ("Suspend", WorkflowStatus.Runnable) => WorkflowStatus.Suspended,
                ("Resume", WorkflowStatus.Suspended) => WorkflowStatus.Runnable,
                ("Terminate", WorkflowStatus.Runnable) => WorkflowStatus.Terminated,
                ("Terminate", WorkflowStatus.Suspended) => WorkflowStatus.Terminated,
                _ => (WorkflowStatus?)null
            };
            if (!transition.HasValue)
                return Results.Conflict(new { error = $"Cannot {request.Action} a {current.Value} workflow" });
            var applied = await engine.ChangeStatusAsync(id, transition.Value, ct,
                expectedCurrentStatus: current.Value);
            return applied ? Results.Ok(new { workflowId = id, status = transition.Value.ToString() })
                : Results.Conflict(new { error = "Workflow state changed or is currently leased. Refresh and retry." });
        }
    }
}

public sealed record ManagedStatusRequest(string Action);
