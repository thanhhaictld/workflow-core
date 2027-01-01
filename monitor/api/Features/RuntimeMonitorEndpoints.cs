using Microsoft.EntityFrameworkCore;
using WorkflowCore.Interface;
using WorkflowCore.Models;
using WorkflowCore.Primitives;
using WorkflowCore.Persistence.EntityFramework.Models;
using WorkflowCore.Persistence.PostgreSQL;
using WorkflowCore.Scaling.PostgreSQL;
using WorkflowCore.Hub.Management;

namespace WorkflowCore.Scaling.Api;

// Read-only operational views require tenant-scoped authorization before exposure outside a trusted development network.
internal static class RuntimeMonitorEndpoints
{
    public static void MapRuntimeMonitorEndpoints(this WebApplication app, string connectionString)
    {
        app.MapGet("/api/monitor/overview", GetOverview);
        app.MapGet("/api/monitor/workflows", ListWorkflows);
        app.MapGet("/api/monitor/workflows/{id:guid}", GetWorkflowDetail);
        app.MapGet("/api/monitor/workflows/{id:guid}/topology", GetTopology);

        async Task<IResult> GetOverview(
            WorkflowMonitorReader monitor, CancellationToken ct) => Results.Ok(await monitor.OverviewAsync(ct));

        async Task<IResult> ListWorkflows(
            string? search, string? status, int? page, int? take,
            WorkflowMonitorReader monitor, CancellationToken ct)
        {
            var currentPage = page ?? 1;
            var pageSize = take ?? 25;
            if (currentPage < 1 || currentPage > 100000 || pageSize is < 1 or > 100 ||
                search?.Length > 200 ||
                (!string.IsNullOrWhiteSpace(status) && status != "All" &&
                 !Enum.TryParse<WorkflowStatus>(status, true, out _)))
                return Results.BadRequest(new { error = "Invalid search, status or pagination parameters" });
            return Results.Ok(await monitor.ListAsync(search, status, currentPage, pageSize, ct));
        }

        async Task<IResult> GetWorkflowDetail(
            Guid id, WorkflowMonitorReader monitor, CancellationToken ct)
        {
            // Messages may contain tokens or PII; the opt-in is for isolated diagnostics.
            var reveal = Environment.GetEnvironmentVariable("WFC_MONITOR_EXPOSE_ERROR_MESSAGES") == "true";
            var detail = await monitor.GetAsync(id, reveal, ct);
            return detail is null ? Results.NotFound() : Results.Ok(detail);
        }

        // Definition topology supplies fork and branch structure; span times and status remain journal-backed.
        // Join returns the Sequence container rather than creating a separate step.
        async Task<IResult> GetTopology(
            Guid id, IWorkflowRegistry registry, DefinitionCatalog catalog, CancellationToken ct)
        {
            await using var db = new PostgresContext(connectionString, "wfc");
            var instance = await db.Set<PersistedWorkflow>().AsNoTracking()
                .Where(w => w.InstanceId == id)
                .Select(w => new { w.WorkflowDefinitionId, w.Version })
                .FirstOrDefaultAsync(ct);
            if (instance is null) return Results.NotFound();
            if (string.IsNullOrWhiteSpace(instance.WorkflowDefinitionId))
                return Results.NotFound(new { error = "Definition missing from workflow instance" });
            // Prefer the immutable persisted snapshot: old trace diagrams keep working
            // even after the API no longer registers their executable code version.
            var snapshot = await catalog.GetAsync(instance.WorkflowDefinitionId, instance.Version, ct);
            if (snapshot is not null)
            {
                var metadataSteps = snapshot.Schema.Steps.Select(step => new
                {
                    id = step.Id,
                    name = step.Name,
                    kind = step.Kind,
                    children = step.Children,
                    nextStepIds = step.Outcomes.Select(outcome => outcome.TargetStepId).Distinct().ToArray()
                }).ToArray();
                return Results.Ok(new
                {
                    definitionId = snapshot.DefinitionId,
                    version = snapshot.Version,
                    steps = metadataSteps
                });
            }

            var definition = registry.GetDefinition(instance.WorkflowDefinitionId, instance.Version);
            if (definition is null)
                return Results.NotFound(new { error = "Definition version is not registered or archived" });
            var steps = definition.Steps.Select(step => new
            {
                id = step.Id,
                name = step.Name ?? step.BodyType.Name,
                kind = step.BodyType == typeof(Sequence) && step.Children.Count > 1 ? "parallel" : "step",
                children = (IReadOnlyList<int>)step.Children.ToArray(),
                nextStepIds = step.Outcomes.Select(outcome => outcome.NextStep).Distinct().ToArray()
            }).OrderBy(step => step.id).ToArray();
            return Results.Ok(new { definitionId = definition.Id, version = definition.Version, steps });
        }
    }
}
