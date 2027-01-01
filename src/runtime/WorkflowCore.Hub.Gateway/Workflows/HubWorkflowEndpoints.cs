using WorkflowCore.Hub;

namespace WorkflowCore.Hub.Gateway;

internal static class HubWorkflowEndpoints
{
    internal static void MapWorkflows(this RouteGroupBuilder routes)
    {
        routes.MapPost("/workflows", async (
            HubWorkflowStartRequest request, HubWorkflowStore workflows,
            HubRemoteWorkflowStore remote, HubDefinitionStore registry,
            HubReadinessBroadcaster readiness, CancellationToken ct) =>
        {
            try
            {
                var def=await registry.GetAsync(request.HubId,request.DefinitionId,request.Version,ct);
                var id = def is null ? await workflows.StartAsync(request, ct)
                    : await remote.StartAsync(request,ct);
                readiness.PublishFallback(request.HubId);
                return Results.Accepted($"/api/hub/workflows/{id}", new { workflowId = id });
            }
            catch (KeyNotFoundException)
            {
                return Results.NotFound(new { error = "Unknown code-first Hub workflow" });
            }
            catch (ArgumentException ex)
            {
                return Results.BadRequest(new { error = ex.Message });
            }
            catch (InvalidOperationException ex)
            {
                return Results.Conflict(new { error = ex.Message });
            }
        });

        routes.MapGet("/workflows/{id:guid}/native-runtime", async (Guid id,
            HubNativeWorkflowStore native, CancellationToken ct) =>
        {
            var runtime = await native.GetRuntimeAsync(id,ct);
            return runtime is null ? Results.NotFound() : Results.Ok(runtime);
        });
        routes.MapPost("/workflows/{id:guid}/native-commits", CommitNativeAsync);
        routes.MapPost("/hubs/{hub}/events", async (string hub, HubNativeEvent request,
            HubNativeWorkflowStore native, HubReadinessBroadcaster readiness, CancellationToken ct) =>
        {
            try { await native.PublishEventAsync(hub,request,ct); readiness.PublishFallback(hub); return Results.NoContent(); }
            catch(ArgumentException ex){return Results.BadRequest(new{error=ex.Message});}
            catch(InvalidOperationException ex){return Results.Conflict(new{error=ex.Message});}
        });
        routes.MapPost("/workflows/{id:guid}/status", async (Guid id, HubNativeStatusChange request,
            HubNativeWorkflowStore native, HubReadinessBroadcaster readiness, CancellationToken ct) =>
        {
            try
            {
                if(!await native.ChangeStatusAsync(id,request,ct))return Results.Conflict();
                var runtime=await native.GetRuntimeAsync(id,ct);
                if(runtime is not null)readiness.PublishFallback(runtime.HubId);
                return Results.NoContent();
            }
            catch(ArgumentException ex){return Results.BadRequest(new{error=ex.Message});}
            catch(InvalidOperationException ex){return Results.Conflict(new{error=ex.Message});}
        });
        routes.MapGet("/workflows/{id:guid}/runtime", async (Guid id,
            HubRemoteWorkflowStore remote, CancellationToken ct) =>
        {
            var runtime=await remote.GetRuntimeAsync(id,ct);
            return runtime is null?Results.NotFound():Results.Ok(runtime);
        });
        routes.MapPost("/workflows/{id:guid}/transitions", async (Guid id,
            HubTransitionRequest request, HubRemoteWorkflowStore remote,
            HubReadinessBroadcaster readiness, HubCandidateAcquisition candidate, CancellationToken ct) =>
        {
            try
            {
                var result=await remote.CommitAsync(id,request,ct);
                if(result is null)return Results.Conflict(new{error="Stale task lease or workflow revision"});
                candidate.ReleaseCompletedLease(request.TaskId,request.Epoch);
                var runtime=await remote.GetRuntimeAsync(id,ct);
                if(runtime is not null)readiness.PublishFallback(runtime.HubId);
                return Results.Ok(result);
            }
            catch(ArgumentException ex){return Results.BadRequest(new{error=ex.Message});}
            catch(KeyNotFoundException ex){return Results.NotFound(new{error=ex.Message});}
            catch(InvalidOperationException ex){return Results.Conflict(new{error=ex.Message});}
        });

        routes.MapGet("/workflows", async (string? hub, string? search,
            string? status, int? page, int? take,
            HubWorkflowStore workflows, CancellationToken ct) =>
        {
            try
            {
                return Results.Ok(await workflows.ListAsync(
                    hub, search, status, page ?? 1, take ?? 20, ct));
            }
            catch (ArgumentException ex)
            {
                return Results.BadRequest(new { error = ex.Message });
            }
        });

        routes.MapGet("/workflow-overview", async (string? hub,
            HubWorkflowStore workflows, CancellationToken ct) =>
        {
            if (hub?.Length > 80)
                return Results.BadRequest(new { error = "Invalid hub" });
            return Results.Ok(await workflows.OverviewAsync(hub, ct));
        });

        routes.MapGet("/hubs", async (HubWorkflowStore workflows,
            HubWorkflowRegistry registry, CancellationToken ct) =>
        {
            var persisted = await workflows.HubIdsAsync(ct);
            return Results.Ok(persisted
                .Concat(registry.Describe().Select(x => x.HubId))
                .Distinct(StringComparer.Ordinal).OrderBy(x => x).ToArray());
        });

        routes.MapGet("/workflows/{id:guid}", async (Guid id,
            HubWorkflowStore workflows, CancellationToken ct) =>
        {
            var workflow = await workflows.GetAsync(id, ct);
            return workflow is null ? Results.NotFound() : Results.Ok(workflow);
        });
        routes.MapGet("/workflows/{id:guid}/history", async (Guid id,
            HubWorkflowStore workflows, CancellationToken ct) =>
            Results.Ok(await workflows.HistoryAsync(id, ct)));
        routes.MapGet("/workflows/{id:guid}/trace", async (Guid id,
            HubWorkflowStore workflows, CancellationToken ct) =>
        {
            if (await workflows.GetAsync(id, ct) is null) return Results.NotFound();
            return Results.Ok(await workflows.TraceAsync(id, ct));
        });

        routes.MapGet("/runs", async (int? take,
            HubWorkflowStore workflows, CancellationToken ct) =>
        {
            if (take is < 1 or > 100)
                return Results.BadRequest(new { error = "take must be 1..100" });
            return Results.Ok(await workflows.RecentRunsAsync(take ?? 20, ct));
        });

        routes.MapGet("/runs/{runId}/summary", async (string runId,
            HubWorkflowStore workflows, CancellationToken ct) =>
        {
            if (runId.Length is < 1 or > 100)
                return Results.BadRequest(new { error = "Invalid run identifier" });
            return Results.Ok(await workflows.SummaryAsync(runId, ct));
        });
    }

    internal static async Task<IResult> CommitNativeAsync(
        Guid id, HubNativeCommit request, HubNativeWorkflowStore native,
        HubReadinessBroadcaster readiness, HubCandidateAcquisition candidate, CancellationToken ct)
    {
        try
        {
            var outcome = await native.CommitWithRoutingAsync(id, request, ct);
            if (outcome is null)
                return Results.Conflict(new { error = "Stale native lease or revision" });
            candidate.ReleaseCompletedLease(request.TaskId, request.Epoch);
            readiness.PublishFallback(outcome.HubId);
            return Results.Ok(outcome.Result);
        }
        catch (ArgumentException ex) { return Results.BadRequest(new { error = ex.Message }); }
        catch (KeyNotFoundException ex) { return Results.NotFound(new { error = ex.Message }); }
        catch (InvalidOperationException ex) { return Results.Conflict(new { error = ex.Message }); }
    }
}
