using System.Diagnostics;
using System.Text.Json;
using WorkflowCore.Hub;

namespace WorkflowCore.Hub.Gateway;

internal static class HubTaskEndpoints
{
    private static int _directFaultWindowUsed;

    internal static void MapTasks(this RouteGroupBuilder routes)
    {
        routes.MapPost("/tasks", async (HubEnqueueRequest request,
            HubTaskRouteRegistry registry, HubDefinitionStore published, HubTaskStore store,
            HubReadinessBroadcaster readiness, CancellationToken ct) =>
        {
            if (request.Payload.ValueKind != JsonValueKind.Object ||
                request.Payload.GetRawText().Length > 65536 ||
                request.IdempotencyKey?.Length > 128)
                return Results.BadRequest(new { error = "Invalid payload or idempotency key" });
            HubTaskRoute route;
            try {
                route=await published.ResolveAsync(request.HubId,request.TaskType,
                    request.Version,ct)
                    ?? registry.Resolve(request.HubId, request.TaskType,
                        request.Version);
            }
            catch (KeyNotFoundException) { return Results.NotFound(new { error = "Unknown registered task" }); }
            catch (ArgumentException ex) { return Results.BadRequest(new { error = ex.Message }); }

            try
            {
                var id = await store.EnqueueAsync(route, request.Payload.GetRawText(),
                    request.WorkflowId, request.IdempotencyKey, ct);
                readiness.PublishFallback(request.HubId, request.TaskType, request.Version);
                return Results.Accepted($"/api/hub/tasks/{id}", new { taskId = id });
            }
            catch (ArgumentException ex) { return Results.BadRequest(new { error = ex.Message }); }
            catch (InvalidOperationException ex)
            {
                return Results.Conflict(new { error = ex.Message });
            }
        });

        // Separate endpoint: older Hubs return 404 rather than silently ignoring affinity.
        routes.MapPost("/affinity-tasks", async (HubAffinityEnqueueRequest request,
            HubTaskRouteRegistry registry, HubDefinitionStore published, HubTaskStore store,
            HubReadinessBroadcaster readiness, CancellationToken ct) =>
        {
            if (!HubAffinityRollout.Enabled)
                return Results.Conflict(new { error = "Required processor affinity is disabled" });
            if (request.Affinity?.RequiredRegion is null || request.Affinity.HasExtendedPolicy ||
                string.IsNullOrWhiteSpace(request.TaskType) || request.TaskType.StartsWith("__", StringComparison.Ordinal) ||
                request.Payload.ValueKind != JsonValueKind.Object || request.Payload.GetRawText().Length > 65536 ||
                request.IdempotencyKey?.Length > 128)
                return Results.BadRequest(new { error = "Invalid affinity task request" });
            try
            {
                request.Affinity.Validate();
                var route = await published.ResolveAsync(request.HubId, request.TaskType, request.Version, ct)
                    ?? registry.Resolve(request.HubId, request.TaskType, request.Version);
                var id = await store.EnqueueAsync(route, request.Payload.GetRawText(),
                    request.WorkflowId, request.IdempotencyKey, ct, request.Affinity);
                readiness.PublishFallback(request.HubId, request.TaskType, request.Version);
                return Results.Accepted($"/api/hub/tasks/{id}", new { taskId = id });
            }
            catch (ArgumentException ex) { return Results.BadRequest(new { error = ex.Message }); }
            catch (KeyNotFoundException) { return Results.NotFound(new { error = "Unknown registered task" }); }
            catch (InvalidOperationException ex) { return Results.Conflict(new { error = ex.Message }); }
        });

        // Versioned route prevents P2 Hubs from silently dropping new policy fields.
        routes.MapPost("/affinity-tasks/v3", async (HubAffinityEnqueueRequest request,
            HubTaskRouteRegistry registry, HubDefinitionStore published, HubTaskStore store,
            HubReadinessBroadcaster readiness, CancellationToken ct) =>
        {
            if (!HubAffinityRollout.ExtendedEnabled)
                return Results.Conflict(new { error = "Extended processor affinity is disabled" });
            if (request.Affinity?.HasExtendedPolicy != true ||
                string.IsNullOrWhiteSpace(request.TaskType) || request.TaskType.StartsWith("__", StringComparison.Ordinal) ||
                request.Payload.ValueKind != JsonValueKind.Object || request.Payload.GetRawText().Length > 65536 ||
                request.IdempotencyKey?.Length > 128)
                return Results.BadRequest(new { error = "Invalid affinity task request" });
            try
            {
                request.Affinity.Validate();
                var route = await published.ResolveAsync(request.HubId, request.TaskType, request.Version, ct)
                    ?? registry.Resolve(request.HubId, request.TaskType, request.Version);
                var id = await store.EnqueueAsync(route, request.Payload.GetRawText(),
                    request.WorkflowId, request.IdempotencyKey, ct, request.Affinity);
                readiness.PublishFallback(request.HubId, request.TaskType, request.Version);
                return Results.Accepted($"/api/hub/tasks/{id}", new { taskId = id });
            }
            catch (ArgumentException ex) { return Results.BadRequest(new { error = ex.Message }); }
            catch (KeyNotFoundException) { return Results.NotFound(new { error = "Unknown registered task" }); }
            catch (InvalidOperationException ex) { return Results.Conflict(new { error = ex.Message }); }
        });
        routes.MapGet("/tasks/{id:guid}", async (Guid id,
            HubTaskStore store, CancellationToken ct) =>
        {
            var task = await store.GetAsync(id, ct);
            return task is null ? Results.NotFound() : Results.Ok(task);
        });

        routes.MapPost("/tasks/{id:guid}/heartbeat", async (
            Guid id, HubTaskHeartbeatRequest request, HubTaskStore store, CancellationToken ct) =>
            await store.HeartbeatAsync(id, request.WorkerId, request.Epoch,
                TimeSpan.FromSeconds(45), ct)
                ? Results.NoContent() : Results.Conflict(new { error = "Lease was lost" }));

        routes.MapPost("/tasks/{id:guid}/complete", CompleteTaskAsync);

        routes.MapPost("/tasks/direct-continuation/retired",async (HubDirectContinuationRetirement request,HubNativeWorkflowStore native,CancellationToken ct)=>
        {
            try {return Results.Ok(await native.IsDirectContinuationRetiredAsync(request,ct));}
            catch(ArgumentException){return Results.BadRequest();}
        });

        routes.MapPost("/tasks/{id:guid}/fail", async (
            Guid id, HubTaskFailureRequest request, HubTaskStore store,
            HubWorkflowStore workflows, HubReadinessBroadcaster readiness,
            HubCandidateAcquisition candidate, CancellationToken ct) =>
        {
            if (string.IsNullOrWhiteSpace(request.Error) ||
                request.RetryDelaySeconds is < 0 or > 3600)
                return Results.BadRequest(new { error = "Invalid retry request" });
            var managed = await store.IsManagedWorkflowStepAsync(id, ct);
            var failed = managed
                ? await workflows.FailAsync(id, request.WorkerId, request.Epoch,
                    request.Error, TimeSpan.FromSeconds(request.RetryDelaySeconds), ct)
                : await store.FailAsync(id, request.WorkerId, request.Epoch,
                    request.Error, TimeSpan.FromSeconds(request.RetryDelaySeconds), ct);
            if (failed)
            {
                candidate.ReleaseCompletedLease(id, request.Epoch);
                var task = await store.GetAsync(id, ct);
                if (task is not null) readiness.PublishFallback(task.HubId);
            }
            return failed ? Results.NoContent() :
                Results.Conflict(new { error = "Task is stale or lease expired" });
        });
    }

    internal static async Task<IResult> CompleteTaskAsync(
        Guid id, HubTaskResultRequest request, HubTaskStore store, HubWorkflowStore workflows,
        HubRemoteWorkflowStore remote, HubNativeWorkflowStore native, HubReadinessBroadcaster readiness,
        HubCandidateAcquisition candidate, HubMultiplexedPush push, CancellationToken ct)
    {
        if (request.Result.ValueKind is JsonValueKind.Undefined or
            JsonValueKind.Null || request.Result.GetRawText().Length > 65536)
            return Results.BadRequest(new { error = "Invalid activity result" });
        using var completionSpan = HubTelemetry.Traces.StartActivity("hub.gateway.activity.complete");
        var routingStarted = Stopwatch.GetTimestamp();
        // Keep the legacy classification as an A/B control for the p95 experiment.
        var fastPath = Environment.GetEnvironmentVariable("WFC_HUB_COMPLETION_FAST_PATH_ENABLED")
            is not ("0" or "false" or "False");
        HubCompletionRoute? route;
        if (fastPath)
        {
            route = await store.GetCompletionRouteAsync(id, ct);
        }
        else
        {
            var remoteActivity = await remote.IsRemoteActivityAsync(id, ct);
            var managed = !remoteActivity && await store.IsManagedWorkflowStepAsync(id, ct);
            var nativeActivity = await native.IsActivityAsync(id, ct);
            var kind = nativeActivity ? HubCompletionKind.Native
                : remoteActivity ? HubCompletionKind.Remote
                : managed ? HubCompletionKind.Managed : HubCompletionKind.Standalone;
            route = new HubCompletionRoute(string.Empty, kind);
        }
        completionSpan?.AddEvent(new ActivityEvent("completion.route.resolved",
            tags: new ActivityTagsCollection {
                { "elapsed.seconds", Stopwatch.GetElapsedTime(routingStarted).TotalSeconds },
                { "route.kind", route?.Kind.ToString() ?? "NotFound" },
                { "route.optimized", fastPath } }));
        if (route is null)
            return Results.Conflict(new { error = "Task is stale or lease expired" });
        if(request.DirectContinuation is not null)
        {
            var authorization=route.Kind==HubCompletionKind.Native &&
                string.Equals(Environment.GetEnvironmentVariable("WFC_HUB_EXPERIMENTAL_DIRECT_CONTINUATION"),"true",StringComparison.OrdinalIgnoreCase)
                ?push.AuthorizeDirect(request,route.HubId):null;
            if(authorization is not null)
            {
                var direct=await native.CompleteActivityWithDirectContinuationAsync(id,request.WorkerId,request.Epoch,request.Result,authorization,ct);
                if(!direct.Accepted)return Results.Conflict(new {error="Task is stale or lease expired"});
                candidate.ReleaseCompletedLease(id,request.Epoch);
                readiness.PublishFallback(route.HubId);
                HubTelemetry.DirectContinuationOutcomes.Add(1,new KeyValuePair<string,object?>("outcome",direct.Ack.Continuation is null?"fallback":"granted"));
                // CI-only fault window: the transaction has committed, but
                // no HTTP acknowledgement has been written yet. No DB locks
                // are held here. Bounded and one-shot per Hub incarnation.
                if(direct.Ack.Continuation is { } faultLease &&
                    Environment.GetEnvironmentVariable("WFC_HUB_DIRECT_TEST_FAULT_WINDOW")=="hub-before-ack" &&
                    Interlocked.Exchange(ref _directFaultWindowUsed,1)==0)
                {
                    Console.WriteLine($"DIRECT_FAULT_WINDOW hub-before-ack {faultLease.Id:D} {id:D}");
                    await Task.Delay(TimeSpan.FromSeconds(30),ct);
                }
                return Results.Ok(direct.Ack);
            }
            HubTelemetry.DirectContinuationOutcomes.Add(1,new KeyValuePair<string,object?>("outcome","fallback"));
        }
        var done = route.Kind switch
        {
            HubCompletionKind.Native => await native.CompleteActivityAsync(
                id, request.WorkerId, request.Epoch, request.Result, ct),
            HubCompletionKind.Remote => await remote.CompleteActivityAsync(
                id, request.WorkerId, request.Epoch, request.Result.GetRawText(), ct),
            HubCompletionKind.Managed => await workflows.CompleteAsync(
                id, request.WorkerId, request.Epoch, request.Result.GetRawText(), ct),
            _ => await store.CompleteAsync(
                id, request.WorkerId, request.Epoch, request.Result.GetRawText(), ct)
        };
        if (done)
        {
            candidate.ReleaseCompletedLease(id, request.Epoch);
            if (fastPath) readiness.PublishFallback(route.HubId);
            else
            {
                var task = await store.GetAsync(id, ct);
                if (task is not null) readiness.PublishFallback(task.HubId);
            }
        }
        return done ? (request.DirectContinuation is null?Results.NoContent():Results.Ok(new HubDirectCompletionAck(null,false))) :
            Results.Conflict(new { error = "Task is stale or lease expired" });
    }
}
