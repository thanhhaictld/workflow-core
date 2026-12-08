using System.Diagnostics;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using WorkflowCore.Hub;

namespace WorkflowCore.Hub.Gateway;

/// <summary>
/// Development Hub gateway. Worker access requires a bearer secret. Production
/// requires OIDC/mTLS, scoped hub authorization, network isolation and audit.
/// </summary>
public static class HubGatewayEndpoints
{
    private static long _pullClaims, _pullEmptyClaims, _pullFailedClaims;

    private static readonly HashSet<string> ActivityRegistrationFields = new(StringComparer.OrdinalIgnoreCase)
        { "hubId", "activityType", "version", "partitions", "contract" };

    public static IServiceCollection AddHubGateway(
        this IServiceCollection services, string connectionString)
    {
        var maxConnections = int.TryParse(Environment.GetEnvironmentVariable("WFC_HUB_DB_POOL"), out var max)
            ? Math.Clamp(max, 1, 100) : 12;
        services.AddSingleton(new HubTaskStore(connectionString, maxConnections));
        services.AddSingleton<HubMatchingLeaseStore>();
        services.AddSingleton<HubMatchingPartitionLeaseStore>();
        services.AddSingleton<HubMatchingOwnership>();
        services.AddHostedService(sp => sp.GetRequiredService<HubMatchingOwnership>());
        services.AddSingleton<HubCandidateAcquisition>();
        services.AddHostedService(sp => sp.GetRequiredService<HubCandidateAcquisition>());
        services.AddSingleton<HubTaskMatcher>();
        services.AddSingleton<HubPushSessions>();
        services.AddSingleton<HubMultiplexedPush>();
        // Generic infrastructure only: all business metadata is published
        // by independent processor/provisioner hosts through authenticated REST.
        // The empty in-memory registries retain the pre-existing inline-chain
        // API for compatibility with explicit integration-test registrations.
        services.AddSingleton(new HubTaskRouteRegistry());
        services.AddSingleton(new HubWorkflowRegistry());
        services.AddSingleton<HubDefinitionStore>();
        services.AddSingleton<HubRemoteWorkflowStore>();
        services.AddSingleton<HubNativeWorkflowStore>();
        services.AddSingleton<HubWorkflowStore>();
        services.AddSingleton<HubOperationsStore>();
        services.AddSingleton<HubReadinessBroadcaster>();
        services.AddHostedService(sp => sp.GetRequiredService<HubReadinessBroadcaster>());
        if (Environment.GetEnvironmentVariable("WFC_HUB_OUTBOX_ENABLED") is "true" or "1" or "True")
            services.AddHostedService<PostgresHubNotificationDispatcher>();
        // Each Gateway pod holds one dedicated LISTEN session. The existing
        // PostgreSQL sweep remains authoritative if hints are lost or disabled.
        if (PostgresHubNotificationListener.Enabled)
            services.AddHostedService(sp => new PostgresHubNotificationListener(
                Environment.GetEnvironmentVariable("WFC_HUB_PG_NOTIFY_CONNECTION") ?? connectionString,
                sp.GetRequiredService<HubReadinessBroadcaster>(),
                sp.GetRequiredService<ILogger<PostgresHubNotificationListener>>()));
        // Benchmark control: omit periodic diagnostics and operations-history SQL,
        // while retaining request/execution metrics and OTEL export.
        var samplerFlag = Environment.GetEnvironmentVariable("WFC_HUB_METRICS_SAMPLER_ENABLED");
        if (samplerFlag != "0" && !string.Equals(samplerFlag, "false", StringComparison.OrdinalIgnoreCase))
            services.AddHostedService<HubMetricsSampler>();
        return services;
    }

    public static WebApplication MapHubGateway(this WebApplication app)
    {
        var token = Environment.GetEnvironmentVariable("WFC_HUB_AUTH_TOKEN");
        if (string.IsNullOrWhiteSpace(token) || token.Length < 24)
            throw new InvalidOperationException(
                "WFC_HUB_ENABLED requires WFC_HUB_AUTH_TOKEN with at least 24 characters.");

        var routes = app.MapGroup("/api/hub");
        routes.AddEndpointFilter(async (context, next) =>
        {
            var authorization = context.HttpContext.Request.Headers.Authorization.ToString();
            var candidate = authorization.StartsWith("Bearer ", StringComparison.Ordinal)
                ? authorization["Bearer ".Length..] : "";
            var expectedBytes = Encoding.UTF8.GetBytes(token);
            var actualBytes = Encoding.UTF8.GetBytes(candidate);
            if (actualBytes.Length != expectedBytes.Length ||
                !CryptographicOperations.FixedTimeEquals(actualBytes, expectedBytes))
                return Results.Unauthorized();
            return await next(context);
        });

        routes.MapGet("/definitions", async (HubWorkflowRegistry registry,
            HubDefinitionStore published, CancellationToken ct) =>
        {
            var remote=await published.DefinitionsAsync(ct);
            // The two definition variants intentionally retain their existing wire shapes.
            var local = registry.Describe().Select(d =>
                JsonSerializer.SerializeToElement(d, HubHttpJsonContext.Default.HubWorkflowDefinition));
            var publishedDefinitions = remote.Select(d => JsonSerializer.SerializeToElement(
                new HubPublishedDefinitionResponse(d.HubId, d.DefinitionId, d.Version, d.Partitions,
                    d.StepCount, d.Metadata.TryGetProperty("executionMode", out var mode)
                        ? mode.GetString() : "remote", d.Metadata,
                    d.Metadata.TryGetProperty("steps", out var steps) ? steps : null),
                HubHttpJsonContext.Default.HubPublishedDefinitionResponse));
            return Results.Ok(local.Concat(publishedDefinitions).ToArray());
        });
        routes.MapPost("/definitions", async (HubDefinitionRegistration definition,
            HubDefinitionStore store, CancellationToken ct) =>
        {
            try {
                var created=await store.RegisterAsync(definition,ct);
                return created?Results.Created("/api/hub/definitions",new HubRegisteredResponse(true)):
                    Results.Ok(new HubRegisteredResponse(true));
            }
            catch(ArgumentException ex){return Results.BadRequest(new HubErrorResponse(ex.Message));}
            catch(InvalidOperationException ex){return Results.Conflict(new HubErrorResponse(ex.Message));}
        });
        routes.MapPost("/activity-registrations", async (System.Text.Json.JsonElement body,
            HubDefinitionStore store, HubReadinessBroadcaster readiness, CancellationToken ct) =>
        {
            try {
                if (body.ValueKind != JsonValueKind.Object ||
                    body.EnumerateObject().Any(p => !ActivityRegistrationFields.Contains(p.Name)))
                    return Results.BadRequest(new HubErrorResponse("Activity registration accepts hubId, activityType, version, partitions and contract"));
                HubActivityRegistration activity;
                try { activity = body.Deserialize(HubHttpJsonContext.Default.HubActivityRegistration)!; }
                catch (JsonException) { return Results.BadRequest(new HubErrorResponse("Invalid activity registration")); }
                var created=await store.RegisterActivityAsync(activity,ct);
                readiness.PublishMatchingHint(activity.HubId, null, 0);
                return created?Results.Created("/api/hub/activity-registrations",new HubRegisteredResponse(true)):
                    Results.Ok(new HubRegisteredResponse(true));
            }
            catch(ArgumentException ex){return Results.BadRequest(new HubErrorResponse(ex.Message));}
            catch(InvalidOperationException ex){return Results.Conflict(new HubErrorResponse(ex.Message));}
        });
        routes.MapPut("/activity-registrations/capacity", () => Results.Problem(
            "Activity capacity updates are retired", statusCode: StatusCodes.Status410Gone));
        routes.MapGet("/operations", async (string? hub, int? windowMinutes,
            HubOperationsStore operations, CancellationToken ct) =>
        {
            try { return Results.Ok(await operations.SnapshotAsync(hub, windowMinutes ?? 60, ct)); }
            catch (ArgumentException ex) { return Results.BadRequest(new HubErrorResponse(ex.Message)); }
        });
        routes.MapGet("/diagnostics", async (HubTaskStore store, CancellationToken ct) =>
            Results.Ok(await store.DiagnosticsAsync(ct)));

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
                return Results.Accepted($"/api/hub/workflows/{id}", new HubWorkflowStartedResponse(id));
            }
            catch (KeyNotFoundException)
            {
                return Results.NotFound(new HubErrorResponse("Unknown code-first Hub workflow"));
            }
            catch (ArgumentException ex)
            {
                return Results.BadRequest(new HubErrorResponse(ex.Message));
            }
            catch (InvalidOperationException ex)
            {
                return Results.Conflict(new HubErrorResponse(ex.Message));
            }
        });

        routes.MapGet("/workflows/{id:guid}/native-runtime", async (Guid id,
            HubNativeWorkflowStore native, CancellationToken ct) =>
        {
            var runtime = await native.GetRuntimeAsync(id,ct);
            return runtime is null ? Results.NotFound() : Results.Ok(runtime);
        });
        routes.MapPost("/workflows/{id:guid}/native-commits", async (Guid id, HubNativeCommit request,
            HubNativeWorkflowStore native, HubReadinessBroadcaster readiness,
            HubCandidateAcquisition candidate, CancellationToken ct) =>
        {
            try
            {
                var outcome = await native.CommitWithRoutingAsync(id,request,ct);
                if(outcome is null)return Results.Conflict(new HubErrorResponse("Stale native lease or revision"));
                candidate.ReleaseCompletedLease(request.TaskId,request.Epoch);
                readiness.PublishFallback(outcome.HubId);
                return Results.Ok(outcome.Result);
            }
            catch(ArgumentException ex){return Results.BadRequest(new HubErrorResponse(ex.Message));}
            catch(KeyNotFoundException ex){return Results.NotFound(new HubErrorResponse(ex.Message));}
            catch(InvalidOperationException ex){return Results.Conflict(new HubErrorResponse(ex.Message));}
        });
        routes.MapPost("/hubs/{hub}/events", async (string hub, HubNativeEvent request,
            HubNativeWorkflowStore native, HubReadinessBroadcaster readiness, CancellationToken ct) =>
        {
            try { await native.PublishEventAsync(hub,request,ct); readiness.PublishFallback(hub); return Results.NoContent(); }
            catch(ArgumentException ex){return Results.BadRequest(new HubErrorResponse(ex.Message));}
            catch(InvalidOperationException ex){return Results.Conflict(new HubErrorResponse(ex.Message));}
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
            catch(ArgumentException ex){return Results.BadRequest(new HubErrorResponse(ex.Message));}
            catch(InvalidOperationException ex){return Results.Conflict(new HubErrorResponse(ex.Message));}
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
                if(result is null)return Results.Conflict(new HubErrorResponse("Stale task lease or workflow revision"));
                candidate.ReleaseCompletedLease(request.TaskId,request.Epoch);
                var runtime=await remote.GetRuntimeAsync(id,ct);
                if(runtime is not null)readiness.PublishFallback(runtime.HubId);
                return Results.Ok(result);
            }
            catch(ArgumentException ex){return Results.BadRequest(new HubErrorResponse(ex.Message));}
            catch(KeyNotFoundException ex){return Results.NotFound(new HubErrorResponse(ex.Message));}
            catch(InvalidOperationException ex){return Results.Conflict(new HubErrorResponse(ex.Message));}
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
                return Results.BadRequest(new HubErrorResponse(ex.Message));
            }
        });

        routes.MapGet("/workflow-overview", async (string? hub,
            HubWorkflowStore workflows, CancellationToken ct) =>
        {
            if (hub?.Length > 80)
                return Results.BadRequest(new HubErrorResponse("Invalid hub"));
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
                return Results.BadRequest(new HubErrorResponse("take must be 1..100"));
            return Results.Ok(await workflows.RecentRunsAsync(take ?? 20, ct));
        });

        routes.MapGet("/runs/{runId}/summary", async (string runId,
            HubWorkflowStore workflows, CancellationToken ct) =>
        {
            if (runId.Length is < 1 or > 100)
                return Results.BadRequest(new HubErrorResponse("Invalid run identifier"));
            return Results.Ok(await workflows.SummaryAsync(runId, ct));
        });

        routes.MapPost("/tasks", async (HubEnqueueRequest request,
            HubTaskRouteRegistry registry, HubDefinitionStore published, HubTaskStore store,
            HubReadinessBroadcaster readiness, CancellationToken ct) =>
        {
            if (request.Payload.ValueKind != JsonValueKind.Object ||
                request.Payload.GetRawText().Length > 65536 ||
                request.IdempotencyKey?.Length > 128)
                return Results.BadRequest(new HubErrorResponse("Invalid payload or idempotency key"));
            HubTaskRoute route;
            try {
                route=await published.ResolveAsync(request.HubId,request.TaskType,
                    request.Version,ct)
                    ?? registry.Resolve(request.HubId, request.TaskType,
                        request.Version);
            }
            catch (KeyNotFoundException) { return Results.NotFound(new HubErrorResponse("Unknown registered task")); }
            catch (ArgumentException ex) { return Results.BadRequest(new HubErrorResponse(ex.Message)); }

            try
            {
                var id = await store.EnqueueAsync(route, request.Payload.GetRawText(),
                    request.WorkflowId, request.IdempotencyKey, ct);
                readiness.PublishFallback(request.HubId, request.TaskType, request.Version);
                return Results.Accepted($"/api/hub/tasks/{id}", new HubTaskEnqueuedResponse(id));
            }
            catch (ArgumentException ex) { return Results.BadRequest(new HubErrorResponse(ex.Message)); }
            catch (InvalidOperationException ex)
            {
                return Results.Conflict(new HubErrorResponse(ex.Message));
            }
        });

        routes.MapGet("/tasks/{id:guid}", async (Guid id,
            HubTaskStore store, CancellationToken ct) =>
        {
            var task = await store.GetAsync(id, ct);
            return task is null ? Results.NotFound() : Results.Ok(task);
        });

        routes.MapMultiplexedPush();
        routes.MapGet("/workers/transport-diagnostics", (HubPushSessions sessions, HubMultiplexedPush multiplexed,
            HubCandidateAcquisition candidates, HubReadinessBroadcaster readiness) =>
            Results.Ok(new HubTransportDiagnosticsResponse(
                sessions.ConnectedCount + multiplexed.ConnectedCount, readiness.ConnectedCount,
                candidates.Enabled, candidates.CandidateCredits, candidates.CandidateReservations,
                candidates.CandidateUncertain, candidates.CandidateBuffered, candidates.AdmissionActive,
                Interlocked.Read(ref _pullClaims), Interlocked.Read(ref _pullEmptyClaims),
                Interlocked.Read(ref _pullFailedClaims), sessions.Claims + multiplexed.Claims,
                sessions.EmptyClaims + multiplexed.EmptyClaims, sessions.Deliveries + multiplexed.Deliveries,
                sessions.EndedSessions + multiplexed.EndedSessions)));

        routes.MapPost("/workers/push-sessions", async (HubPushRegistration registration,
            HubPushSessions sessions, CancellationToken ct) =>
        {
            if (!sessions.Enabled) return Results.NotFound();
            try
            {
                var (session, owner) = await sessions.RegisterAsync(registration, ct);
                return session is null
                    ? Results.Conflict(new HubOwnerRedirectResponse(owner.OwnerUrl, owner.Epoch))
                    : Results.Ok(new HubPushSession(session.Id, owner.OwnerUrl, owner.Epoch, HubPushSessions.TtlSeconds));
            }
            catch (ArgumentException ex) { return Results.BadRequest(new HubErrorResponse(ex.Message)); }
            catch (InvalidOperationException) { return Results.StatusCode(503); }
        });

        routes.MapPut("/workers/push-sessions/{id:guid}/capacity", (Guid id, HubPushCapacity capacity,
            HubPushSessions sessions) =>
        {
            var session = sessions.Find(id);
            return session is null ? Results.NotFound() : sessions.Update(session, capacity)
                ? Results.NoContent() : Results.Conflict();
        });

        routes.MapPost("/workers/push-sessions/{id:guid}/revoke", (Guid id, HubPushSessions sessions) =>
        {
            var session = sessions.Find(id);
            return session is null ? Results.NotFound() : sessions.Revoke(session)
                ? Results.NoContent() : Results.Conflict();
        });

        routes.MapGet("/workers/push-owners/{hub}/{partition:int}", async (string hub, int partition,
            HubMatchingOwnership ownership, CancellationToken ct) =>
        {
            if (!ownership.Enabled || partition < 0 || partition >= ownership.PartitionCount ||
                string.IsNullOrWhiteSpace(hub) || hub.Length > 80) return Results.BadRequest();
            var owner = await ownership.ReadPartitionAsync(hub, partition, ct);
            return owner is null ? Results.NotFound() : Results.Ok(owner);
        });

        routes.MapGet("/workers/push-sessions/{id:guid}/events", async (Guid id, HttpContext context,
            HubPushSessions sessions, CancellationToken ct) =>
        {
            var session = sessions.Find(id);
            if (session is null) { context.Response.StatusCode = 404; return; }
            if (!sessions.Connect(session)) { context.Response.StatusCode = 409; return; }
            var connectedAt = Stopwatch.GetTimestamp();
            var firstDispatch = true;
            HubTelemetry.SseTaskSessions.Add(1);
            try
            {
                context.Response.ContentType = "text/event-stream";
                context.Response.Headers.CacheControl = "no-cache";
                context.Response.Headers["X-Accel-Buffering"] = "no";
                await context.Response.WriteAsync(": connected\n\n", ct);
                await context.Response.Body.FlushAsync(ct);
                using var streamStop = CancellationTokenSource.CreateLinkedTokenSource(ct);
                using var writeGate = new SemaphoreSlim(1, 1);
                async Task WriteFrame(string frame, CancellationToken token)
                {
                    using var deadline = CancellationTokenSource.CreateLinkedTokenSource(token);
                    deadline.CancelAfter(TimeSpan.FromSeconds(5));
                    await writeGate.WaitAsync(deadline.Token);
                    try
                    {
                        await context.Response.WriteAsync(frame, deadline.Token);
                        await context.Response.Body.FlushAsync(deadline.Token);
                    }
                    finally { writeGate.Release(); }
                }
                async Task KeepAlive()
                {
                    try
                    {
                        while (true)
                        {
                            await Task.Delay(TimeSpan.FromSeconds(10), streamStop.Token);
                            await WriteFrame(": keepalive\n\n", streamStop.Token);
                        }
                    }
                    catch (OperationCanceledException) when (streamStop.IsCancellationRequested) { }
                    catch { await streamStop.CancelAsync(); throw; }
                }
                var keepAlive = KeepAlive();
                try
                {
                    await sessions.RunAsync(session, async (assignment, token) =>
                    {
                        await WriteFrame("event: task.assigned\ndata: " + JsonSerializer.Serialize(assignment, HubSseJsonContext.Default.HubPushAssignment) + "\n\n", token);
                        HubTelemetry.SseTasksDispatched.Add(1);
                        if (firstDispatch)
                        {
                            firstDispatch = false;
                            HubTelemetry.SseSessionFirstDispatch.Record(
                                Stopwatch.GetElapsedTime(connectedAt).TotalSeconds);
                        }
                    }, streamStop.Token);
                }
                finally
                {
                    await streamStop.CancelAsync();
                    await keepAlive;
                }
            }
            finally
            {
                HubTelemetry.SseTaskSessions.Add(-1);
                sessions.Close(session);
            }
        });

        routes.MapGet("/matching/owner/{hub}", async (string hub,
            HubMatchingOwnership ownership, CancellationToken ct) =>
        {
            if (!ownership.Enabled) return Results.NotFound();
            var lease = await ownership.ReadAsync(hub, ct);
            return lease is null ? Results.NotFound() :
                Results.Ok(new HubMatchingOwnerResponse(lease.HubId, lease.OwnerId, lease.OwnerUrl,
                    lease.Epoch, lease.LeaseUntil, ownership.NodeId));
        });

        routes.MapGet("/matching/partitions/{hub}", async (string hub,
            HubMatchingOwnership ownership, CancellationToken ct) =>
        {
            if (!ownership.Sharded) return Results.NotFound();
            if (string.IsNullOrWhiteSpace(hub) || hub.Length > 80)
                return Results.BadRequest(new HubErrorResponse("Invalid hub"));
            var leases = await ownership.ListPartitionsAsync(hub, ct);
            return Results.Ok(new HubMatchingPartitionsResponse(hub, ownership.PartitionCount,
                ownership.NodeId, leases.Select(l => new HubMatchingPartitionResponse(
                    l.Partition, l.OwnerId, l.OwnerUrl, l.Epoch, l.LeaseUntil,
                    l.LeaseUntil > DateTime.UtcNow)).ToArray()));
        });

        routes.MapPost("/workers/tasks:claim", async (HubClaimRequest request,
            HubTaskStore store, CancellationToken ct) =>
        {
            if (request.Hubs is null || request.Capabilities is null ||
                request.MaxTasks is < 1 or > 32 ||
                request.Hubs.Any(x => string.IsNullOrWhiteSpace(x) || x.Length > 80) ||
                request.Capabilities.Any(x => x.Version < 1 || string.IsNullOrWhiteSpace(x.HubId) ||
                    string.IsNullOrWhiteSpace(x.TaskType) || x.HubId.Length > 80 ||
                    x.TaskType.Length > 80))
                return Results.BadRequest(new HubErrorResponse("Invalid worker capabilities"));
            try
            {
                var items = await store.ClaimAsync(request.WorkerId,
                    request.Hubs, request.Capabilities, request.MaxTasks,
                    TimeSpan.FromSeconds(45), ct, request.Workflows);
                Interlocked.Increment(ref _pullClaims);
                if (items.Count == 0) Interlocked.Increment(ref _pullEmptyClaims);
                return Results.Ok(items);
            }
            catch (ArgumentException ex)
            {
                return Results.BadRequest(new HubErrorResponse(ex.Message));
            }
            catch
            {
                Interlocked.Increment(ref _pullFailedClaims);
                throw;
            }
        });

        routes.MapPost("/tasks/{id:guid}/heartbeat", async (
            Guid id, HubTaskHeartbeatRequest request, HubTaskStore store, CancellationToken ct) =>
            await store.HeartbeatAsync(id, request.WorkerId, request.Epoch,
                TimeSpan.FromSeconds(45), ct)
                ? Results.NoContent() : Results.Conflict(new HubErrorResponse("Lease was lost")));

        routes.MapPost("/tasks/{id:guid}/complete", async (
            Guid id, HubTaskResultRequest request, HubTaskStore store,
            HubWorkflowStore workflows, HubRemoteWorkflowStore remote, HubNativeWorkflowStore native,
            HubReadinessBroadcaster readiness, HubCandidateAcquisition candidate, CancellationToken ct) =>
        {
            if (request.Result.ValueKind is JsonValueKind.Undefined or
                JsonValueKind.Null || request.Result.GetRawText().Length > 65536)
                return Results.BadRequest(new HubErrorResponse("Invalid activity result"));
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
                return Results.Conflict(new HubErrorResponse("Task is stale or lease expired"));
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
            return done ? Results.NoContent() :
                Results.Conflict(new HubErrorResponse("Task is stale or lease expired"));
        });

        routes.MapPost("/tasks/{id:guid}/fail", async (
            Guid id, HubTaskFailureRequest request, HubTaskStore store,
            HubWorkflowStore workflows, HubReadinessBroadcaster readiness,
            HubCandidateAcquisition candidate, CancellationToken ct) =>
        {
            if (string.IsNullOrWhiteSpace(request.Error) ||
                request.RetryDelaySeconds is < 0 or > 3600)
                return Results.BadRequest(new HubErrorResponse("Invalid retry request"));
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
                Results.Conflict(new HubErrorResponse("Task is stale or lease expired"));
        });

        routes.MapGet("/workers/events", async (
            HttpContext context, HubReadinessBroadcaster readiness) =>
        {
            var hubs = context.Request.Query["hub"].ToString()
                .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
                .Distinct(StringComparer.Ordinal).ToArray();
            if (hubs.Length is < 1 or > 32 ||
                hubs.Any(h => h.Length > 80 || h.Length == 0))
            {
                context.Response.StatusCode = StatusCodes.Status400BadRequest;
                return;
            }
            context.Response.ContentType = "text/event-stream";
            context.Response.Headers.CacheControl = "no-cache, no-transform";
            context.Response.Headers["X-Accel-Buffering"] = "no";
            await context.Response.StartAsync(context.RequestAborted);
            await foreach (var hub in readiness.Subscribe(hubs, context.RequestAborted))
            {
                var text = hub.Length == 0 ? ": keepalive\n\n" :
                    $"event: tasks.available\ndata: {JsonSerializer.Serialize(new HubReadyEvent(hub), HubSseJsonContext.Default.HubReadyEvent)}\n\n";
                await context.Response.WriteAsync(text, context.RequestAborted);
                await context.Response.Body.FlushAsync(context.RequestAborted);
            }
        });

        // Opt-in worker SSE task distribution; existing events and long-poll
        // endpoints are preserved for backward compatibility and rollback.
        return app;
    }

}
