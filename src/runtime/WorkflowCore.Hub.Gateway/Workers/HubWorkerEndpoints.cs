using System.Diagnostics;
using System.Text.Json;
using WorkflowCore.Hub;

namespace WorkflowCore.Hub.Gateway;

internal static class HubWorkerEndpoints
{
    private static long _pullClaims, _pullEmptyClaims, _pullFailedClaims;

    internal static void MapWorkers(this RouteGroupBuilder routes)
    {
        routes.MapMultiplexedPush();
        // Process-local observations, never a cluster-wide durable backlog estimate.
        routes.MapGet("/workers/affinity-diagnostics", (HubMultiplexedPush multiplexed) =>
            Results.Ok(new { sessions = multiplexed.AffinitySessions(), counters = HubTelemetry.AffinitySnapshot(),
                observedAt = DateTimeOffset.UtcNow, scope = "hub-process" }));
        routes.MapGet("/workers/transport-diagnostics", (HubPushSessions sessions, HubMultiplexedPush multiplexed,
            HubCandidateAcquisition candidates, HubReadinessBroadcaster readiness) =>
            Results.Ok(new { pushConnected = sessions.ConnectedCount + multiplexed.ConnectedCount,
                readinessConnected = readiness.ConnectedCount,
                candidateEnabled = candidates.Enabled, candidateCredits = candidates.CandidateCredits,
                candidateReservations = candidates.CandidateReservations,
                candidateUncertain = candidates.CandidateUncertain,
                candidateBuffered = candidates.CandidateBuffered,
                candidateAdmissionsActive = candidates.AdmissionActive,
                pullClaims = Interlocked.Read(ref _pullClaims), pullEmptyClaims = Interlocked.Read(ref _pullEmptyClaims),
                pullFailedClaims = Interlocked.Read(ref _pullFailedClaims),
                pushClaims = sessions.Claims + multiplexed.Claims,
                pushEmptyClaims = sessions.EmptyClaims + multiplexed.EmptyClaims,
                pushDeliveries = sessions.Deliveries + multiplexed.Deliveries,
                pushEndedSessions = sessions.EndedSessions + multiplexed.EndedSessions }));

        routes.MapPost("/workers/push-sessions", async (HubPushRegistration registration,
            HubPushSessions sessions, CancellationToken ct) =>
        {
            if (!sessions.Enabled) return Results.NotFound();
            try
            {
                var (session, owner) = await sessions.RegisterAsync(registration, ct);
                return session is null
                    ? Results.Conflict(new { ownerUrl = owner.OwnerUrl, ownerEpoch = owner.Epoch })
                    : Results.Ok(new HubPushSession(session.Id, owner.OwnerUrl, owner.Epoch, HubPushSessions.TtlSeconds));
            }
            catch (ArgumentException ex) { return Results.BadRequest(new { error = ex.Message }); }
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
                        await WriteFrame("event: task.assigned\ndata: " + JsonSerializer.Serialize(assignment) + "\n\n", token);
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

        routes.MapPost("/workers/tasks:claim", async (HubClaimRequest request,
            HubTaskStore store, CancellationToken ct) =>
        {
            if (request.Hubs is null || request.Capabilities is null ||
                request.MaxTasks is < 1 or > 32 ||
                request.Hubs.Any(x => string.IsNullOrWhiteSpace(x) || x.Length > 80) ||
                request.Capabilities.Any(x => x.Version < 1 || string.IsNullOrWhiteSpace(x.HubId) ||
                    string.IsNullOrWhiteSpace(x.TaskType) || x.HubId.Length > 80 ||
                    x.TaskType.Length > 80))
                return Results.BadRequest(new { error = "Invalid worker capabilities" });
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
                return Results.BadRequest(new { error = ex.Message });
            }
            catch
            {
                Interlocked.Increment(ref _pullFailedClaims);
                throw;
            }
        });
    }
}
