using System.Text.Json;
using Microsoft.AspNetCore.Routing;
using WorkflowCore.Hub;

namespace WorkflowCore.Hub.Gateway;

/// <summary>Provider-neutral, fail-closed public Hub boundary. Legacy development
/// mode bypasses this filter; it must never be used for tenant-facing traffic.</summary>
internal static class HubTenantIsolation
{
    private static readonly object AccessKey = new();
    private static readonly object ResourceHubKey = new();

    internal static bool Enabled => Environment.GetEnvironmentVariable("WFC_HUB_TENANT_ISOLATION_ENABLED") switch
    {
        null or "0" => false,
        "1" => true,
        var setting when bool.TryParse(setting, out var enabled) => enabled,
        _ => throw new InvalidOperationException("WFC_HUB_TENANT_ISOLATION_ENABLED requires true, false, 1, or 0.")
    };

    // Master now ships gRPC and distributed logical sessions. They do not yet
    // resolve a tenant principal or bind execution callbacks to that identity.
    // Never expose them alongside scoped REST/SSE until that contract is tested.
    internal static void EnsureCompatibleTransport()
    {
        if (string.Equals(Environment.GetEnvironmentVariable("WFC_HUB_TRANSPORT"), "grpc", StringComparison.OrdinalIgnoreCase)
            || HubConnectivityRouter.Enabled
            || string.Equals(Environment.GetEnvironmentVariable("WFC_HUB_EXPERIMENTAL_DIRECT_CONTINUATION"), "true", StringComparison.OrdinalIgnoreCase))
            throw new InvalidOperationException("Tenant isolation currently requires REST/SSE without distributed gRPC or direct continuation.");
    }

    internal static string? ResourceScope(HttpContext context) =>
        context.Items.TryGetValue(ResourceHubKey, out var value) ? value as string : null;

    internal static HubAccessContext? Access(HttpContext context) =>
        context.Items.TryGetValue(AccessKey, out var value) ? value as HubAccessContext : null;

    internal static async ValueTask<object?> InvokeAsync(EndpointFilterInvocationContext invocation,
        EndpointFilterDelegate next)
    {
        var http = invocation.HttpContext;
        var resolver = http.RequestServices.GetRequiredService<IHubAccessContextResolver>();
        var access = await resolver.ResolveAsync(http, http.RequestAborted);
        if (access is null) return Results.Unauthorized();
        http.Items[AccessKey] = access;
        var route = (http.GetEndpoint() as RouteEndpoint)?.RoutePattern.RawText?.Trim('/');
        var method = http.Request.Method;
        var ct = http.RequestAborted;
        T? Arg<T>() where T : class => invocation.Arguments.OfType<T>().SingleOrDefault();
        void Replace<T>(T original, T replacement) where T : class
        {
            for (var i = 0; i < invocation.Arguments.Count; i++)
                if (ReferenceEquals(invocation.Arguments[i], original))
                { invocation.Arguments[i] = replacement; return; }
            throw new InvalidOperationException("Missing bound request");
        }
        string? RouteValue(string key) => http.Request.RouteValues[key]?.ToString();
        string? QueryHub() => http.Request.Query.TryGetValue("hub", out var value) && value.Count == 1
            ? value[0] : null;
        bool Allowed(string? hub, string permission) => access.Allows(hub, permission);
        IResult Denied() => Results.StatusCode(StatusCodes.Status403Forbidden);
        IResult Missing() => Results.NotFound();
        var store = http.RequestServices.GetRequiredService<HubTaskStore>();

        async Task<string?> ResourceHub(bool workflow, string permission)
        {
            if (!Guid.TryParse(RouteValue("id"), out var id)) return null;
            var hub = await store.ResolveResourceHubAsync(id, workflow, ct);
            if (!Allowed(hub, permission)) return null;
            http.Items[ResourceHubKey] = hub;
            return hub;
        }
        async Task<bool> EnqueueAllowed(string hub, Guid? workflowId) =>
            Allowed(hub, HubPermissions.TaskEnqueue) &&
            (workflowId is null || string.Equals(
                await store.ResolveResourceHubAsync(workflowId.Value, true, ct), hub, StringComparison.Ordinal));

        try
        {
            switch ((method, route))
            {
                case ("POST", "api/hub/workflows"):
                    if (!Allowed(Arg<HubWorkflowStartRequest>()?.HubId, HubPermissions.WorkflowStart)) return Denied();
                    break;
                case ("POST", "api/hub/definitions"):
                    if (Arg<HubDefinitionRegistration>() is not { } definition ||
                        !Allowed(definition.HubId, HubPermissions.DefinitionRegister)) return Denied();
                    if (!HubDefinitionStore.IsNative(definition))
                        return Results.Conflict(new { error = "Tenant isolation requires a native workflow definition" });
                    break;
                case ("POST", "api/hub/activity-registrations"):
                    var body = invocation.Arguments.OfType<JsonElement>().SingleOrDefault();
                    if (body.ValueKind != JsonValueKind.Object) return Results.BadRequest();
                    var hubs = body.EnumerateObject().Where(x => x.Name.Equals("hubId",
                        StringComparison.OrdinalIgnoreCase)).ToArray();
                    if (hubs.Length != 1 || hubs[0].Value.ValueKind != JsonValueKind.String ||
                        !Allowed(hubs[0].Value.GetString(), HubPermissions.ActivityRegister)) return Denied();
                    break;
                case ("POST", "api/hub/hubs/{hub}/events"):
                    if (!Allowed(RouteValue("hub"), HubPermissions.EventPublish)) return Denied();
                    break;
                case ("GET", "api/hub/workflows"):
                case ("GET", "api/hub/workflow-overview"):
                    if (!Allowed(QueryHub(), HubPermissions.MonitorRead)) return Denied();
                    break;
                case ("GET", "api/hub/workflows/{id:guid}"):
                case ("GET", "api/hub/workflows/{id:guid}/history"):
                case ("GET", "api/hub/workflows/{id:guid}/trace"):
                    if (await ResourceHub(true, HubPermissions.WorkflowRead) is null) return Missing();
                    break;
                case ("POST", "api/hub/workflows/{id:guid}/status"):
                    if (await ResourceHub(true, HubPermissions.WorkflowStatus) is null) return Missing();
                    break;
                case ("GET", "api/hub/workflows/{id:guid}/native-runtime"):
                case ("GET", "api/hub/workflows/{id:guid}/runtime"):
                    if (await ResourceHub(true, HubPermissions.WorkflowRuntime) is null) return Missing();
                    break;
                case ("POST", "api/hub/workflows/{id:guid}/native-commits"):
                    if (await ResourceHub(true, HubPermissions.WorkflowCommit) is null) return Missing();
                    if (Arg<HubNativeCommit>() is not { } commit) return Results.BadRequest();
                    Replace(commit, commit with { WorkerId = access.BindWorker(commit.WorkerId) });
                    break;
                case ("POST", "api/hub/tasks"):
                    if (Arg<HubEnqueueRequest>() is not { } enqueue ||
                        enqueue.TaskType is "__workflow__" or "__native_workflow__" ||
                        !await EnqueueAllowed(enqueue.HubId, enqueue.WorkflowId)) return Denied();
                    break;
                case ("POST", "api/hub/affinity-tasks"):
                case ("POST", "api/hub/affinity-tasks/v3"):
                    if (Arg<HubAffinityEnqueueRequest>() is not { } affinity ||
                        !await EnqueueAllowed(affinity.HubId, affinity.WorkflowId)) return Denied();
                    break;
                case ("GET", "api/hub/tasks/{id:guid}"):
                    if (await ResourceHub(false, HubPermissions.TaskRead) is null) return Missing();
                    break;
                case ("POST", "api/hub/workers/tasks:claim"):
                    if (Arg<HubClaimRequest>() is not { } claim || claim.Hubs is not { Length: > 0 } ||
                        claim.Capabilities is null ||
                        claim.Hubs.Any(h => !Allowed(h, HubPermissions.TaskClaim)) ||
                        claim.Capabilities.Any(c => c is null || c.TaskType == "__workflow__" ||
                            !claim.Hubs.Contains(c.HubId, StringComparer.Ordinal)) ||
                        claim.Workflows?.Any(w => w is null || !claim.Hubs.Contains(w.HubId, StringComparer.Ordinal)) == true)
                        return Denied();
                    Replace(claim, claim with { WorkerId = access.BindWorker(claim.WorkerId), TenantScoped = true });
                    break;
                case ("POST", "api/hub/tasks/{id:guid}/heartbeat"):
                    if (await ResourceHub(false, HubPermissions.TaskHeartbeat) is null) return Missing();
                    if (Arg<HubTaskHeartbeatRequest>() is not { } heartbeat) return Results.BadRequest();
                    Replace(heartbeat, heartbeat with { WorkerId = access.BindWorker(heartbeat.WorkerId) });
                    break;
                case ("POST", "api/hub/tasks/{id:guid}/complete"):
                    if (await ResourceHub(false, HubPermissions.TaskComplete) is null) return Missing();
                    if (Arg<HubTaskResultRequest>() is not { } result) return Results.BadRequest();
                    if (result.DirectContinuation is not null) return Denied();
                    Replace(result, result with { WorkerId = access.BindWorker(result.WorkerId) });
                    break;
                case ("POST", "api/hub/tasks/{id:guid}/fail"):
                    if (await ResourceHub(false, HubPermissions.TaskFail) is null) return Missing();
                    if (Arg<HubTaskFailureRequest>() is not { } failure) return Results.BadRequest();
                    Replace(failure, failure with { WorkerId = access.BindWorker(failure.WorkerId) });
                    break;
                case ("GET", "api/hub/matching/owner/{hub}"):
                case ("GET", "api/hub/matching/partitions/{hub}"):
                case ("GET", "api/hub/workers/push-owners/{hub}/{partition:int}"):
                    if (!Allowed(RouteValue("hub"), HubPermissions.TaskClaim)) return Denied();
                    break;
                case ("GET", "api/hub/workers/events"):
                    var requested = QueryHub()?.Split(',', StringSplitOptions.RemoveEmptyEntries |
                        StringSplitOptions.TrimEntries);
                    if (requested is not { Length: > 0 } ||
                        requested.Any(h => !Allowed(h, HubPermissions.TaskClaim))) return Denied();
                    break;
                case ("GET", "api/hub/workers/multiplexed-push/topology"):
                case ("POST", "api/hub/workers/multiplexed-push/topology/{partition:int}"):
                    if (!Allowed(QueryHub(), HubPermissions.TaskClaim)) return Denied();
                    break;
                case ("POST", "api/hub/workers/multiplexed-push/sessions"):
                    if (Arg<HubPushProcessorRegistration>() is not { } registration ||
                        registration.Capabilities is not { Length: > 0 } ||
                        registration.Capabilities.Any(c => c is null ||
                            !Allowed(c.HubId, HubPermissions.TaskClaim) ||
                            c.Tasks?.Any(t => t?.TaskType == "__workflow__") == true)) return Denied();
                    break;
                case ("PUT", "api/hub/workers/multiplexed-push/sessions/{id:guid}/grants"):
                case ("DELETE", "api/hub/workers/multiplexed-push/sessions/{id:guid}"):
                case ("GET", "api/hub/workers/multiplexed-push/sessions/{id:guid}/events"):
                    if (!Guid.TryParse(RouteValue("id"), out var sessionId) ||
                        !http.RequestServices.GetRequiredService<HubMultiplexedPush>()
                            .AllowsSession(sessionId, access)) return Missing();
                    if (method == "PUT" && (Arg<HubPushGrant[]>() is not { } grants ||
                        grants.Any(g => g is null || !Allowed(g.HubId, HubPermissions.TaskClaim))))
                        return Denied();
                    break;
                case ("POST", "api/hub/workers/multiplexed-push/retired"):
                    if (Arg<HubPushGrantRecovery>() is not { } recovery ||
                        recovery.Grant is null || !Allowed(recovery.Grant.HubId, HubPermissions.TaskClaim))
                        return Denied();
                    break;
                // Other transports, global list/diagnostics and any newly added
                // route remain denied until explicitly scoped and reviewed.
                default:
                    return Denied();
            }
        }
        catch (ArgumentException) { return Results.BadRequest(); }
        return await next(invocation);
    }
}
