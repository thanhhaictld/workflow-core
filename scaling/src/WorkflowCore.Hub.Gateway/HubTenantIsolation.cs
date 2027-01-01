using System.Text.Json;
using Microsoft.AspNetCore.Routing;
using WorkflowCore.Hub;

namespace WorkflowCore.Hub.Gateway;

/// <summary>Provider-neutral, fail-closed public Hub boundary. Legacy development
/// mode bypasses this filter; it must never be used for tenant-facing traffic.</summary>
internal static class HubTenantIsolation
{
    private static readonly object AccessKey = new();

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
            return Allowed(hub, permission) ? hub : null;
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
                    if (!Allowed(Arg<HubDefinitionRegistration>()?.HubId, HubPermissions.DefinitionRegister)) return Denied();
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
                case ("POST", "api/hub/tasks"):
                    if (Arg<HubEnqueueRequest>() is not { } enqueue ||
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
