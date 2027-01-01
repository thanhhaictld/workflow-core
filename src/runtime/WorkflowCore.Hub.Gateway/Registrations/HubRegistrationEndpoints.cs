using System.Text.Json;
using WorkflowCore.Hub;

namespace WorkflowCore.Hub.Gateway;

internal static class HubRegistrationEndpoints
{
    private static readonly JsonSerializerOptions RegistrationJson = new(JsonSerializerDefaults.Web);
    private static readonly HashSet<string> ActivityRegistrationFields = new(StringComparer.OrdinalIgnoreCase)
        { "hubId", "activityType", "version", "partitions", "contract" };

    internal static void MapRegistrations(this RouteGroupBuilder routes)
    {
        routes.MapGet("/definitions", async (HubWorkflowRegistry registry,
            HubDefinitionStore published, CancellationToken ct) =>
        {
            var remote=await published.DefinitionsAsync(ct);
            return Results.Ok(registry.Describe().Cast<object>().Concat(
                remote.Select(d=> (object)new {
                    d.HubId,d.DefinitionId,d.Version,d.Partitions,d.StepCount,
                    ExecutionMode=d.Metadata.TryGetProperty("executionMode",out var mode)
                        ? mode.GetString() : "remote",
                    Metadata=d.Metadata,
                    Steps=d.Metadata.TryGetProperty("steps",out var steps)
                        ? steps : (JsonElement?)null
                })));
        });
        routes.MapPost("/definitions", async (HubDefinitionRegistration definition,
            HubDefinitionStore store, CancellationToken ct) =>
        {
            try {
                var created=await store.RegisterAsync(definition,ct);
                return created?Results.Created("/api/hub/definitions",new{registered=true}):
                    Results.Ok(new{registered=true});
            }
            catch(ArgumentException ex){return Results.BadRequest(new{error=ex.Message});}
            catch(InvalidOperationException ex){return Results.Conflict(new{error=ex.Message});}
        });
        routes.MapPost("/activity-registrations", async (System.Text.Json.JsonElement body,
            HubDefinitionStore store, HubReadinessBroadcaster readiness, CancellationToken ct) =>
        {
            try {
                if (body.ValueKind != JsonValueKind.Object ||
                    body.EnumerateObject().Any(p => !ActivityRegistrationFields.Contains(p.Name)))
                    return Results.BadRequest(new { error = "Activity registration accepts hubId, activityType, version, partitions and contract" });
                HubActivityRegistration activity;
                try { activity = body.Deserialize<HubActivityRegistration>(RegistrationJson)!; }
                catch (JsonException) { return Results.BadRequest(new { error = "Invalid activity registration" }); }
                var created=await store.RegisterActivityAsync(activity,ct);
                readiness.PublishMatchingHint(activity.HubId, null, 0);
                return created?Results.Created("/api/hub/activity-registrations",new{registered=true}):
                    Results.Ok(new{registered=true});
            }
            catch(ArgumentException ex){return Results.BadRequest(new{error=ex.Message});}
            catch(InvalidOperationException ex){return Results.Conflict(new{error=ex.Message});}
        });
        routes.MapPut("/activity-registrations/capacity", () => Results.Problem(
            "Activity capacity updates are retired", statusCode: StatusCodes.Status410Gone));
    }
}
