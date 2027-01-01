using WorkflowCore.Scaling.PostgreSQL;

namespace WorkflowCore.Scaling.Api;

internal static class EventsEndpoints
{
    public static void MapEventsEndpoints(this WebApplication app)
    {
        app.MapPost("/api/events", PublishEvent);

        async Task<IResult> PublishEvent(PublishRequest request, HttpContext http,
    DistributedWorkflowEngine engine, CancellationToken ct)
        {
            if (string.IsNullOrWhiteSpace(request.Name) || string.IsNullOrWhiteSpace(request.Key))
                return Results.BadRequest("name and key are required");
            var idempotencyKey = http.Request.Headers["Idempotency-Key"].FirstOrDefault();
            var id = await engine.PublishEventAsync(request.Name, request.Key, request.Value,
                idempotencyKey: idempotencyKey, ct: ct);
            return Results.Accepted($"/api/events/{id}", new { eventId = id });
        }
    }
}

public sealed record PublishRequest(string Name, string Key, string? Value);
