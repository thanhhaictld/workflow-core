using System.Text.Json;

namespace WorkflowCore.Hub.Client.Contracts;

// Mirror the Hub REST requests until we generate SDK models from OpenAPI.
// HubClientContractTests compares these JSON schemas with the server definitions.

public sealed record HubWorkflowStartRequest(string HubId, string DefinitionId,
    int Version, JsonElement Input, string? IdempotencyKey = null,
    string? RunId = null);

public sealed record HubNativeEvent(string EventName, string EventKey, JsonElement Data,
    string IdempotencyKey, DateTime? EffectiveAt = null);

public sealed record HubNativeStatusChange(string Status, string IdempotencyKey);
