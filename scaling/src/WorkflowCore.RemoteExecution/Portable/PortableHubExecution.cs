using System.Text.Json;
using System.Text.Json.Serialization;
using WorkflowCore.Hub;

namespace WorkflowCore.RemoteExecution.Portable;

internal sealed record PortableHubRegistration(string HubId, int Partitions, PortableDefinition Definition)
{
    private static readonly JsonSerializerOptions DefinitionJson = new(JsonSerializerDefaults.Web)
    {
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingDefault
    };

    public HubDefinitionRegistration Describe() => new(HubId, Definition.DefinitionId, Definition.Version, Partitions,
        Definition.Steps.Count, JsonSerializer.SerializeToElement(new
        {
            executionMode = "native",
            portableFormatVersion = Definition.FormatVersion,
            definition = JsonSerializer.SerializeToElement(Definition, DefinitionJson),
            steps = Definition.Steps.Select((step, index) => new
            {
                stepId = index,
                kind = step.Kind,
                activityType = step.Activity ?? ""
            })
        }, HubNativeExecutor.JsonOptions));
}

internal static class PortableHubExecution
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web)
    {
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull
    };

    public static HubNativeCommit Decide(PortableDefinition definition, HubNativeRuntime runtime, HubLeasedTask lease,
        string owner, DateTime decisionAt)
    {
        var prior = runtime.Snapshot?.Deserialize<PortableSnapshot>(Json);
        var id = runtime.Id.ToString();
        var input = (runtime.Input.Deserialize<Dictionary<string, JsonElement>>(Json) ?? []);
        var inbox = runtime.Inbox.Select(ParseInbox).ToArray();
        var decision = PortableWorkflow.Decide(definition, new(id, prior, input, inbox, decisionAt));
        var snapshot = decision.Snapshot;
        var pointer = $"{id}:{snapshot.StepIndex}";
        var status = snapshot.Status switch
        {
            "Complete" => "Complete",
            "Failed" => "Terminated",
            _ => "Runnable"
        };

        HubNativeDispatch[] activities = [];
        if (decision.Activity is { } activity)
        {
            var payload = new Dictionary<string, JsonElement>(activity.Input, StringComparer.Ordinal)
            {
                ["__hubContext"] = JsonSerializer.SerializeToElement(new
                {
                    dispatchKey = activity.DispatchKey, workflowId = id, definitionId = runtime.DefinitionId,
                    version = runtime.Version,
                    pointer = new
                    {
                        id = activity.PointerId, stepId = snapshot.StepIndex, retryCount = 0,
                        persistenceKind = "json", eventKind = "json"
                    }
                }, Json)
            };
            activities = [new(activity.DispatchKey, activity.PointerId, snapshot.StepIndex, activity.Name,
                activity.Version, JsonSerializer.SerializeToElement(payload, Json))];
        }

        HubNativeSubscription[] subscriptions = [];
        string[] active = [];
        if (snapshot.Status == "Waiting")
        {
            var step = definition.Steps[snapshot.StepIndex];
            if (step.Kind == "event")
                subscriptions = [new(pointer, step.EventName!, step.EventKey!, runtime.CreatedAt)];
            if (step.Kind == "activity")
                active = [pointer + ":1"];
        }

        HubNativeHistory[] history = [];
        if (prior is null)
            history = [new("WorkflowInitialized", pointer, 0, null, [], 0)];
        else if (snapshot.StepIndex > prior.StepIndex)
            history = [new("StepCompleted", $"{id}:{prior.StepIndex}", prior.StepIndex, null, [], 0)];

        // Unmatched entries target waits that have already finished. Retire
        // them with the accepted decision to avoid awakening an inactive step.
        return new(1, owner, lease.Epoch, runtime.Revision, lease.Id,
            JsonSerializer.SerializeToElement(snapshot, Json), status, snapshot.Status == "Runnable",
            snapshot.WakeAt?.UtcDateTime, inbox.Select(entry => entry.Id).ToArray(), subscriptions, activities, history,
            active, snapshot.WakeAt is not null ? new(pointer, snapshot.StepIndex) : null);
    }

    private static PortableInbox ParseInbox(HubNativeMessage entry)
    {
        if (entry.Kind == "Event")
            return new(entry.Id, entry.PointerId, "event", EventData: entry.Payload);
        if (entry.Kind != "Activity")
            throw new InvalidOperationException("Unknown portable inbox kind");

        var reply = entry.Payload.Deserialize<HubActivityReply>(Json)
            ?? throw new InvalidOperationException("Missing activity result");
        var outputs = reply.Outputs?.Deserialize<Dictionary<string, JsonElement>>(Json);
        return new(entry.Id, entry.PointerId, "activity", reply.DispatchKey, outputs, reply.Error);
    }
}
