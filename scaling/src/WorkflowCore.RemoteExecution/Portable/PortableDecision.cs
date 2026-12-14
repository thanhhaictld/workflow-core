using System.Text.Json;

namespace WorkflowCore.RemoteExecution.Portable;

public sealed record PortableDefinition(int FormatVersion, string DefinitionId, int Version,
    IReadOnlyList<PortableStep> Steps);

public sealed record PortableStep(string Kind, string? Activity = null, int ActivityVersion = 0,
    IReadOnlyDictionary<string, string>? Inputs = null, IReadOnlyDictionary<string, string>? Outputs = null,
    long DelayMillis = 0, string? EventName = null, string? EventKey = null, string? Destination = null,
    PortableBranch? Branch = null);

public sealed record PortableBranch(string Key, int IfTrue, int IfFalse);

public sealed record PortableSnapshot(int FormatVersion, int StepIndex, string Status,
    IReadOnlyDictionary<string, JsonElement> Data, DateTimeOffset? WakeAt = null, string? Error = null);

public sealed record PortableInbox(long Id, string PointerId, string Kind, string? DispatchKey = null,
    IReadOnlyDictionary<string, JsonElement>? Result = null, string? Error = null, JsonElement EventData = default);

public sealed record PortableRuntime(string WorkflowId, PortableSnapshot? Snapshot,
    IReadOnlyDictionary<string, JsonElement> Input, IReadOnlyList<PortableInbox> Inbox, DateTimeOffset DecisionAt);

public sealed record PortableActivity(string PointerId, string DispatchKey, string Name, int Version,
    IReadOnlyDictionary<string, JsonElement> Input);

public sealed record PortableSubscription(string PointerId, string Name, string Key);

public sealed record PortableDecision(PortableSnapshot Snapshot,
    PortableActivity? Activity = null, PortableSubscription? Subscription = null, long[]? Consumed = null);

/// <summary>Produces one pure decision for a portable definition and persisted runtime.</summary>
public static class PortableWorkflow
{
    public const int FormatVersion = 1;

    public static void Validate(PortableDefinition definition)
    {
        const string prefix = "portable-";
        if (definition.FormatVersion != FormatVersion ||
            !definition.DefinitionId.StartsWith(prefix, StringComparison.Ordinal) ||
            definition.DefinitionId.Length == prefix.Length ||
            definition.Version < 1 || definition.Steps.Count is < 1 or > 128)
            throw new ArgumentException("Invalid portable definition identity or version");

        for (var index = 0; index < definition.Steps.Count; index++)
        {
            var step = definition.Steps[index];
            switch (step.Kind)
            {
                case "activity" when !string.IsNullOrEmpty(step.Activity) && step.ActivityVersion >= 1 &&
                    ValidBindings(step.Inputs, false) && ValidBindings(step.Outputs, true):
                case "timer" when step.DelayMillis is >= 1 and <= 86_400_000:
                case "event" when !string.IsNullOrEmpty(step.EventName) && !string.IsNullOrEmpty(step.EventKey) &&
                    !string.IsNullOrEmpty(step.Destination):
                case "branch" when step.Branch is { } branch && !string.IsNullOrEmpty(branch.Key) &&
                    branch.IfTrue > index && branch.IfTrue <= definition.Steps.Count &&
                    branch.IfFalse > index && branch.IfFalse <= definition.Steps.Count:
                    break;
                default:
                    throw new ArgumentException($"Invalid or unsupported portable step {step.Kind}");
            }
        }
    }

    private static bool ValidBindings(IReadOnlyDictionary<string, string>? bindings, bool requireUniqueDestinations) =>
        bindings is null || (bindings.All(binding => binding.Key.Length > 0 && binding.Value.Length > 0 &&
            !binding.Key.StartsWith("__hub", StringComparison.Ordinal)) &&
            (!requireUniqueDestinations || bindings.Values.Distinct(StringComparer.Ordinal).Count() == bindings.Count));

    public static PortableDecision Decide(PortableDefinition definition, PortableRuntime runtime)
    {
        Validate(definition);
        if (string.IsNullOrEmpty(runtime.WorkflowId) || runtime.DecisionAt == default)
            throw new ArgumentException("Workflow identity and decision time are required");
        if (runtime.Snapshot is null)
            return new(new(FormatVersion, 0, "Runnable", Copy(runtime.Input)));

        var snapshot = runtime.Snapshot;
        if (snapshot.FormatVersion != FormatVersion || snapshot.StepIndex < 0 ||
            snapshot.StepIndex > definition.Steps.Count)
            throw new ArgumentException("Invalid portable snapshot version or step");

        snapshot = snapshot with { Data = Copy(snapshot.Data) };
        if (snapshot.Status is "Complete" or "Failed")
            return new(snapshot);
        if (snapshot.Status is not ("Runnable" or "Waiting") || snapshot.StepIndex == definition.Steps.Count)
            throw new ArgumentException("Invalid nonterminal snapshot");

        var step = definition.Steps[snapshot.StepIndex];
        if (step.Kind == "branch")
            return new(ChooseBranch(snapshot, step.Branch!, definition.Steps.Count));

        var pointer = $"{runtime.WorkflowId}:{snapshot.StepIndex}";
        var dispatch = pointer + ":1";

        if (snapshot.Status == "Runnable")
        {
            snapshot = snapshot with { Status = "Waiting" };
            return step.Kind switch
            {
                "activity" => new(snapshot, Activity: new(pointer, dispatch, step.Activity!, step.ActivityVersion,
                    CopyBindings(step.Inputs, snapshot.Data))),
                "event" => new(snapshot, Subscription: new(pointer, step.EventName!, step.EventKey!)),
                "timer" => new(snapshot with
                {
                    WakeAt = runtime.DecisionAt.ToUniversalTime().AddMilliseconds(step.DelayMillis)
                }),
                _ => throw new ArgumentException("Unsupported portable step")
            };
        }

        if (step.Kind == "timer")
        {
            var deadline = snapshot.WakeAt ?? throw new ArgumentException("Waiting timer has no deadline");
            return new(runtime.DecisionAt < deadline ? snapshot : Advance(snapshot, definition.Steps.Count));
        }

        var inbox = runtime.Inbox.FirstOrDefault(message => message.PointerId == pointer && message.Kind == step.Kind &&
            (step.Kind != "activity" || message.DispatchKey == dispatch));
        if (inbox is null)
            return new(snapshot);
        if (inbox.Id < 1)
            throw new ArgumentException("Invalid portable inbox identity");

        var data = new Dictionary<string, JsonElement>(snapshot.Data, StringComparer.Ordinal);
        if (step.Kind == "event")
        {
            if (inbox.EventData.ValueKind == JsonValueKind.Undefined)
                throw new ArgumentException("Invalid portable event JSON");
            data[step.Destination!] = inbox.EventData.Clone();
        }
        else
        {
            if (!string.IsNullOrEmpty(inbox.Error))
                return Fail(snapshot, inbox.Id, inbox.Error);

            foreach (var (field, destination) in Sorted(step.Outputs))
            {
                if (inbox.Result is null || !inbox.Result.TryGetValue(field, out var value) ||
                    value.ValueKind == JsonValueKind.Undefined)
                    return Fail(snapshot, inbox.Id, $"Activity output \"{field}\" is missing or invalid");
                data[destination] = value.Clone();
            }
        }

        return new(Advance(snapshot with { Data = data }, definition.Steps.Count), Consumed: [inbox.Id]);
    }

    private static PortableSnapshot ChooseBranch(PortableSnapshot snapshot, PortableBranch branch, int stepCount)
    {
        if (snapshot.Status != "Runnable")
            throw new ArgumentException("Portable branch must be runnable");

        return snapshot.Data.GetValueOrDefault(branch.Key).ValueKind switch
        {
            JsonValueKind.True => SetNext(snapshot, branch.IfTrue, stepCount),
            JsonValueKind.False => SetNext(snapshot, branch.IfFalse, stepCount),
            _ => snapshot with { Status = "Failed", WakeAt = null, Error = "branch input must be a JSON boolean" }
        };
    }

    private static PortableSnapshot Advance(PortableSnapshot snapshot, int stepCount) =>
        SetNext(snapshot, snapshot.StepIndex + 1, stepCount);

    private static PortableSnapshot SetNext(PortableSnapshot snapshot, int next, int stepCount) =>
        snapshot with { StepIndex = next, Status = next == stepCount ? "Complete" : "Runnable", WakeAt = null };

    private static PortableDecision Fail(PortableSnapshot snapshot, long inboxId, string error) =>
        new(snapshot with { Status = "Failed", Error = error }, Consumed: [inboxId]);

    private static IEnumerable<KeyValuePair<string, string>> Sorted(IReadOnlyDictionary<string, string>? bindings) =>
        bindings?.OrderBy(binding => binding.Key, StringComparer.Ordinal) ?? Enumerable.Empty<KeyValuePair<string, string>>();

    private static Dictionary<string, JsonElement> Copy(IReadOnlyDictionary<string, JsonElement> source) =>
        source.ToDictionary(entry => entry.Key, entry => entry.Value.Clone(), StringComparer.Ordinal);

    private static Dictionary<string, JsonElement> CopyBindings(IReadOnlyDictionary<string, string>? bindings,
        IReadOnlyDictionary<string, JsonElement> data)
    {
        var values = new Dictionary<string, JsonElement>(StringComparer.Ordinal);
        foreach (var (field, key) in Sorted(bindings))
        {
            if (!data.TryGetValue(key, out var value))
                throw new ArgumentException($"Activity input \"{key}\" is missing");
            values.Add(field, value.Clone());
        }
        return values;
    }
}
