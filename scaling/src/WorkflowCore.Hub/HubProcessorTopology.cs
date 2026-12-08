using System.Collections.ObjectModel;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace WorkflowCore.Hub;

/// <summary>
/// Advertised execution location, independent of the ephemeral processor and
/// session identities. This is descriptive metadata, not proof of location.
/// </summary>
public sealed record HubProcessorTopology(string? Region = null, string? NodeId = null, string? Zone = null)
{
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public IReadOnlyDictionary<string, string>? Labels { get; init; }

    public static HubProcessorTopology? FromEnvironment()
    {
        var region = Environment.GetEnvironmentVariable("WFC_PROCESSOR_REGION");
        var node = Environment.GetEnvironmentVariable("WFC_PROCESSOR_NODE_ID");
        var zone = Environment.GetEnvironmentVariable("WFC_PROCESSOR_ZONE");
        var labelsJson = Environment.GetEnvironmentVariable("WFC_PROCESSOR_LABELS");
        var labels = string.IsNullOrWhiteSpace(labelsJson) ? null :
            JsonSerializer.Deserialize<Dictionary<string, string>>(labelsJson);
        return region is null && node is null && zone is null && labels is null ? null :
            new HubProcessorTopology(region, node, zone) { Labels = HubAffinityLabels.Snapshot(labels) };
    }

    public void Validate()
    {
        ValidateIdentifier(Region, nameof(Region));
        ValidateIdentifier(NodeId, nameof(NodeId));
        ValidateIdentifier(Zone, nameof(Zone));
        HubAffinityLabels.Validate(Labels);
        if (Region is null && (NodeId is not null || Zone is not null || Labels is { Count: > 0 }))
            throw new ArgumentException("Processor node and zone require a region");
    }

    internal static void ValidateIdentifier(string? value, string name)
    {
        if (value is null) return;
        if (value.Length is < 1 or > 128 ||
            value.Any(c => !(char.IsAsciiLetterOrDigit(c) || c is '-' or '_' or '.')))
            throw new ArgumentException("Topology identifiers must contain 1–128 ASCII letters, digits, hyphens, underscores or periods", name);
    }
}

/// <summary>
/// Required placement semantics for the subsequent durable affinity rollout.
/// A node is region-scoped. Missing advertised topology cannot satisfy a
/// constraint. This predicate is not a lease or authorization decision.
/// </summary>
public sealed record HubProcessorAffinity(string? RequiredRegion = null, string? RequiredNodeId = null)
{
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? PreferredRegion { get; init; }
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? PreferredNodeId { get; init; }
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public IReadOnlyDictionary<string, string>? RequiredLabels { get; init; }
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public int? FallbackAfterSeconds { get; init; }

    [JsonIgnore]
    public bool HasExtendedPolicy => PreferredRegion is not null || PreferredNodeId is not null ||
        RequiredLabels is { Count: > 0 } || FallbackAfterSeconds is not null;
    [JsonIgnore]
    public bool HasConstraints => RequiredRegion is not null || RequiredNodeId is not null || HasExtendedPolicy;
    [JsonIgnore]
    public int? EffectiveFallbackSeconds => PreferredRegion is null ? null : FallbackAfterSeconds ?? 30;
    public void Validate()
    {
        HubProcessorTopology.ValidateIdentifier(RequiredRegion, nameof(RequiredRegion));
        HubProcessorTopology.ValidateIdentifier(RequiredNodeId, nameof(RequiredNodeId));
        if (RequiredRegion is null && RequiredNodeId is not null)
            throw new ArgumentException("Required node affinity must include a region");
        HubProcessorTopology.ValidateIdentifier(PreferredRegion, nameof(PreferredRegion));
        HubProcessorTopology.ValidateIdentifier(PreferredNodeId, nameof(PreferredNodeId));
        HubAffinityLabels.Validate(RequiredLabels);
        if (PreferredNodeId is not null && PreferredRegion is null)
            throw new ArgumentException("Preferred node affinity must include a region");
        if (FallbackAfterSeconds is < 0 or > 86400 ||
            (FallbackAfterSeconds is not null && PreferredRegion is null))
            throw new ArgumentException("Fallback requires preferred placement and must be between 0 and 86400 seconds");
        if (RequiredRegion is not null && PreferredRegion is not null && RequiredRegion != PreferredRegion ||
            RequiredNodeId is not null && PreferredNodeId is not null && RequiredNodeId != PreferredNodeId)
            throw new ArgumentException("Preferred placement conflicts with required placement");
    }

    public bool Matches(HubProcessorTopology? topology)
    {
        Validate();
        if (RequiredRegion is null && RequiredNodeId is null && RequiredLabels is not { Count: > 0 }) return true;
        if (topology is null) return false;
        topology.Validate();
        return (RequiredRegion is null || string.Equals(RequiredRegion, topology.Region, StringComparison.Ordinal)) &&
            (RequiredNodeId is null || string.Equals(RequiredNodeId, topology.NodeId, StringComparison.Ordinal)) &&
            HubAffinityLabels.Contains(topology.Labels, RequiredLabels);
    }

    public bool Prefers(HubProcessorTopology? topology) =>
        PreferredRegion is not null && topology is not null &&
        string.Equals(PreferredRegion, topology.Region, StringComparison.Ordinal) &&
        (PreferredNodeId is null || string.Equals(PreferredNodeId, topology.NodeId, StringComparison.Ordinal));

    internal bool Eligible(HubProcessorTopology? topology, DateTimeOffset? fallbackAt, DateTimeOffset now) =>
        Matches(topology) && (PreferredRegion is null || Prefers(topology) ||
            (fallbackAt.HasValue && now >= fallbackAt.Value));
}

/// <summary>Ordinal, bounded processor labels. Values are not authorization until
/// the Gateway verifies the independently configured pool credential.</summary>
internal static class HubAffinityLabels
{
    internal static void Validate(IReadOnlyDictionary<string, string>? labels)
    {
        if (labels is null) return;
        if (labels.Count > 8) throw new ArgumentException("At most eight processor labels are supported");
        foreach (var pair in labels)
        {
            if (string.IsNullOrEmpty(pair.Key) || pair.Key.Length > 32 ||
                string.IsNullOrEmpty(pair.Value) || pair.Value.Length > 64)
                throw new ArgumentException("Label keys and values must contain 1–32 and 1–64 characters");
            HubProcessorTopology.ValidateIdentifier(pair.Key, "label key");
            HubProcessorTopology.ValidateIdentifier(pair.Value, "label value");
        }
    }

    internal static IReadOnlyDictionary<string, string>? Snapshot(IReadOnlyDictionary<string, string>? labels)
    {
        Validate(labels);
        return labels is null || labels.Count == 0 ? null :
            new ReadOnlyDictionary<string, string>(labels.ToDictionary(x => x.Key, x => x.Value, StringComparer.Ordinal));
    }

    internal static bool Contains(IReadOnlyDictionary<string, string>? actual, IReadOnlyDictionary<string, string>? required) =>
        required is null || required.Count == 0 || actual is not null && required.All(pair =>
            actual.Any(x => string.Equals(x.Key, pair.Key, StringComparison.Ordinal) &&
                string.Equals(x.Value, pair.Value, StringComparison.Ordinal)));

    internal static string? ToJson(IReadOnlyDictionary<string, string>? labels) =>
        labels is { Count: > 0 } ? JsonSerializer.Serialize(labels) : null;

    internal static IReadOnlyDictionary<string, string>? FromJson(string? json) =>
        json is null ? null : Snapshot(JsonSerializer.Deserialize<Dictionary<string, string>>(json));
}
