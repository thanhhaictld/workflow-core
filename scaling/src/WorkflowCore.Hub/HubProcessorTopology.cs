namespace WorkflowCore.Hub;

/// <summary>
/// Advertised execution location, independent of the ephemeral processor and
/// session identities. This is descriptive metadata, not proof of location.
/// </summary>
public sealed record HubProcessorTopology(string? Region = null, string? NodeId = null, string? Zone = null)
{
    public static HubProcessorTopology? FromEnvironment()
    {
        var region = Environment.GetEnvironmentVariable("WFC_PROCESSOR_REGION");
        var node = Environment.GetEnvironmentVariable("WFC_PROCESSOR_NODE_ID");
        var zone = Environment.GetEnvironmentVariable("WFC_PROCESSOR_ZONE");
        return region is null && node is null && zone is null ? null : new(region, node, zone);
    }

    public void Validate()
    {
        ValidateIdentifier(Region, nameof(Region));
        ValidateIdentifier(NodeId, nameof(NodeId));
        ValidateIdentifier(Zone, nameof(Zone));
        if (Region is null && (NodeId is not null || Zone is not null))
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
    public void Validate()
    {
        HubProcessorTopology.ValidateIdentifier(RequiredRegion, nameof(RequiredRegion));
        HubProcessorTopology.ValidateIdentifier(RequiredNodeId, nameof(RequiredNodeId));
        if (RequiredRegion is null && RequiredNodeId is not null)
            throw new ArgumentException("Required node affinity must include a region");
    }

    public bool Matches(HubProcessorTopology? topology)
    {
        Validate();
        if (RequiredRegion is null && RequiredNodeId is null) return true;
        if (topology is null) return false;
        topology.Validate();
        return (RequiredRegion is null || string.Equals(RequiredRegion, topology.Region, StringComparison.Ordinal)) &&
            (RequiredNodeId is null || string.Equals(RequiredNodeId, topology.NodeId, StringComparison.Ordinal));
    }
}
