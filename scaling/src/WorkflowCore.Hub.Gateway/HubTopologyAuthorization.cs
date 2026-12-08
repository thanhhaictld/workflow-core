using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using WorkflowCore.Hub;

namespace WorkflowCore.Hub.Gateway;

// The shared Hub bearer token alone grants no placement privileges. An
// independent high-entropy credential binds a session to an exact topology.
// The Hub configuration contains SHA-256 digests, not plaintext credentials.
internal static class HubTopologyAuthorization
{
    internal static HubProcessorTopology? Verify(HubProcessorTopology? advertised, string? credential, string? configuration)
    {
        if (string.IsNullOrEmpty(credential)) return null;
        if (credential.Length is < 32 or > 256 || advertised?.Region is null || string.IsNullOrWhiteSpace(configuration))
            throw new UnauthorizedAccessException("Invalid processor topology credential");
        var digest = SHA256.HashData(Encoding.UTF8.GetBytes(credential));
        Dictionary<string, HubProcessorTopology>? pools;
        try
        {
            pools = JsonSerializer.Deserialize<Dictionary<string, HubProcessorTopology>>(configuration,
                new JsonSerializerOptions(JsonSerializerDefaults.Web));
        }
        catch (JsonException)
        {
            throw new UnauthorizedAccessException("Invalid processor topology configuration");
        }
        if (pools is null || pools.Count > 256)
            throw new UnauthorizedAccessException("Invalid processor topology configuration");
        foreach (var entry in pools)
        {
            if (entry.Key.Length != 64 || entry.Value is null) continue;
            byte[] expected;
            try { expected = Convert.FromHexString(entry.Key); }
            catch (FormatException) { continue; }
            if (!CryptographicOperations.FixedTimeEquals(digest, expected)) continue;
            entry.Value.Validate();
            if (entry.Value.Region == advertised.Region && entry.Value.NodeId == advertised.NodeId &&
                entry.Value.Zone == advertised.Zone &&
                HubAffinityLabels.Contains(entry.Value.Labels, advertised.Labels) &&
                HubAffinityLabels.Contains(advertised.Labels, entry.Value.Labels))
                return entry.Value with { Labels = HubAffinityLabels.Snapshot(entry.Value.Labels) };
        }
        throw new UnauthorizedAccessException("Invalid processor topology credential");
    }
}
