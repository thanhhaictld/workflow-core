using System.Security.Cryptography;
using System.Text;

namespace WorkflowCore.Hub.Gateway;

/// <summary>
/// Adapter supplied by the host after trusted authentication and authorization.
/// Never implement this by reading an unverified token or caller-supplied headers.
/// Returning null means unauthenticated. No identity provider is bundled here.
/// </summary>
public interface IHubAccessContextResolver
{
    ValueTask<HubAccessContext?> ResolveAsync(HttpContext context, CancellationToken ct);
}

public sealed class HubAccessContext
{
    private readonly Dictionary<string, HashSet<string>> _permissions = new(StringComparer.Ordinal);

    // PrincipalId must be a stable, globally unambiguous identity (including
    // issuer/realm); distinct processor security principals must not share it.
    public HubAccessContext(string principalId, IEnumerable<(string Hub, string Permission)> grants)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(principalId);
        PrincipalId = principalId;
        foreach (var (hub, permission) in grants)
        {
            if (string.IsNullOrWhiteSpace(hub) || hub.Length > 80 || hub == "*" ||
                string.IsNullOrWhiteSpace(permission) || permission == "*")
                throw new ArgumentException("Invalid explicit Hub grant");
            if (!_permissions.TryGetValue(hub, out var permissions))
                _permissions.Add(hub, permissions = new(StringComparer.Ordinal));
            permissions.Add(permission);
        }
    }

    public string PrincipalId { get; }
    public bool Allows(string? hub, string permission) =>
        hub is not null && _permissions.TryGetValue(hub, out var permissions) &&
        permissions.Contains(permission);

    // Stable across Hub replica failover. Raw worker IDs remain client protocol
    // identifiers, not authenticated identities. Domain-separate and hash both
    // inputs to prevent delimiter ambiguity or exceeding the existing DB limit.
    private string OwnerPrefix => "auth:" + Convert.ToHexString(SHA256.HashData(
        Encoding.UTF8.GetBytes(PrincipalId))) + ":";

    public string BindWorker(string workerId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(workerId);
        if (workerId.Length > 128) throw new ArgumentException("Invalid worker ID");
        return OwnerPrefix + Convert.ToHexString(SHA256.HashData(
            Encoding.UTF8.GetBytes(workerId)).AsSpan(0, 16));
    }

    public string LeaseOwnerPrefix => OwnerPrefix;
}

public static class HubPermissions
{
    public const string WorkflowStart = "workflow.start";
    public const string WorkflowRead = "workflow.read";
    public const string WorkflowStatus = "workflow.status";
    public const string WorkflowRuntime = "workflow.runtime";
    public const string WorkflowCommit = "workflow.commit";
    public const string EventPublish = "event.publish";
    public const string TaskEnqueue = "task.enqueue";
    public const string TaskRead = "task.read";
    public const string TaskClaim = "task.claim";
    public const string TaskHeartbeat = "task.heartbeat";
    public const string TaskComplete = "task.complete";
    public const string TaskFail = "task.fail";
    public const string DefinitionRegister = "definition.register";
    public const string ActivityRegister = "activity.register";
    public const string MonitorRead = "monitor.read";
}
