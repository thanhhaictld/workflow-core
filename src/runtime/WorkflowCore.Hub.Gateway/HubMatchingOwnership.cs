using System.Collections.Concurrent;
using WorkflowCore.Hub;

namespace WorkflowCore.Hub.Gateway;

/// <summary>
/// PostgreSQL-fenced matching ownership. One-owner-per-Hub remains supported
/// for legacy mode; sharded mode uses independent (hub, matchingPartition)
/// owner leases. Matching ownership never substitutes for task lease fencing.
/// </summary>
public sealed class HubMatchingOwnership : BackgroundService
{
    private readonly HubMatchingLeaseStore _legacy;
    private readonly HubMatchingPartitionLeaseStore _partitions;
    private readonly ILogger<HubMatchingOwnership> _logger;
    private readonly ConcurrentDictionary<string, HubMatchingLease> _owned = new();
    private readonly ConcurrentDictionary<string, byte> _configured = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<(string Hub, int Partition), HubMatchingPartitionLease>
        _partitionOwned = new();
    private readonly HashSet<string> _trustedPeers;
    private readonly string[] _orderedPeers;
    private readonly TimeSpan _leaseDuration = TimeSpan.FromSeconds(8);
    private readonly TimeSpan _renewInterval = TimeSpan.FromSeconds(2);
    // Fixed-size election stripes bound routing state. SQL remains authoritative.
    private readonly SemaphoreSlim[] _elections = Enumerable.Range(0, 64)
        .Select(_ => new SemaphoreSlim(1, 1)).ToArray();
    public bool Enabled { get; }
    public bool CandidateTopology => Enabled &&
        Environment.GetEnvironmentVariable("WFC_HUB_MATCHING_CANDIDATES_ENABLED") is "true" or "1" or "True" && 64 % PartitionCount == 0;
    public bool Sharded => Enabled && (PartitionCount > 1 || CandidateTopology);
    internal event Action<HubMatchingPartitionLease>? PartitionAcquired;
    internal event Action<HubMatchingPartitionLease>? PartitionLost;
    public int PartitionCount { get; }
    public string NodeId { get; }
    public string AdvertiseUrl { get; }

    public HubMatchingOwnership(HubMatchingLeaseStore legacy,
        HubMatchingPartitionLeaseStore partitions,
        ILogger<HubMatchingOwnership> logger)
    {
        _legacy = legacy;
        _partitions = partitions;
        _logger = logger;
        Enabled = Environment.GetEnvironmentVariable("WFC_HUB_MATCHING_ENABLED") is "true" or "1" or "True";
        var rawCount = Environment.GetEnvironmentVariable("WFC_HUB_MATCHING_PARTITIONS");
        if (rawCount is not null && (!int.TryParse(rawCount, out var parsed) ||
            parsed is < 1 or > 64))
            throw new InvalidOperationException("WFC_HUB_MATCHING_PARTITIONS must be 1..64");
        PartitionCount = rawCount is null ? 1 : int.Parse(rawCount);
        var nodeName = Environment.GetEnvironmentVariable("WFC_HUB_MATCHING_NODE_ID") ?? Environment.MachineName;
        // A new Gateway at the same URL must not renew the prior process's
        // generation. A peer can then prove that a lost session can no longer admit.
        NodeId = $"{nodeName[..Math.Min(nodeName.Length, 95)]}:{Guid.NewGuid():N}";
        AdvertiseUrl = (Environment.GetEnvironmentVariable("WFC_HUB_MATCHING_ADVERTISE_URL") ?? "").TrimEnd('/');
        _trustedPeers = (Environment.GetEnvironmentVariable("WFC_HUB_MATCHING_PEERS") ?? "")
            .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Select(p => p.TrimEnd('/'))
            .ToHashSet(StringComparer.Ordinal);
        _orderedPeers = _trustedPeers.OrderBy(x => x, StringComparer.Ordinal).ToArray();
        if (Enabled && (!Uri.TryCreate(AdvertiseUrl, UriKind.Absolute, out var uri) ||
                        uri.Scheme is not ("http" or "https") ||
                        nodeName.Length > 128 || _trustedPeers.Count == 0 ||
                        !_trustedPeers.Contains(AdvertiseUrl) ||
                        _trustedPeers.Any(p => !Uri.TryCreate(p, UriKind.Absolute, out var peer) ||
                                               peer.Scheme is not ("http" or "https"))))
            throw new InvalidOperationException(
                "Matching HA requires trusted WFC_HUB_MATCHING_ADVERTISE_URL and WFC_HUB_MATCHING_PEERS");
    }

    public async Task<HubMatchingLease> ResolveAsync(string hub, CancellationToken ct)
    {
        var lease = await _legacy.AcquireOrReadAsync(hub, NodeId, AdvertiseUrl, _leaseDuration, ct);
        if (lease.OwnerId == NodeId) _owned[hub] = lease;
        else _owned.TryRemove(hub, out _);
        return lease;
    }

    public bool IsLocal(HubMatchingLease lease) =>
        lease.OwnerId == NodeId && lease.LeaseUntil > DateTime.UtcNow;

    public Task<HubMatchingLease?> ReadAsync(string hub, CancellationToken ct) =>
        _legacy.ReadAsync(hub, ct);

    public Task<bool> StillOwnsAsync(string hub, CancellationToken ct) =>
        _owned.TryGetValue(hub, out var lease)
            ? _legacy.OwnsAsync(hub, NodeId, lease.Epoch, ct)
            : Task.FromResult(false);

    // In a healthy two-Hub system different matching partitions prefer
    // different owners. This is an affinity hint, NOT authority; SQL is.
    public string PreferredUrl(int partition) =>
        _orderedPeers[partition % _orderedPeers.Length];

    public async Task<HubMatchingPartitionLease?> ResolvePartitionAsync(
        string hub, int partition, CancellationToken ct)
    {
        ValidatePartition(partition);
        if (!_configured.ContainsKey(hub))
        {
            await _partitions.EnsureConfigAsync(hub, PartitionCount, ct);
            _configured.TryAdd(hub, 0);
        }
        var current = await _partitions.ReadAsync(hub, partition, ct, activeOnly: true);
        if (current is not null)
        {
            TrackPartition(hub, partition, current);
            return current;
        }
        // Let a caller resolve an owner independently from acquiring an unowned shard.
        if (PreferredUrl(partition) != AdvertiseUrl)
            return null;
        return await AcquirePartitionAsync(hub, partition, ct);
    }

    public async Task<HubMatchingPartitionLease> AcquirePartitionAsync(
        string hub, int partition, CancellationToken ct)
    {
        ValidatePartition(partition);
        var gate = _elections[partition];
        await gate.WaitAsync(ct);
        try
        {
            if (!_configured.ContainsKey(hub))
            {
                await _partitions.EnsureConfigAsync(hub, PartitionCount, ct);
                _configured.TryAdd(hub, 0);
            }
            // Followers of a concurrent fallback reuse the winning generation
            // instead of repeatedly issuing election UPSERTs and renewing it.
            var current = await _partitions.ReadAsync(hub, partition, ct, activeOnly: true);
            if (current is not null)
            {
                TrackPartition(hub, partition, current);
                return current;
            }
            var lease = await _partitions.AcquireOrReadAsync(
                hub, partition, PartitionCount, NodeId, AdvertiseUrl, _leaseDuration, ct);
            TrackPartition(hub, partition, lease);
            return lease;
        }
        finally { gate.Release(); }
    }

    public Task<HubMatchingPartitionLease?> ReadPartitionAsync(
        string hub, int partition, CancellationToken ct) =>
        _partitions.ReadAsync(hub, partition, ct);

    public Task<IReadOnlyList<HubMatchingPartitionLease>> ListPartitionsAsync(
        string hub, CancellationToken ct, bool activeOnly = false) => _partitions.ListAsync(hub, ct, activeOnly);

    internal HubMatchingPartitionLease? LocalPartition(string hub, int partition, long epoch) =>
        _partitionOwned.TryGetValue((hub, partition), out var lease) && lease.Epoch == epoch && IsLocal(lease)
            ? lease : null;

    public bool IsLocal(HubMatchingPartitionLease lease) =>
        lease.OwnerId == NodeId && lease.LeaseUntil > DateTime.UtcNow;

    public Task<bool> StillOwnsPartitionAsync(
        string hub, int partition, CancellationToken ct) =>
        _partitionOwned.TryGetValue((hub, partition), out var lease)
            ? _partitions.OwnsAsync(hub, partition, NodeId, lease.Epoch, ct)
            : Task.FromResult(false);

    /// <summary>
    /// Unlike checking just the current local owner, this validates the
    /// exact epoch captured when an SSE stream was registered. Reacquiring
    /// the shard under a newer generation must invalidate the old stream.
    /// </summary>
    public Task<bool> StillOwnsPartitionEpochAsync(
        string hub, int partition, long epoch, CancellationToken ct) =>
        _partitionOwned.TryGetValue((hub, partition), out var lease) && lease.Epoch == epoch
            ? _partitions.OwnsAsync(hub, partition, NodeId, epoch, ct)
            : Task.FromResult(false);

    private void ValidatePartition(int partition)
    {
        if (partition < 0 || partition >= PartitionCount)
            throw new ArgumentException("Matching partition outside configured range");
    }

    private void TrackPartition(string hub, int partition, HubMatchingPartitionLease lease)
    {
        if (lease.OwnerId == NodeId && lease.LeaseUntil > DateTime.UtcNow)
        {
            var changed = !_partitionOwned.TryGetValue((hub, partition), out var prior) || prior.Epoch != lease.Epoch;
            if (changed)
            {
                HubTelemetry.MatchingOwnershipChanges.Add(1,
                    new KeyValuePair<string, object?>("outcome", "acquired"));
                _logger.LogInformation("Matching owner acquired {Hub}/{Partition} on {Node} epoch {Epoch} until {Expiry}",
                    hub, partition, NodeId, lease.Epoch, lease.LeaseUntil);
            }
            _partitionOwned[(hub, partition)] = lease;
            if (changed) PartitionAcquired?.Invoke(lease);
        }
        else ForgetPartition((hub, partition));
    }

    private void ForgetPartition((string Hub, int Partition) key, HubMatchingPartitionLease? observed = null)
    {
        // A slow renewal of generation N must not erase a concurrently acquired
        // generation N+1. SQL fencing rejects N; local tracking must agree.
        HubMatchingPartitionLease? lease = observed;
        var removed = observed is null
            ? _partitionOwned.TryRemove(key, out lease)
            : _partitionOwned.TryRemove(new KeyValuePair<(string Hub, int Partition), HubMatchingPartitionLease>(key, observed));
        if (removed)
        {
            HubTelemetry.MatchingOwnershipChanges.Add(1,
                new KeyValuePair<string, object?>("outcome", "lost"));
            _logger.LogInformation("Matching owner lost {Hub}/{Partition} on {Node} epoch {Epoch}",
                key.Hub, key.Partition, NodeId, lease!.Epoch);
            PartitionLost?.Invoke(lease!);
        }
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!Enabled) return;
        try
        {
            using var timer = new PeriodicTimer(_renewInterval);
            while (await timer.WaitForNextTickAsync(stoppingToken))
            {
                foreach (var (hub, lease) in _owned.ToArray())
                {
                    try
                    {
                        if (await _legacy.RenewAsync(hub, NodeId, lease.Epoch,
                                _leaseDuration, stoppingToken))
                            _owned[hub] = lease with { LeaseUntil = DateTime.UtcNow.Add(_leaseDuration) };
                        else _owned.TryRemove(hub, out _);
                    }
                    catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { return; }
                    catch (Exception ex)
                    {
                        _owned.TryRemove(hub, out _);
                        _logger.LogWarning(ex, "Matching owner lease renewal failed for {Hub}", hub);
                    }
                }
                foreach (var (key, lease) in _partitionOwned.ToArray())
                {
                    try
                    {
                        if (await _partitions.RenewAsync(key.Hub, key.Partition, NodeId,
                                lease.Epoch, _leaseDuration, stoppingToken))
                            _partitionOwned.TryUpdate(key,
                                lease with { LeaseUntil = DateTime.UtcNow.Add(_leaseDuration) }, lease);
                        else ForgetPartition(key, lease);
                    }
                    catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { return; }
                    catch (Exception ex)
                    {
                        ForgetPartition(key, lease);
                        _logger.LogWarning(ex, "Matching partition lease renewal failed for {Hub}/{Partition}",
                            key.Hub, key.Partition);
                    }
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { }
        finally
        {
            // Graceful shutdown makes other replicas eligible immediately.
            // Hard crashes rely on expiry; old owner epochs cannot renew.
            foreach (var (key, lease) in _partitionOwned.ToArray())
            {
                try
                {
                    if(await _partitions.ReleaseAsync(key.Hub, key.Partition, NodeId,
                        lease.Epoch, CancellationToken.None))
                        _logger.LogInformation("MATCHING_GRACEFUL_RELEASE {Hub} {Partition} {Epoch} {Owner}",
                            key.Hub,key.Partition,lease.Epoch,NodeId);
                }
                catch (Exception ex)
                {
                    _logger.LogWarning(ex, "Could not release matching partition {Hub}/{Partition}",
                        key.Hub, key.Partition);
                }
            }
        }
    }
}
