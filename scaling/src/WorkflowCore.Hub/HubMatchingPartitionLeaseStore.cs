using Npgsql;
using NpgsqlTypes;

namespace WorkflowCore.Hub;

/// <summary>
/// Matching ownership is ephemeral and may be reacquired after a crash.
/// A monotonic ownership epoch fences stale renewals; task leases and activity
/// ordering are separately enforced in HubTaskStore.
/// </summary>
public sealed record HubMatchingPartitionLease(string HubId, int Partition,
    string OwnerId, string OwnerUrl, long Epoch, DateTime LeaseUntil);

public sealed class HubMatchingPartitionLeaseStore(HubTaskStore tasks)
{
    private NpgsqlDataSource Source => tasks.DataSource;

    /// <summary>
    /// Locks and validates a captured matching-owner generation for a short
    /// admission transaction. Keep the transaction open through the task
    /// update and history commit. Concurrent admissions use compatible SHARE
    /// locks; owner takeover/release waits for them. A task still needs its
    /// independent fenced lease. This does not replace a task execution lease.
    /// </summary>
    public static async Task<bool> LockOwnerForAdmissionAsync(NpgsqlConnection db,
        NpgsqlTransaction transaction, HubMatchingPartitionLease captured,
        int partitionCount, CancellationToken ct)
    {
        var started = System.Diagnostics.Stopwatch.GetTimestamp();
        try
        {
        await using var cmd = new NpgsqlCommand("""
            WITH locked_owner AS MATERIALIZED (
                SELECT o.lease_until FROM wfc_scale.hub_matching_partition_owner o
                JOIN wfc_scale.hub_matching_partition_config c ON c.hub_id=o.hub_id
                WHERE o.hub_id=@hub AND o.matching_partition=@partition
                  AND c.partition_count=@count AND o.owner_id=@owner AND o.epoch=@epoch
                -- Multiple independent task admissions may share the same
                -- owner generation. Takeover and renewal update this row and
                -- therefore wait until these admitted leases have committed.
                -- Never use an unlocked generation check here.
                FOR SHARE OF o
            )
            SELECT 1 FROM locked_owner WHERE lease_until>clock_timestamp()
            """, db, transaction);
        cmd.Parameters.AddWithValue("hub", captured.HubId);
        cmd.Parameters.AddWithValue("partition", captured.Partition);
        cmd.Parameters.AddWithValue("count", partitionCount);
        cmd.Parameters.AddWithValue("owner", captured.OwnerId);
        cmd.Parameters.AddWithValue("epoch", captured.Epoch);
        return await cmd.ExecuteScalarAsync(ct) is not null;
        }
        finally
        {
            HubTelemetry.CandidateOwnerFenceWait.Record(
                System.Diagnostics.Stopwatch.GetElapsedTime(started).TotalSeconds);
        }
    }

    // Each matching generation is independent. Lock in partition order and
    // validate expiry only after obtaining all locks; no unlocked takeover gap.
    internal static async Task<int[]> InvalidOwnersForAdmissionAsync(NpgsqlConnection db,
        NpgsqlTransaction tx, IReadOnlyList<HubMatchingPartitionLease> owners,
        int partitionCount, bool takeLocks, CancellationToken ct)
    {
        var started=System.Diagnostics.Stopwatch.GetTimestamp();
        try
        {
            await using var cmd=new NpgsqlCommand("""
                WITH captured AS MATERIALIZED (
                    SELECT * FROM unnest(@partitions::integer[],@epochs::bigint[]) AS x(partition,epoch)
                ), locked_owner AS MATERIALIZED (
                    SELECT o.matching_partition,o.lease_until
                    FROM captured x
                    JOIN wfc_scale.hub_matching_partition_owner o
                      ON o.hub_id=@hub AND o.matching_partition=x.partition AND o.epoch=x.epoch
                    JOIN wfc_scale.hub_matching_partition_config c ON c.hub_id=o.hub_id
                    WHERE c.partition_count=@count AND o.owner_id=@owner
                    ORDER BY o.matching_partition
                    """ + (takeLocks ? " FOR SHARE OF o " : "") + """
                )
                SELECT matching_partition FROM locked_owner WHERE lease_until>clock_timestamp()
                """,db,tx);
            cmd.Parameters.AddWithValue("hub",owners[0].HubId);
            cmd.Parameters.AddWithValue("owner",owners[0].OwnerId);
            cmd.Parameters.AddWithValue("count",partitionCount);
            cmd.Parameters.AddWithValue("partitions",owners.Select(o=>o.Partition).ToArray());
            cmd.Parameters.AddWithValue("epochs",owners.Select(o=>o.Epoch).ToArray());
            var valid=new HashSet<int>();
            await using var reader=await cmd.ExecuteReaderAsync(ct);
            while(await reader.ReadAsync(ct))valid.Add(reader.GetInt32(0));
            return owners.Where(o=>!valid.Contains(o.Partition)).Select(o=>o.Partition).ToArray();
        }
        finally
        {
            HubTelemetry.CandidateOwnerFenceWait.Record(
                System.Diagnostics.Stopwatch.GetElapsedTime(started).TotalSeconds);
        }
    }

    public async Task EnsureConfigAsync(string hub, int count, CancellationToken ct)
    {
        if (string.IsNullOrWhiteSpace(hub) || hub.Length > 80 ||
            count is < 1 or > 64)
            throw new ArgumentException("Invalid matching partition configuration");
        await using var cmd = Source.CreateCommand("""
            INSERT INTO wfc_scale.hub_matching_partition_config AS c (hub_id, partition_count)
            VALUES (@hub,@count)
            ON CONFLICT (hub_id) DO UPDATE
                SET partition_count=EXCLUDED.partition_count
            WHERE c.partition_count=EXCLUDED.partition_count
            RETURNING partition_count
            """);
        cmd.Parameters.AddWithValue("hub", hub);
        cmd.Parameters.AddWithValue("count", count);
        if (await cmd.ExecuteScalarAsync(ct) is null)
            throw new InvalidOperationException(
                $"Matching partition count mismatch for hub '{hub}'. " +
                "Coordinate topology migration; never silently remap live task queues.");
    }

    public async Task<HubMatchingPartitionLease> AcquireOrReadAsync(
        string hub, int partition, int count, string nodeId, string nodeUrl,
        TimeSpan duration, CancellationToken ct)
    {
        Validate(partition, count, nodeId, nodeUrl, duration);
        await EnsureConfigAsync(hub, count, ct);
        await using var cmd = Source.CreateCommand("""
            INSERT INTO wfc_scale.hub_matching_partition_owner AS current_owner
                (hub_id,matching_partition,owner_id,owner_url,epoch,lease_until)
            VALUES (@hub,@partition,@owner,@url,1,clock_timestamp()+@duration)
            ON CONFLICT (hub_id,matching_partition) DO UPDATE SET
                owner_id=EXCLUDED.owner_id,
                owner_url=EXCLUDED.owner_url,
                epoch=CASE WHEN current_owner.owner_id=EXCLUDED.owner_id
                                 AND current_owner.lease_until>clock_timestamp()
                           THEN current_owner.epoch
                           ELSE current_owner.epoch+1 END,
                lease_until=clock_timestamp()+@duration,
                updated_at=clock_timestamp()
            WHERE current_owner.lease_until<=clock_timestamp()
               OR current_owner.owner_id=EXCLUDED.owner_id
            RETURNING hub_id,matching_partition,owner_id,owner_url,epoch,lease_until
            """);
        cmd.Parameters.AddWithValue("hub", hub);
        cmd.Parameters.AddWithValue("partition", partition);
        cmd.Parameters.AddWithValue("owner", nodeId);
        cmd.Parameters.AddWithValue("url", nodeUrl);
        cmd.Parameters.Add("duration", NpgsqlDbType.Interval).Value = duration;
        await using (var reader = await cmd.ExecuteReaderAsync(ct))
        {
            if (await reader.ReadAsync(ct)) return Read(reader);
        }
        return await ReadAsync(hub, partition, ct) ??
            throw new InvalidOperationException("Matching partition owner disappeared during election");
    }

    public async Task<HubMatchingPartitionLease?> ReadAsync(
        string hub, int partition, CancellationToken ct, bool activeOnly = false)
    {
        await using var cmd = Source.CreateCommand("""
            SELECT hub_id,matching_partition,owner_id,owner_url,epoch,lease_until
            FROM wfc_scale.hub_matching_partition_owner
            WHERE hub_id=@hub AND matching_partition=@partition
              AND (NOT @active_only OR lease_until>clock_timestamp())
            """);
        cmd.Parameters.AddWithValue("hub", hub);
        cmd.Parameters.AddWithValue("partition", partition);
        cmd.Parameters.AddWithValue("active_only", activeOnly);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        return await reader.ReadAsync(ct) ? Read(reader) : null;
    }

    public async Task<IReadOnlyList<HubMatchingPartitionLease>> ListAsync(
        string hub, CancellationToken ct, bool activeOnly = false)
    {
        await using var cmd = Source.CreateCommand("""
            SELECT hub_id,matching_partition,owner_id,owner_url,epoch,lease_until
            FROM wfc_scale.hub_matching_partition_owner
            WHERE hub_id=@hub AND (NOT @active_only OR lease_until>clock_timestamp())
            ORDER BY matching_partition
            """);
        cmd.Parameters.AddWithValue("hub", hub);
        cmd.Parameters.AddWithValue("active_only", activeOnly);
        var leases = new List<HubMatchingPartitionLease>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct)) leases.Add(Read(reader));
        return leases;
    }

    internal async Task<bool> IsPushGrantRetiredAsync(HubPushGrantRecovery recovery,
        bool admissionStopped, CancellationToken ct)
    {
        var grant = recovery.Grant;
        await using var db = await Source.OpenConnectionAsync(ct);
        await using var tx = await db.BeginTransactionAsync(ct);
        // Drain transactions that acquired the owner fence, including when a
        // caller lost the result of COMMIT. Read leases in a fresh snapshot
        // after acquiring the lock. An expired generation cannot renew.
        await using var fence = new NpgsqlCommand("""
            WITH locked_owner AS MATERIALIZED (
                SELECT owner_id, epoch, lease_until
                FROM wfc_scale.hub_matching_partition_owner
                WHERE hub_id=@hub AND matching_partition=@partition
                FOR UPDATE
            )
            SELECT NOT EXISTS (
                SELECT 1 FROM locked_owner
                WHERE owner_id=@owner AND epoch=@epoch AND lease_until>clock_timestamp()
            )
            """, db, tx);
        fence.Parameters.AddWithValue("hub", grant.HubId);
        fence.Parameters.AddWithValue("partition", grant.Partition);
        fence.Parameters.AddWithValue("owner", recovery.Session.OwnerId);
        fence.Parameters.AddWithValue("epoch", grant.OwnerEpoch);
        if (await fence.ExecuteScalarAsync(ct) is not true && !admissionStopped) return false;
        await using var leases = new NpgsqlCommand("""
            WITH locked_leases AS MATERIALIZED (
                SELECT lease_until FROM wfc_scale.hub_task
                WHERE hub_id=@hub AND state=1 AND owner=@worker
                FOR UPDATE
            )
            SELECT NOT EXISTS (SELECT 1 FROM locked_leases WHERE lease_until>clock_timestamp())
            """, db, tx);
        leases.Parameters.AddWithValue("hub", grant.HubId);
        leases.Parameters.AddWithValue("worker", recovery.LeaseOwner);
        return await leases.ExecuteScalarAsync(ct) is true;
    }

    public async Task<bool> RenewAsync(
        string hub, int partition, string nodeId, long epoch,
        TimeSpan duration, CancellationToken ct)
    {
        var started = System.Diagnostics.Stopwatch.GetTimestamp();
        try
        {
        await using var cmd = Source.CreateCommand("""
            UPDATE wfc_scale.hub_matching_partition_owner
            SET lease_until=clock_timestamp()+@duration,updated_at=clock_timestamp()
            WHERE hub_id=@hub AND matching_partition=@partition
              AND owner_id=@owner AND epoch=@epoch AND lease_until>clock_timestamp()
            """);
        cmd.Parameters.AddWithValue("hub", hub);
        cmd.Parameters.AddWithValue("partition", partition);
        cmd.Parameters.AddWithValue("owner", nodeId);
        cmd.Parameters.AddWithValue("epoch", epoch);
        cmd.Parameters.Add("duration", NpgsqlDbType.Interval).Value = duration;
        return await cmd.ExecuteNonQueryAsync(ct) == 1;
        }
        finally
        {
            HubTelemetry.CandidateOwnerRenewalDuration.Record(
                System.Diagnostics.Stopwatch.GetElapsedTime(started).TotalSeconds);
        }
    }

    public async Task<bool> OwnsAsync(
        string hub, int partition, string nodeId, long epoch, CancellationToken ct)
    {
        await using var cmd = Source.CreateCommand("""
            SELECT 1 FROM wfc_scale.hub_matching_partition_owner
            WHERE hub_id=@hub AND matching_partition=@partition
              AND owner_id=@owner AND epoch=@epoch AND lease_until>clock_timestamp()
            """);
        cmd.Parameters.AddWithValue("hub", hub);
        cmd.Parameters.AddWithValue("partition", partition);
        cmd.Parameters.AddWithValue("owner", nodeId);
        cmd.Parameters.AddWithValue("epoch", epoch);
        return await cmd.ExecuteScalarAsync(ct) is not null;
    }

    public async Task<bool> ReleaseAsync(
        string hub, int partition, string nodeId, long epoch, CancellationToken ct)
    {
        await using var cmd = Source.CreateCommand("""
            UPDATE wfc_scale.hub_matching_partition_owner
            SET lease_until=clock_timestamp(),updated_at=clock_timestamp()
            WHERE hub_id=@hub AND matching_partition=@partition
              AND owner_id=@owner AND epoch=@epoch
            """);
        cmd.Parameters.AddWithValue("hub", hub);
        cmd.Parameters.AddWithValue("partition", partition);
        cmd.Parameters.AddWithValue("owner", nodeId);
        cmd.Parameters.AddWithValue("epoch", epoch);
        return await cmd.ExecuteNonQueryAsync(ct) == 1;
    }

    private static void Validate(int partition, int count,
        string nodeId, string nodeUrl, TimeSpan duration)
    {
        if (count is < 1 or > 64 || partition < 0 || partition >= count ||
            string.IsNullOrWhiteSpace(nodeId) || nodeId.Length > 128 ||
            !Uri.TryCreate(nodeUrl, UriKind.Absolute, out var endpoint) ||
            endpoint.Scheme is not ("http" or "https") ||
            duration <= TimeSpan.Zero || duration > TimeSpan.FromMinutes(1))
            throw new ArgumentException("Invalid matching partition lease parameters");
    }

    private static HubMatchingPartitionLease Read(NpgsqlDataReader r) =>
        new(r.GetString(0),r.GetInt32(1),r.GetString(2),r.GetString(3),
            r.GetInt64(4),r.GetDateTime(5));
}
