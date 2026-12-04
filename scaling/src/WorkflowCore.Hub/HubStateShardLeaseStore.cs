using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;
using Npgsql;

namespace WorkflowCore.Hub;

// Experiment only. Fixed logical topology, independent of matching partition IDs.
// This is ownership of commit admission, not ownership of task execution.
public sealed record HubStateShardLease(int ShardId, string OwnerId, long Epoch);

public sealed class HubStateShardLeaseStore(HubTaskStore tasks)
{
    public const int ShardCount = 64;

    public static int ShardFor(string hub, Guid workflowId)
    {
        var bytes = SHA256.HashData(Encoding.UTF8.GetBytes(hub + "\0" + workflowId.ToString("N")));
        return (int)(BinaryPrimitives.ReadUInt32BigEndian(bytes) % ShardCount);
    }

    // OwnerId must identify a process incarnation, never a stable pod name.
    // Returns null if another live incarnation owns the shard.
    public async Task<HubStateShardLease?> AcquireAsync(int shard, string owner,
        TimeSpan duration, CancellationToken ct)
    {
        if (shard is < 0 or >= ShardCount || string.IsNullOrWhiteSpace(owner) ||
            duration <= TimeSpan.Zero || duration > TimeSpan.FromHours(1))
            throw new ArgumentException("Invalid state shard lease");
        await using var cmd = tasks.DataSource.CreateCommand("""
            INSERT INTO wfc_scale.hub_experimental_state_owner AS current_owner
                (shard_id,owner_id,epoch,lease_until)
            VALUES (@shard,@owner,1,clock_timestamp()+@duration)
            ON CONFLICT (shard_id) DO UPDATE SET
                owner_id=EXCLUDED.owner_id,
                epoch=CASE WHEN current_owner.owner_id=EXCLUDED.owner_id
                               AND current_owner.lease_until>clock_timestamp()
                           THEN current_owner.epoch ELSE current_owner.epoch+1 END,
                lease_until=clock_timestamp()+@duration
            WHERE current_owner.lease_until<=clock_timestamp()
               OR current_owner.owner_id=EXCLUDED.owner_id
            RETURNING epoch
            """);
        cmd.Parameters.AddWithValue("shard", shard);
        cmd.Parameters.AddWithValue("owner", owner);
        cmd.Parameters.AddWithValue("duration", duration);
        var result = await cmd.ExecuteScalarAsync(ct);
        return result is long epoch ? new(shard, owner, epoch) : null;
    }

    internal static async Task<bool> LockOwnerAsync(NpgsqlConnection db, NpgsqlTransaction tx,
        HubStateShardLease owner, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("""
            WITH locked AS MATERIALIZED (
                SELECT lease_until FROM wfc_scale.hub_experimental_state_owner
                WHERE shard_id=@shard AND owner_id=@owner AND epoch=@epoch
                FOR SHARE
            )
            SELECT 1 FROM locked WHERE lease_until>clock_timestamp()
            """, db, tx);
        cmd.Parameters.AddWithValue("shard", owner.ShardId);
        cmd.Parameters.AddWithValue("owner", owner.OwnerId);
        cmd.Parameters.AddWithValue("epoch", owner.Epoch);
        return await cmd.ExecuteScalarAsync(ct) is not null;
    }
}
