using Npgsql;
using WorkflowCore.Hub;
using Xunit;

namespace WorkflowCore.Scaling.PostgreSQL.Tests;

public sealed class HubProcessorAffinityPersistenceTests
{
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task RequiredPlacementIsDurableAndLegacyClaimsCannotBypassIt(bool batch, bool split)
    {
        var database = Environment.GetEnvironmentVariable("WFC_TEST_PG")
            ?? throw new InvalidOperationException("WFC_TEST_PG is required for affinity persistence tests");
        var hub = "affinity-p2-" + Guid.NewGuid().ToString("N");
        var id = Guid.NewGuid();
        await using var db = new NpgsqlConnection(database);
        await db.OpenAsync();
        async Task Execute(string sql)
        {
            await using var cmd = new NpgsqlCommand(sql, db);
            cmd.Parameters.AddWithValue("id", id);
            cmd.Parameters.AddWithValue("hub", hub);
            await cmd.ExecuteNonQueryAsync();
        }
        try
        {
            await Execute("""
                INSERT INTO wfc_scale.hub_task(id,hub_id,partition_id,task_type,task_version,payload)
                VALUES (@id,@hub,0,'activity',1,'{}')
                """);
            await using var tasks = new HubTaskStore(database, enableUnconstrainedBatchClaims: batch,
                enableSplitBatchClaimCandidates: split);
            var reader = new HubCandidateReader(tasks);
            var horizon = await reader.CaptureHorizonAsync(hub, 0, 64, default);
            Assert.Null(Assert.Single((await reader.ReadPageAsync(hub, 0, HubCandidateStream.Ready, horizon, null, 8, 4096, default)).Items).Affinity);
            Assert.Null(Assert.Single((await reader.HydrateAsync(hub, 0, 64, [id], 4096, default)).Items).Affinity);
            var malformed = await Assert.ThrowsAsync<PostgresException>(() =>
                Execute("UPDATE wfc_scale.hub_task SET required_node_id='node-01' WHERE id=@id"));
            Assert.Equal("ck_hub_task_affinity_shape", malformed.ConstraintName);
            await Execute("UPDATE wfc_scale.hub_task SET required_region='eastus',required_node_id='node-01' WHERE id=@id");
            var affinity = new HubProcessorAffinity("eastus", "node-01");
            Assert.Equal(affinity, Assert.Single((await reader.ReadPageAsync(hub, 0, HubCandidateStream.Ready, horizon, null, 8, 4096, default)).Items).Affinity);
            Assert.Equal(affinity, Assert.Single((await reader.HydrateAsync(hub, 0, 64, [id], 4096, default)).Items).Affinity);
            async Task<IReadOnlyList<HubLeasedTask>> Claim(HubProcessorTopology? topology) =>
                await tasks.ClaimAsync("worker", [hub], [new(hub,"activity",1)], 1, TimeSpan.FromSeconds(30), default, topology: topology);
            Assert.Empty(await Claim(null));
            Assert.Empty(await Claim(new("westeurope", "node-01")));
            Assert.Empty(await Claim(new("eastus", "node-02")));
            var error = await Assert.ThrowsAsync<PostgresException>(() =>
                Execute("UPDATE wfc_scale.hub_task SET state=1,owner='old',epoch=epoch+1,attempts=attempts+1,lease_until=now()+interval '30 seconds' WHERE id=@id"));
            Assert.Equal("ck_hub_task_affinity_lease", error.ConstraintName);
            var lease = Assert.Single(await Claim(new("eastus", "node-01")));
            Assert.Equal(1, lease.Attempts);
            Assert.Equal(1L, lease.Epoch);
            await Execute("UPDATE wfc_scale.hub_task SET lease_until=now()-interval '1 second' WHERE id=@id");
            // An old writer cannot reuse the previous epoch's placement proof.
            error = await Assert.ThrowsAsync<PostgresException>(() =>
                Execute("UPDATE wfc_scale.hub_task SET owner='old',epoch=epoch+1,attempts=attempts+1,lease_until=now()+interval '30 seconds' WHERE id=@id"));
            Assert.Equal("ck_hub_task_affinity_lease", error.ConstraintName);
            Assert.Empty(await Claim(null));
            var reclaimed = Assert.Single(await Claim(new("eastus", "node-01")));
            Assert.Equal(2, reclaimed.Attempts);
            Assert.Equal(2L, reclaimed.Epoch);
        }
        finally { await Execute("DELETE FROM wfc_scale.hub_task WHERE id=@id"); }
    }

    [Fact]
    public async Task CandidateAdmissionRechecksRequiredAffinityPerWorker()
    {
        var database = Environment.GetEnvironmentVariable("WFC_TEST_PG") ?? throw new InvalidOperationException("WFC_TEST_PG is required");
        var hub = "affinity-candidate-" + Guid.NewGuid().ToString("N");
        var id = Guid.NewGuid();
        await using var db = new NpgsqlConnection(database);
        await db.OpenAsync();
        await using var store = new HubTaskStore(database);
        var owners = new HubMatchingPartitionLeaseStore(store);
        var owner = await owners.AcquireOrReadAsync(hub,0,4,"owner","http://localhost:5100",TimeSpan.FromSeconds(60),default);
        try
        {
            await using (var insert = new NpgsqlCommand("""
                INSERT INTO wfc_scale.hub_task(id,hub_id,partition_id,task_type,task_version,payload,required_region,required_node_id)
                VALUES (@id,@hub,0,'activity',1,'{}','eastus','node-01')
                """,db))
            { insert.Parameters.AddWithValue("id",id); insert.Parameters.AddWithValue("hub",hub); await insert.ExecuteNonQueryAsync(); }
            var req = new HubCandidateClaim(id,0,"worker",hub,0,4,[new(hub,"activity",1)],null,owner,TimeSpan.FromSeconds(30));
            Assert.Equal(HubCandidateClaimStatus.Unavailable,(await store.ClaimCandidateAsync(req,default)).Status);
            Assert.Equal(HubCandidateClaimStatus.Unavailable,(await store.ClaimCandidateAsync(req with { Topology = new("eastus","node-02") },default)).Status);
            var result = await store.ClaimCandidateAsync(req with { Topology = new("eastus","node-01") },default);
            Assert.Equal(HubCandidateClaimStatus.Leased,result.Status);
            Assert.Equal(1,result.Lease!.Attempts);
        }
        finally
        {
            await using var cleanup = new NpgsqlCommand("DELETE FROM wfc_scale.hub_task WHERE id=@id",db);
            cleanup.Parameters.AddWithValue("id",id); await cleanup.ExecuteNonQueryAsync();
        }
    }
}
