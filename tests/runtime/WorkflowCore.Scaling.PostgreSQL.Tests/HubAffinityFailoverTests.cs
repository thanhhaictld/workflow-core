using Npgsql;
using WorkflowCore.Hub;
using Xunit;

namespace WorkflowCore.Scaling.PostgreSQL.Tests;

/// <summary>Real PostgreSQL admission/fencing tests, independent of the process
/// fault matrix. Distinct stores simulate independently restarted Hub replicas.</summary>
public sealed class HubAffinityFailoverTests
{
    private static string Database => Environment.GetEnvironmentVariable("WFC_TEST_PG")
        ?? throw new InvalidOperationException("WFC_TEST_PG is required");
    private static HubProcessorTopology Topology(string region = "eastus", string node = "node-01", string label = "private") =>
        new(region, node) { Labels = new Dictionary<string,string> { ["network"] = label } };

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task NewOwnerCannotRelaxRequiredPlacementAndOnlyOneCompatibleWorkerReclaims(bool preferred)
    {
        var database = Database;
        var hub = "affinity-owner-" + Guid.NewGuid().ToString("N");
        var id = Guid.NewGuid();
        await using var oldStore = new HubTaskStore(database);
        await using var newStore = new HubTaskStore(database);
        await using var competingStore = new HubTaskStore(database);
        var oldOwners = new HubMatchingPartitionLeaseStore(oldStore);
        var newOwners = new HubMatchingPartitionLeaseStore(newStore);
        var oldOwner = await oldOwners.AcquireOrReadAsync(hub,0,4,"owner-a","http://localhost:5100",TimeSpan.FromSeconds(60),default);
        await using var db = new NpgsqlConnection(database);
        await db.OpenAsync();
        async Task Execute(string sql)
        {
            await using var cmd = new NpgsqlCommand(sql,db);
            cmd.Parameters.AddWithValue("hub",hub);
            cmd.Parameters.AddWithValue("id",id);
            cmd.Parameters.AddWithValue("preferred",preferred);
            await cmd.ExecuteNonQueryAsync();
        }
        async Task<(short State,long Epoch,int Attempts,DateTime? Fallback)> Read()
        {
            await using var cmd = new NpgsqlCommand("SELECT state,epoch,attempts,affinity_fallback_at FROM wfc_scale.hub_task WHERE id=@id",db);
            cmd.Parameters.AddWithValue("id",id);
            await using var rows = await cmd.ExecuteReaderAsync();
            Assert.True(await rows.ReadAsync());
            return (rows.GetInt16(0),rows.GetInt64(1),rows.GetInt32(2),rows.IsDBNull(3) ? null : rows.GetDateTime(3));
        }
        try
        {
            await Execute("""
                INSERT INTO wfc_scale.hub_task(id,hub_id,partition_id,task_type,task_version,payload,
                    required_region,required_node_id,preferred_region,preferred_node_id,required_labels,
                    affinity_fallback_seconds,affinity_fallback_at)
                VALUES (@id,@hub,0,'activity',1,'{}',
                    CASE WHEN NOT @preferred THEN 'eastus' END,
                    CASE WHEN NOT @preferred THEN 'node-01' END,
                    CASE WHEN @preferred THEN 'eastus' END,
                    CASE WHEN @preferred THEN 'node-01' END,
                    '{"network":"private"}',
                    CASE WHEN @preferred THEN 0 END,
                    CASE WHEN @preferred THEN now()-interval '1 second' END)
                """);
            var original = await Read();
            var req = new HubCandidateClaim(id,0,"worker-a",hub,0,4,[new(hub,"activity",1)],null,
                oldOwner,TimeSpan.FromSeconds(30),Topology());
            var first = await oldStore.ClaimCandidateAsync(req,default);
            Assert.Equal(HubCandidateClaimStatus.Leased,first.Status);
            Assert.Equal(1L,first.Lease!.Epoch);
            Assert.True(await oldOwners.ReleaseAsync(hub,0,oldOwner.OwnerId,oldOwner.Epoch,default));
            var newOwner = await newOwners.AcquireOrReadAsync(hub,0,4,"owner-b","http://localhost:5200",TimeSpan.FromSeconds(60),default);
            Assert.True(newOwner.Epoch > oldOwner.Epoch);
            // Hub ownership is independent of the worker's durable lease.
            Assert.True(await newStore.HeartbeatAsync(id,"worker-a",1,TimeSpan.FromSeconds(30),default));
            var retry = req with { ObservedEpoch=1,Owner=newOwner,WorkerId="worker-b",
                Topology=preferred ? Topology("westus","node-02") : Topology() };
            Assert.Equal(HubCandidateClaimStatus.Unavailable,(await newStore.ClaimCandidateAsync(retry,default)).Status);
            await Execute("UPDATE wfc_scale.hub_task SET lease_until=now()-interval '1 second' WHERE id=@id");
            Assert.Equal(HubCandidateClaimStatus.OwnerLost,(await oldStore.ClaimCandidateAsync(req with { ObservedEpoch=1 },default)).Status);
            Assert.Equal(HubCandidateClaimStatus.Unavailable,(await newStore.ClaimCandidateAsync(retry with { Topology=null },default)).Status);
            Assert.Equal(HubCandidateClaimStatus.Unavailable,(await newStore.ClaimCandidateAsync(retry with { Topology=Topology(label:"public") },default)).Status);
            if (!preferred)
            {
                Assert.Equal(HubCandidateClaimStatus.Unavailable,(await newStore.ClaimCandidateAsync(retry with { Topology=Topology("westus","node-01") },default)).Status);
                Assert.Equal(HubCandidateClaimStatus.Unavailable,(await newStore.ClaimCandidateAsync(retry with { Topology=Topology(node:"node-02") },default)).Status);
            }
            var rejected = await Read();
            Assert.Equal((short)1,rejected.State);
            Assert.Equal(1L,rejected.Epoch);
            Assert.Equal(1,rejected.Attempts);
            Assert.Equal(original.Fallback,rejected.Fallback);

            // Two independently connected Hub stores compete for the same observed epoch.
            var contender = retry with { WorkerId="worker-c" };
            var results = await Task.WhenAll(newStore.ClaimCandidateAsync(retry,default),
                competingStore.ClaimCandidateAsync(contender,default));
            var winner = Assert.Single(results.Where(x => x.Status==HubCandidateClaimStatus.Leased));
            Assert.Single(results.Where(x => x.Status==HubCandidateClaimStatus.Unavailable));
            Assert.Equal(2L,winner.Lease!.Epoch);
            Assert.Equal(2,winner.Lease.Attempts);
            var owner = results[0].Status==HubCandidateClaimStatus.Leased ? retry.WorkerId : contender.WorkerId;
            Assert.False(await oldStore.HeartbeatAsync(id,"worker-a",1,TimeSpan.FromSeconds(30),default));
            Assert.False(await oldStore.CompleteAsync(id,"worker-a",1,"{}",default));
            Assert.False(await oldStore.FailAsync(id,"worker-a",1,"stale",TimeSpan.Zero,default));
            Assert.True(await newStore.CompleteAsync(id,owner,2,"{}",default));
            var completed = await Read();
            Assert.Equal((short)2,completed.State);
            Assert.Equal(2L,completed.Epoch);
            Assert.Equal(2,completed.Attempts);
            Assert.Equal(original.Fallback,completed.Fallback);
        }
        finally { await Execute("DELETE FROM wfc_scale.hub_task WHERE id=@id"); }
    }

    [Fact]
    public async Task MixedWorkerBatchNeverBorrowsAnotherWorkersTopologyOrLabels()
    {
        var database = Database;
        var hub = "affinity-mixed-" + Guid.NewGuid().ToString("N");
        var allowed = Guid.NewGuid(); var wrongNode = Guid.NewGuid(); var wrongLabel = Guid.NewGuid();
        var noTopology = Guid.NewGuid(); var ordinary = Guid.NewGuid();
        var all = new[] { allowed,wrongNode,wrongLabel,noTopology,ordinary };
        await using var store = new HubTaskStore(database);
        var owners = new HubMatchingPartitionLeaseStore(store);
        var owner = await owners.AcquireOrReadAsync(hub,0,4,"owner","http://localhost:5100",TimeSpan.FromSeconds(60),default);
        await using var db = new NpgsqlConnection(database);
        await db.OpenAsync();
        try
        {
            await using (var insert = new NpgsqlCommand("""
                INSERT INTO wfc_scale.hub_task(id,hub_id,partition_id,task_type,task_version,payload,required_region,required_node_id,required_labels)
                SELECT id,@hub,0,'activity',1,'{}',
                  CASE WHEN id<>@ordinary THEN 'eastus' END,
                  CASE WHEN id<>@ordinary THEN 'node-01' END,
                  CASE WHEN id<>@ordinary THEN '{"network":"private"}'::jsonb END
                FROM unnest(@ids::uuid[]) AS ids(id)
                """,db))
            {
                insert.Parameters.AddWithValue("hub",hub);
                insert.Parameters.AddWithValue("ordinary",ordinary);
                insert.Parameters.AddWithValue("ids",all);
                await insert.ExecuteNonQueryAsync();
            }
            HubCapability[] caps = [new(hub,"activity",1)];
            HubCandidateBatchItem[] items = [
                new(allowed,0,"allowed",caps,Topology:Topology()),
                new(wrongNode,0,"wrong-node",caps,Topology:Topology(node:"node-02")),
                new(wrongLabel,0,"wrong-label",caps,Topology:Topology(label:"public")),
                new(noTopology,0,"legacy",caps),
                new(ordinary,0,"ordinary",caps)
            ];
            // Even with a matching default topology, explicit worker items without
            // verified topology are ineligible. Ordinary tasks are unaffected.
            var batch = new HubCandidateBatchClaim(items,"default-worker",hub,0,4,caps,null,
                owner,TimeSpan.FromSeconds(30),Topology());
            var result = await store.ClaimCandidateBatchAsync(batch,default);
            Assert.Equal(HubCandidateClaimStatus.Leased,result.Status);
            Assert.Equal(2,result.Leases.Count);
            Assert.Contains(result.Leases,x=>x.Id==allowed);
            Assert.Contains(result.Leases,x=>x.Id==ordinary);
            await using var check = new NpgsqlCommand("""
                SELECT id,state,epoch,attempts,owner,affinity_policy_lease_epoch
                FROM wfc_scale.hub_task WHERE id=ANY(@ids)
                """,db);
            check.Parameters.AddWithValue("ids",all);
            await using var rows = await check.ExecuteReaderAsync();
            var count = 0;
            while (await rows.ReadAsync())
            {
                count++;
                var id = rows.GetGuid(0);
                if (id==allowed || id==ordinary)
                {
                    Assert.Equal((short)1,rows.GetInt16(1));
                    Assert.Equal(1L,rows.GetInt64(2));
                    Assert.Equal(1,rows.GetInt32(3));
                    Assert.Equal(id==allowed ? "allowed" : "ordinary",rows.GetString(4));
                    if (id==allowed) Assert.Equal(1L,rows.GetInt64(5));
                    else Assert.True(rows.IsDBNull(5));
                }
                else
                {
                    Assert.Equal((short)0,rows.GetInt16(1));
                    Assert.Equal(0L,rows.GetInt64(2));
                    Assert.Equal(0,rows.GetInt32(3));
                    Assert.True(rows.IsDBNull(4));
                    Assert.True(rows.IsDBNull(5));
                }
            }
            Assert.Equal(all.Length,count);
        }
        finally
        {
            await using var cleanup = new NpgsqlCommand("DELETE FROM wfc_scale.hub_task WHERE id=ANY(@ids)",db);
            cleanup.Parameters.AddWithValue("ids",all);
            await cleanup.ExecuteNonQueryAsync();
        }
    }
}
