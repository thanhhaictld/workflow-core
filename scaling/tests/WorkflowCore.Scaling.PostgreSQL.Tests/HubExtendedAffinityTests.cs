using Npgsql;
using WorkflowCore.Hub;
using Xunit;

namespace WorkflowCore.Scaling.PostgreSQL.Tests;

public sealed class HubExtendedAffinityTests
{
    private static HubProcessorTopology Processor(string region, string node, string? network = "private") =>
        new(region, node) { Labels = network is null ? null : new Dictionary<string,string> { ["network"] = network } };

    [Fact]
    public void RequiredLabelsRemainHardAndPreferredNodeIsRegionScoped()
    {
        var policy = new HubProcessorAffinity {
            PreferredRegion = "eastus", PreferredNodeId = "node-01",
            RequiredLabels = new Dictionary<string,string> { ["network"] = "private" }
        };
        var now = DateTimeOffset.UtcNow; var deadline = now.AddSeconds(30);
        Assert.Equal(30,policy.EffectiveFallbackSeconds);
        Assert.True(policy.Eligible(Processor("eastus","node-01"),deadline,now));
        Assert.False(policy.Eligible(Processor("eastus","node-02"),deadline,now));
        Assert.False(policy.Eligible(Processor("westeurope","node-01"),deadline,now));
        Assert.True(policy.Eligible(Processor("westeurope","node-02"),deadline,deadline));
        Assert.False(policy.Eligible(Processor("eastus","node-01","public"),deadline,deadline));
        Assert.False(policy.Eligible(null,deadline,deadline));
        Assert.Throws<ArgumentException>(() => (policy with { FallbackAfterSeconds = -1 }).Validate());
        Assert.Throws<ArgumentException>(() => (policy with { PreferredRegion = null }).Validate());
        Assert.Throws<ArgumentException>(() => (policy with { RequiredRegion = "westus" }).Validate());
        Assert.Throws<ArgumentException>(() => (policy with {
            RequiredLabels = Enumerable.Range(0,9).ToDictionary(i => "key"+i, _ => "value")
        }).Validate());
    }

    [Theory]
    [InlineData(false,false)]
    [InlineData(true,false)]
    [InlineData(true,true)]
    public async Task DurableFallbackAndLabelsAreEnforcedInAllPullVariants(bool batch,bool split)
    {
        var database = Environment.GetEnvironmentVariable("WFC_TEST_PG") ?? throw new InvalidOperationException("WFC_TEST_PG is required");
        var hub = "extended-affinity-" + Guid.NewGuid().ToString("N"); var id = Guid.NewGuid();
        await using var db = new NpgsqlConnection(database); await db.OpenAsync();
        await using var store = new HubTaskStore(database,enableUnconstrainedBatchClaims:batch,enableSplitBatchClaimCandidates:split);
        async Task Execute(string sql)
        {
            await using var cmd = new NpgsqlCommand(sql,db);
            cmd.Parameters.AddWithValue("id",id); cmd.Parameters.AddWithValue("hub",hub);
            await cmd.ExecuteNonQueryAsync();
        }
        async Task<IReadOnlyList<HubLeasedTask>> Claim(HubProcessorTopology? topology) =>
            await store.ClaimAsync("worker",[hub],[new(hub,"activity",1)],1,TimeSpan.FromSeconds(30),default,topology:topology);
        try
        {
            await Execute("""
                INSERT INTO wfc_scale.hub_task(id,hub_id,partition_id,task_type,task_version,payload,
                    preferred_region,preferred_node_id,required_labels,affinity_fallback_seconds,affinity_fallback_at)
                VALUES (@id,@hub,0,'activity',1,'{}','eastus','node-01','{"network":"private"}',3600,now()+interval '1 hour')
                """);
            var reader = new HubCandidateReader(store);
            var horizon = await reader.CaptureHorizonAsync(hub,0,64,default);
            var page = Assert.Single((await reader.ReadPageAsync(hub,0,HubCandidateStream.Ready,horizon,null,8,4096,default)).Items);
            var hydrated = Assert.Single((await reader.HydrateAsync(hub,0,64,[id],4096,default)).Items);
            Assert.Equal("eastus",page.Affinity!.PreferredRegion);
            Assert.Equal("node-01",page.Affinity.PreferredNodeId);
            Assert.Equal("private",page.Affinity.RequiredLabels!["network"]);
            Assert.Equal(page.AffinityFallbackAt,hydrated.AffinityFallbackAt);
            Assert.Equal(page.Affinity.PreferredRegion,hydrated.Affinity!.PreferredRegion);
            Assert.Equal("private",hydrated.Affinity.RequiredLabels!["network"]);
            Assert.Empty(await Claim(Processor("westus","node-02")));
            Assert.Empty(await Claim(Processor("eastus","node-02")));
            Assert.Empty(await Claim(Processor("eastus","node-01","public")));
            Assert.Empty(await Claim(null));
            var leased = Assert.Single(await Claim(Processor("eastus","node-01")));
            Assert.Equal(1,leased.Attempts);
            // Move the durable deadline into the past without sleeping or relying on wall-clock timing.
            await Execute("UPDATE wfc_scale.hub_task SET lease_until=now()-interval '1 second',affinity_fallback_at=now()-interval '1 second' WHERE id=@id");
            var legacy = await Assert.ThrowsAsync<PostgresException>(() =>
                Execute("UPDATE wfc_scale.hub_task SET owner='old',epoch=epoch+1,attempts=attempts+1,lease_until=now()+interval '30 seconds' WHERE id=@id"));
            Assert.Equal("ck_hub_task_extended_affinity_lease",legacy.ConstraintName);
            Assert.Empty(await Claim(Processor("westus","node-02","public")));
            var fallback = Assert.Single(await Claim(Processor("westus","node-02")));
            Assert.Equal(2,fallback.Attempts);
            Assert.Equal(2L,fallback.Epoch);
        }
        finally { await Execute("DELETE FROM wfc_scale.hub_task WHERE id=@id"); }
    }

    [Fact]
    public async Task CandidateAdmissionUsesPerWorkerLabelsAndDatabaseDeadline()
    {
        var database = Environment.GetEnvironmentVariable("WFC_TEST_PG") ?? throw new InvalidOperationException("WFC_TEST_PG is required");
        var hub = "extended-candidate-" + Guid.NewGuid().ToString("N"); var id = Guid.NewGuid();
        await using var db = new NpgsqlConnection(database); await db.OpenAsync();
        await using var store = new HubTaskStore(database);
        var owners = new HubMatchingPartitionLeaseStore(store);
        var owner = await owners.AcquireOrReadAsync(hub,0,4,"owner","http://localhost:5100",TimeSpan.FromSeconds(60),default);
        async Task Execute(string sql)
        {
            await using var cmd = new NpgsqlCommand(sql,db);
            cmd.Parameters.AddWithValue("id",id); cmd.Parameters.AddWithValue("hub",hub);
            await cmd.ExecuteNonQueryAsync();
        }
        try
        {
            await Execute("""
                INSERT INTO wfc_scale.hub_task(id,hub_id,partition_id,task_type,task_version,payload,
                    preferred_region,required_labels,affinity_fallback_seconds,affinity_fallback_at)
                VALUES (@id,@hub,0,'activity',1,'{}','eastus','{"network":"private"}',3600,now()+interval '1 hour')
                """);
            var req = new HubCandidateClaim(id,0,"worker",hub,0,4,[new(hub,"activity",1)],null,owner,TimeSpan.FromSeconds(30));
            Assert.Equal(HubCandidateClaimStatus.Unavailable,(await store.ClaimCandidateAsync(req with { Topology=Processor("westus","node-01") },default)).Status);
            Assert.Equal(HubCandidateClaimStatus.Unavailable,(await store.ClaimCandidateAsync(req with { Topology=Processor("eastus","node-01","public") },default)).Status);
            await Execute("UPDATE wfc_scale.hub_task SET affinity_fallback_at=now()-interval '1 second' WHERE id=@id");
            Assert.Equal(HubCandidateClaimStatus.Unavailable,(await store.ClaimCandidateAsync(req,default)).Status);
            var result = await store.ClaimCandidateAsync(req with { Topology=Processor("westus","node-01") },default);
            Assert.Equal(HubCandidateClaimStatus.Leased,result.Status);
            Assert.Equal(1,result.Lease!.Attempts);
        }
        finally { await Execute("DELETE FROM wfc_scale.hub_task WHERE id=@id"); }
    }
}
