using Npgsql;
using WorkflowCore.Hub;
using Xunit;

namespace WorkflowCore.Scaling.PostgreSQL.Tests;

public sealed class HubMergedPartitionAdmissionTests
{
    [Fact]
    public async Task MixedPartitionsPreserveFencesAndRollbackOnPartialOwnerLoss()
    {
        var database=Environment.GetEnvironmentVariable("WFC_TEST_PG") ??
            throw new InvalidOperationException("WFC_TEST_PG is required");
        var hub="merged-"+Guid.NewGuid().ToString("N");
        await using var store=new HubTaskStore(database);
        var ownerStore=new HubMatchingPartitionLeaseStore(store);
        var a=await ownerStore.AcquireOrReadAsync(hub,0,4,"owner","http://localhost:5100",TimeSpan.FromSeconds(60),default);
        var b=await ownerStore.AcquireOrReadAsync(hub,1,4,"owner","http://localhost:5100",TimeSpan.FromSeconds(60),default);
        var ids=Enumerable.Range(0,4).Select(_=>Guid.NewGuid()).ToArray();
        await using var db=new NpgsqlConnection(database);
        await db.OpenAsync();
        for(var i=0;i<ids.Length;i++)
        {
            await using var insert=new NpgsqlCommand("""
                INSERT INTO wfc_scale.hub_task(id,hub_id,partition_id,task_type,task_version,payload)
                VALUES (@id,@hub,@partition,'activity',1,'{}')
                """,db);
            insert.Parameters.AddWithValue("id",ids[i]);
            insert.Parameters.AddWithValue("hub",hub);
            insert.Parameters.AddWithValue("partition",i%2);
            await insert.ExecuteNonQueryAsync();
        }
        HubCandidateBatchClaim Request(Guid first,Guid second,HubMatchingPartitionLease other) =>
            new([new(first,0,"worker-a",Partition:0),new(second,0,"worker-b",Partition:1)],
                "worker-a",hub,0,4,[new(hub,"activity",1)],null,a,TimeSpan.FromSeconds(45),[a,other]);
        var req=Request(ids[0],ids[1],b);
        var bad=await store.ClaimCandidateBatchAsync(req with {
            Owners=[a,b with {Epoch=b.Epoch+1}]
        },default);
        Assert.Equal(HubCandidateClaimStatus.OwnerLost,bad.Status);
        Assert.Equal(new[]{1},bad.LostPartitions);
        Assert.Empty(bad.Leases);
        var wrong=await store.ClaimCandidateBatchAsync(Request(ids[1],ids[0],b),default);
        Assert.Equal(HubCandidateClaimStatus.Unavailable,wrong.Status);
        var good=await store.ClaimCandidateBatchAsync(req,default);
        Assert.Equal(HubCandidateClaimStatus.Leased,good.Status);
        Assert.Equal(2,good.Leases.Count);
        Assert.All(good.Leases,l=>Assert.Equal(1L,l.Epoch));
        // Commit response loss across two partitions must preserve tentative leases.
        var uncertain=await store.ClaimCandidateBatchAsync(Request(ids[2],ids[3],b),default,
            new HubCandidateClaimTestHooks(Commit:async(tx,ct)=>{
                await tx.CommitAsync(ct);
                throw new IOException("injected lost response");
            }));
        Assert.Equal(HubCandidateClaimStatus.CommitOutcomeUnknown,uncertain.Status);
        Assert.Equal(2,uncertain.Leases.Count);
        await using var check=new NpgsqlCommand("""
            SELECT count(*) FROM wfc_scale.hub_task WHERE hub_id=@hub AND state=1 AND epoch=1
              AND owner=CASE partition_id WHEN 0 THEN 'worker-a' ELSE 'worker-b' END
            """,db);
        check.Parameters.AddWithValue("hub",hub);
        Assert.Equal(4L,(long)(await check.ExecuteScalarAsync())!);
    }
}
