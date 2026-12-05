using System.Text.Json;
using Npgsql;
using WorkflowCore.Hub;
using Xunit;

namespace WorkflowCore.Scaling.PostgreSQL.Tests;

public sealed class HubNativeTypedHistoryTests
{
    [Fact]
    public async Task HistoryChunksPreserveOrderNullsPayloadAndAtomicReplay()
    {
        var database=Environment.GetEnvironmentVariable("WFC_TEST_PG")
            ?? throw new InvalidOperationException("WFC_TEST_PG required");
        await using var tasks=new HubTaskStore(database);
        var definitions=new HubDefinitionStore(tasks);
        var native=new HubNativeWorkflowStore(tasks,definitions);
        var hub="typed-history-"+Guid.NewGuid().ToString("N");
        var empty=JsonSerializer.SerializeToElement(new {});
        await definitions.RegisterAsync(new(hub,"native",1,1,1,
            JsonSerializer.SerializeToElement(new{executionMode="native"})),default);
        var id=await new HubRemoteWorkflowStore(tasks,definitions).StartAsync(new(hub,"native",1,empty),default);
        var lease=Assert.Single(await tasks.ClaimAsync("worker",[hub],
            [new(hub,"__native_workflow__",1)],1,TimeSpan.FromMinutes(2),default));
        var history=Enumerable.Range(0,520).Select(i=>new HubNativeHistory(
            "P0History", "pointer-"+i, i, i%2==0?null:"parent",
            i%2==0?[]:["scope","unicode-雪"], i%3,
            (i%4) switch { 0=>null, 1=>JsonSerializer.SerializeToElement<object?>(null),
                2=>JsonSerializer.SerializeToElement(new{index=i,text="quote \" and 雪"}),
                _=>JsonSerializer.SerializeToElement(new[]{i,i+1}) },
            i%2==0?null:"activity")).ToArray();
        var commit=new HubNativeCommit(1,"worker",lease.Epoch,0,lease.Id,empty,
            "Runnable",false,null,[],[],[],history);
        // A constraint violation in a later chunk must roll back earlier inserts.
        var invalid=history.ToArray();
        invalid[300]=invalid[300] with { EventType=null! };
        await Assert.ThrowsAsync<PostgresException>(()=>native.CommitAsync(id,commit with {History=invalid},default));
        await using var db=new NpgsqlConnection(database);
        await db.OpenAsync();
        await using(var check=new NpgsqlCommand("""
            SELECT w.revision,t.state,(SELECT count(*) FROM wfc_scale.hub_workflow_event
               WHERE workflow_id=w.id AND event_type='P0History')
            FROM wfc_scale.hub_workflow w JOIN wfc_scale.hub_task t ON t.workflow_id=w.id
            WHERE w.id=@id AND t.id=@task
            """,db))
        {
            check.Parameters.AddWithValue("id",id); check.Parameters.AddWithValue("task",lease.Id);
            await using var r=await check.ExecuteReaderAsync();
            Assert.True(await r.ReadAsync());
            Assert.Equal(0L,r.GetInt64(0)); Assert.Equal((short)1,r.GetInt16(1)); Assert.Equal(0L,r.GetInt64(2));
        }
        var result=await native.CommitAsync(id,commit,default);
        Assert.NotNull(result); Assert.Equal(1L,result.Revision); Assert.False(result.Replayed);
        var replay=await native.CommitAsync(id,commit,default);
        Assert.NotNull(replay); Assert.True(replay.Replayed);
        Assert.Null(await native.CommitAsync(id,commit with {Epoch=lease.Epoch+1},default));
        await using var read=new NpgsqlCommand("""
            SELECT step_index,task_id,activity_type,execution_pointer_id,parent_pointer_id,
                   scope::text,attempt,payload::text
            FROM wfc_scale.hub_workflow_event WHERE workflow_id=@id AND event_type='P0History'
            ORDER BY id
            """,db);
        read.Parameters.AddWithValue("id",id);
        await using var reader=await read.ExecuteReaderAsync();
        foreach(var expected in history)
        {
            Assert.True(await reader.ReadAsync());
            Assert.Equal(expected.StepId,reader.GetInt32(0));
            Assert.Equal(lease.Id,reader.GetGuid(1));
            Assert.Equal(expected.ActivityType??"__native_workflow__",reader.GetString(2));
            Assert.Equal(expected.PointerId,reader.GetString(3));
            Assert.Equal(expected.ParentId,reader.IsDBNull(4)?null:reader.GetString(4));
            Assert.Equal(expected.Scope,JsonSerializer.Deserialize<string[]>(reader.GetString(5)));
            Assert.Equal(expected.Attempt,reader.GetInt32(6));
            if(expected.Payload is not JsonElement value || value.ValueKind==JsonValueKind.Null)
                Assert.True(reader.IsDBNull(7));
            else
            {
                using var actual=JsonDocument.Parse(reader.GetString(7));
                Assert.True(JsonElement.DeepEquals(value,actual.RootElement));
            }
        }
        Assert.False(await reader.ReadAsync());
    }
}
