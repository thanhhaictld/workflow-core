using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using Npgsql;
using WorkflowCore.Hub;

// Real completion and native commit stores, no Gateway/processor/SSE.
var connection=Environment.GetEnvironmentVariable("WFC_TEST_PG") ?? throw new InvalidOperationException("WFC_TEST_PG required");
var unpooledConnection=new NpgsqlConnectionStringBuilder(connection){Pooling=false}.ConnectionString;
var count=int.TryParse(Environment.GetEnvironmentVariable("BENCH_COUNT"),out var n)?n:1000;
var concurrency=int.TryParse(Environment.GetEnvironmentVariable("BENCH_CONCURRENCY"),out var c)?c:16;
var report=Environment.GetEnvironmentVariable("BENCH_REPORT")??"results/direct-continuation.json";
var pgContainer=Environment.GetEnvironmentVariable("BENCH_POSTGRES_CONTAINER");
if(count is <32 or >16000 || concurrency is <1 or >64)throw new ArgumentException("Invalid benchmark inputs");
Environment.SetEnvironmentVariable("WFC_HUB_EXPERIMENTAL_DIRECT_CONTINUATION","true");
var completion=JsonSerializer.SerializeToElement(new{result="ok"});
var empty=JsonSerializer.SerializeToElement(new{});
string[] MetricNames=[
    "xact_commit","xact_rollback","blks_read","blks_hit",
    "tup_inserted","tup_updated","blk_read_time_ms","blk_write_time_ms",
    "wal_bytes","wal_records","wal_write","wal_sync","wal_write_time_ms",
    "wal_sync_time_ms","io_reads","io_writes","io_extends",
    "io_fsyncs","io_hits","io_read_time_ms","io_write_time_ms"
];
var results=new List<object>();
using var observation=new BenchmarkObservation();
int armIndex=0;
await Probes();
await RuntimeFenceProbes();
await Run("control",32,false);
await Run("direct",32,false);
foreach(var mode in new[]{"control","direct","direct","control"})await Run(mode,count,true);
Directory.CreateDirectory(Path.GetDirectoryName(Path.GetFullPath(report))!);
await File.WriteAllTextAsync(report,JsonSerializer.Serialize(new{countPerArm=count,concurrency,results},new JsonSerializerOptions{WriteIndented=true}));

static void Require(bool success,string message){if(!success)throw new InvalidOperationException(message);}
static double Percentile(double[] data,double p)=>Math.Round(data[(int)Math.Ceiling(data.Length*p)-1],3);
async Task<List<(Guid Task,Guid Workflow,string Hub)>> Seed(string prefix,int size)
{
    await using var db=new NpgsqlConnection(unpooledConnection);
    await db.OpenAsync();
    await using(var cmd=new NpgsqlCommand("""
        WITH workflows AS (
          INSERT INTO wfc_scale.hub_workflow
            (id,hub_id,definition_id,definition_version,partition_id,input_json,step_count,state,execution_mode,native_status)
          SELECT gen_random_uuid(),@prefix||i::text,'bench-native',1,i%4,'{}'::jsonb,1,1,'native','Runnable'
          FROM generate_series(1,@count) i RETURNING id,hub_id,partition_id
        ), activities AS (
          INSERT INTO wfc_scale.hub_task
            (id,hub_id,partition_id,task_type,task_version,workflow_id,payload,state,owner,last_owner,epoch,
             lease_until,attempts,native_step_id,dispatch_key,execution_pointer_id,admission)
          SELECT gen_random_uuid(),hub_id,partition_id,'bench-activity',1,id,'{}'::jsonb,1,
                 'bench-worker','bench-worker',1,now()+interval '30 minutes',1,0,id::text,'pointer',1
          FROM workflows RETURNING id,workflow_id
        )
        INSERT INTO wfc_scale.hub_task_attempt
            (task_id,epoch,workflow_id,step_index,attempt_number,worker_id)
        SELECT id,1,workflow_id,0,1,'bench-worker' FROM activities
        """,db))
    {
        cmd.Parameters.AddWithValue("prefix",prefix);cmd.Parameters.AddWithValue("count",size);
        await cmd.ExecuteNonQueryAsync();
    }
    await using var query=new NpgsqlCommand("""
        SELECT id,workflow_id,hub_id FROM wfc_scale.hub_task WHERE hub_id LIKE @pattern AND task_type='bench-activity'
        ORDER BY id
        """,db);
    query.Parameters.AddWithValue("pattern",prefix+"%");
    await using var reader=await query.ExecuteReaderAsync();
    var rows=new List<(Guid,Guid,string)>();
    while(await reader.ReadAsync())rows.Add((reader.GetGuid(0),reader.GetGuid(1),reader.GetString(2)));
    Require(rows.Count==size,"Fixture count mismatch");
    return rows;
}
HubExperimentalContinuationOffer Offer(string hub,bool slot=true,int version=1)=>new(new(hub,"bench-native",version),slot);

async Task<HubLeasedTask> Claim(HubTaskStore tasks,string hub,CancellationToken ct)
{
    var leased=await tasks.ClaimAsync("bench-worker",[hub],[new(hub,"__native_workflow__",1)],
        1,TimeSpan.FromSeconds(60),ct,[new(hub,"bench-native",1)]);
    Require(leased.Count==1,"Expected exactly one recoverable native wake task");
    return leased[0];
}
async Task Run(string mode,int size,bool measured)
{
    var arm=measured?++armIndex:0;
    var prefix="direct-ab-"+Guid.NewGuid().ToString("N")+"-";
    var fixtures=await Seed(prefix,size);
    await Task.Delay(1200);
    var before=await PgSnapshot();
    var cpuBefore=await ContainerSnapshot(pgContainer);
    var latencies=new ConcurrentBag<double>();
    var errors=new ConcurrentQueue<string>();
    int success=0,granted=0;
    var startedAt=DateTime.UtcNow;
    if(measured)observation.Log($"START arm={arm} mode={mode} count={size} concurrency={concurrency}");
    var watch=Stopwatch.StartNew();
    await using(var tasks=new HubTaskStore(connection,Math.Max(20,concurrency+4)))
    {
        var native=new HubNativeWorkflowStore(tasks,new HubDefinitionStore(tasks));
        await Parallel.ForEachAsync(fixtures,new ParallelOptions{MaxDegreeOfParallelism=concurrency},async(item,ct)=>
        {
            try
            {
                var started=Stopwatch.GetTimestamp();
                using var trace=measured?observation.Start(mode,arm,item.Workflow):null;
                bool directGranted=false;
                HubLeasedTask lease;
                if(mode=="direct")
                {
                    var ack=await native.CompleteActivityWithExperimentalContinuationAsync(item.Task,"bench-worker",1,completion,Offer(item.Hub),ct);
                    Require(ack.Accepted,"Direct completion rejected");
                    directGranted=ack.Continuation is not null;
                    if(directGranted)Interlocked.Increment(ref granted);
                    lease=ack.Continuation??await Claim(tasks,item.Hub,ct);
                }
                else
                {
                    Require(await native.CompleteActivityAsync(item.Task,"bench-worker",1,completion,ct),"Control completion rejected");
                    lease=await Claim(tasks,item.Hub,ct);
                }
                Require(lease.WorkflowId==item.Workflow && lease.Epoch==1,"Unexpected continuation identity");
                var runtime=await native.GetRuntimeAsync(item.Workflow,ct)??throw new InvalidOperationException("Missing runtime");
                Require(runtime.Inbox.Length==1,"Missing activity inbox");
                var request=new HubNativeCommit(1,"bench-worker",lease.Epoch,runtime.Revision,lease.Id,
                    empty,"Complete",false,null,runtime.Inbox.Select(x=>x.Id).ToArray(),[],[],[]);
                var committed=await native.CommitAsync(item.Workflow,request,ct);
                Require(committed is not null && !committed.Replayed && committed.Revision==runtime.Revision+1,"Native continuation commit rejected");
                var elapsed=Stopwatch.GetElapsedTime(started).TotalMilliseconds;
                latencies.Add(elapsed);
                if(measured)observation.Record(mode,arm,elapsed,directGranted);
                Interlocked.Increment(ref success);
            }
            catch(Exception ex){errors.Enqueue(ex.ToString());}
        });
        watch.Stop();
    }
    var cpuAfter=await ContainerSnapshot(pgContainer);
    await Task.Delay(1500);
    var after=await PgSnapshot();
    var verified=await Verify(prefix);
    if(errors.TryPeek(out var error))throw new InvalidOperationException(error);
    Require(success==size && verified.All(x=>x==size),"Durability mismatch "+JsonSerializer.Serialize(verified));
    Require(mode=="control"?granted==0:granted==size,"Unexpected hit rate");
    if(!measured)return;
    var ordered=latencies.Order().ToArray();
    var cpu=cpuBefore.HasValue&&cpuAfter.HasValue?(cpuAfter.Value.CpuUsec-cpuBefore.Value.CpuUsec)/1000d/size:(double?)null;
    Require(cpu.HasValue,"Missing PostgreSQL CPU data");
    var sample=new{mode,count=size,completed=success,granted,fallback=mode=="direct"?size-granted:0,
        throughputPerSecond=Math.Round(size/watch.Elapsed.TotalSeconds,3),
        p50Ms=Percentile(ordered,.50),p95Ms=Percentile(ordered,.95),p99Ms=Percentile(ordered,.99),
        pgCpuMsPerWorkflow=cpu,walBytesPerWorkflow=(after[8]-before[8])/size,
        pgTransactionsPerWorkflow=(after[0]-before[0])/size,
        pgBlockHitsPerWorkflow=(after[3]-before[3])/size,verified};
    results.Add(sample);
    var json=JsonSerializer.Serialize(sample);
    Console.WriteLine("RESULT "+json);
    await observation.PersistAsync(unpooledConnection,arm,mode,size,concurrency,startedAt,json);
}
async Task<long[]> Verify(string prefix)
{
    await using var db=new NpgsqlConnection(unpooledConnection);
    await db.OpenAsync();
    await using var cmd=new NpgsqlCommand("""
        SELECT
          (SELECT count(*) FROM wfc_scale.hub_workflow WHERE hub_id LIKE @p AND native_status='Complete' AND revision=1),
          (SELECT count(*) FROM wfc_scale.hub_task WHERE hub_id LIKE @p AND task_type='bench-activity' AND state=2),
          (SELECT count(*) FROM wfc_scale.hub_task WHERE hub_id LIKE @p AND task_type='__native_workflow__' AND state=2 AND epoch=1 AND attempts=1),
          (SELECT count(*) FROM wfc_scale.hub_task_attempt a JOIN wfc_scale.hub_task t ON t.id=a.task_id
           WHERE t.hub_id LIKE @p AND t.task_type='bench-activity' AND a.outcome='Completed'),
          (SELECT count(*) FROM wfc_scale.hub_native_inbox i JOIN wfc_scale.hub_workflow w ON w.id=i.workflow_id
           WHERE w.hub_id LIKE @p AND i.kind='Activity' AND i.consumed),
          (SELECT count(*) FROM wfc_scale.hub_workflow_event e JOIN wfc_scale.hub_workflow w ON w.id=e.workflow_id
           WHERE w.hub_id LIKE @p AND e.event_type='ActivityResultReceived'),
          (SELECT count(*) FROM wfc_scale.hub_workflow_event e JOIN wfc_scale.hub_workflow w ON w.id=e.workflow_id
           WHERE w.hub_id LIKE @p AND e.event_type='WorkflowTaskClaimed')
        """,db);
    cmd.Parameters.AddWithValue("p",prefix+"%");
    await using var r=await cmd.ExecuteReaderAsync();
    Require(await r.ReadAsync(),"Missing verification");
    return Enumerable.Range(0,7).Select(i=>r.GetInt64(i)).ToArray();
}
async Task RuntimeFenceProbes()
{
    var fixtures=await Seed("direct-runtime-probe-"+Guid.NewGuid().ToString("N")+"-",3);
    await using var tasks=new HubTaskStore(connection);
    var native=new HubNativeWorkflowStore(tasks,new HubDefinitionStore(tasks));
    var partitions=new HubMatchingPartitionLeaseStore(tasks);
    foreach(var (fixture,index) in fixtures.Select((f,i)=>(f,i)))
    {
        int partition;
        await using(var db=new NpgsqlConnection(unpooledConnection))
        {
            await db.OpenAsync();
            await using var q=new NpgsqlCommand("SELECT partition_id FROM wfc_scale.hub_task WHERE id=@id",db);
            q.Parameters.AddWithValue("id",fixture.Task);
            partition=(int)(await q.ExecuteScalarAsync())!;
        }
        var owner=await partitions.AcquireOrReadAsync(fixture.Hub,partition,4,"probe-a","http://localhost:5100",TimeSpan.FromSeconds(60),default);
        var request=new HubDirectContinuationRequest(Guid.NewGuid(),new(new(Guid.NewGuid(),Guid.NewGuid(),owner.OwnerId),
            new(1,fixture.Hub,partition,owner.Epoch,HubPushTaskKind.Activity,1)));
        var authorization=new HubDirectContinuationAuthorization(request,owner,4,[new(fixture.Hub,"bench-native",index==2?2:1)]);
        if(index==1)
        {
            Require(await partitions.ReleaseAsync(fixture.Hub,partition,owner.OwnerId,owner.Epoch,default),"Could not release owner");
            var next=await partitions.AcquireOrReadAsync(fixture.Hub,partition,4,"probe-b","http://localhost:5101",TimeSpan.FromSeconds(60),default);
            Require(next.Epoch>owner.Epoch,"Owner epoch did not advance");
        }
        var ack=await native.CompleteActivityWithDirectContinuationAsync(fixture.Task,"bench-worker",1,completion,authorization,default);
        Require(ack.Accepted,"Activity completion failed");
        var retirement=new HubDirectContinuationRetirement(fixture.Task,1,"bench-worker",request.ReservationId);
        if(index!=0)
        {
            Require(ack.Ack.Continuation is null && ack.Ack.DefinitiveNoLease,"Stale owner or incompatible version admitted");
            Require(await native.IsDirectContinuationRetiredAsync(retirement,default),"Fallback reservation not retired");
            Require((await Claim(tasks,fixture.Hub,default)).WorkflowId==fixture.Workflow,"Fallback not recoverable");
            continue;
        }
        var lease=ack.Ack.Continuation??throw new InvalidOperationException("Runtime direct grant missing");
        Require(lease.Id==request.ReservationId && lease.Epoch==1,"Wrong direct lease");
        Require(!await native.IsDirectContinuationRetiredAsync(retirement,default),"Live continuation retired");
        var retry=await native.CompleteActivityWithDirectContinuationAsync(fixture.Task,"bench-worker",1,completion,authorization,default);
        Require(retry.Accepted && retry.Ack.Continuation is null && !retry.Ack.DefinitiveNoLease,"Ambiguous retry falsely retired");
        await using(var db=new NpgsqlConnection(unpooledConnection))
        {
            await db.OpenAsync();
            await using var q=new NpgsqlCommand("UPDATE wfc_scale.hub_task SET lease_until=clock_timestamp()-interval '1 second' WHERE id=@id",db);
            q.Parameters.AddWithValue("id",lease.Id);await q.ExecuteNonQueryAsync();
        }
        Require(await native.IsDirectContinuationRetiredAsync(retirement,default),"Expired reservation not retired");
        var recovered=await Claim(tasks,fixture.Hub,default);
        Require(recovered.Id==lease.Id && recovered.Epoch==2,"Runtime continuation not reclaimed");
        var runtime=await native.GetRuntimeAsync(fixture.Workflow,default)??throw new InvalidOperationException("Runtime missing");
        Require(runtime.Inbox.Length==1,"Lost or duplicate durable result");
        var commit=new HubNativeCommit(1,request.LeaseOwner,lease.Epoch,runtime.Revision,lease.Id,empty,"Complete",false,null,runtime.Inbox.Select(i=>i.Id).ToArray(),[],[],[]);
        Require(await native.CommitAsync(fixture.Workflow,commit,default) is null,"Old owner committed after reclaim");
        var done=await native.CommitAsync(fixture.Workflow,commit with {WorkerId="bench-worker",Epoch=recovered.Epoch},default);
        Require(done is not null,"Recovered continuation could not commit");
        var terminal=await native.GetRuntimeAsync(fixture.Workflow,default);
        Require(terminal is not null && terminal.Status=="Complete" && terminal.Inbox.Length==0,"Recovered state not durable");
    }
    Console.WriteLine("RUNTIME FENCE PROBES PASSED: stale matching owner, incompatible version, lost ACK retirement, same task reclaim, stale commit rejection.");
}

async Task Probes()
{
    var rows=await Seed("direct-probe-"+Guid.NewGuid().ToString("N")+"-",5);
    await using var tasks=new HubTaskStore(connection);
    var native=new HubNativeWorkflowStore(tasks,new HubDefinitionStore(tasks));
    var item=rows[0];
    var stale=await native.CompleteActivityWithExperimentalContinuationAsync(item.Task,"bench-worker",2,completion,Offer(item.Hub),default);
    Require(!stale.Accepted && stale.Continuation is null,"Stale activity epoch accepted");
    var ack=await native.CompleteActivityWithExperimentalContinuationAsync(item.Task,"bench-worker",1,completion,Offer(item.Hub),default);
    Require(ack.Accepted && ack.Continuation is not null,"Expected direct grant");
    var firstLease=ack.Continuation!;
    var replay=await native.CompleteActivityWithExperimentalContinuationAsync(item.Task,"bench-worker",1,completion,Offer(item.Hub),default);
    Require(replay.Accepted && replay.Continuation is null,"Completion retry granted a second continuation");
    await using(var db=new NpgsqlConnection(unpooledConnection))
    {
        await db.OpenAsync();
        await using var cmd=new NpgsqlCommand("UPDATE wfc_scale.hub_task SET lease_until=clock_timestamp()-interval '1 second' WHERE id=@id",db);
        cmd.Parameters.AddWithValue("id",firstLease.Id);await cmd.ExecuteNonQueryAsync();
    }
    var recovered=await Claim(tasks,item.Hub,default);
    Require(recovered.Id==firstLease.Id && recovered.Epoch==2,"Expired continuation not reclaimed");
    var oldCommit=new HubNativeCommit(1,"bench-worker",firstLease.Epoch,0,firstLease.Id,empty,"Complete",false,null,[],[],[],[]);
    Require(await native.CommitAsync(item.Workflow,oldCommit,default) is null,"Old continuation epoch accepted");
    for(var i=1;i<=2;i++)
    {
        var probe=rows[i];
        var fallback=await native.CompleteActivityWithExperimentalContinuationAsync(probe.Task,"bench-worker",1,completion,
            Offer(probe.Hub,slot:i!=1,version:i==2?2:1),default);
        Require(fallback.Accepted && fallback.Continuation is null,"Ineligible offer was granted");
        Require((await Claim(tasks,probe.Hub,default)).WorkflowId==probe.Workflow,"Fallback wake not recoverable");
    }
    // Two activities finish the same workflow concurrently. Preserve both inbox
    // messages but grant only one new native workflow lease.
    var parallel=rows[3];
    Guid second=Guid.NewGuid();
    await using(var db=new NpgsqlConnection(unpooledConnection))
    {
        await db.OpenAsync();
        await using var cmd=new NpgsqlCommand("""
            INSERT INTO wfc_scale.hub_task
             (id,hub_id,partition_id,task_type,task_version,workflow_id,payload,state,owner,last_owner,epoch,lease_until,attempts,
              native_step_id,dispatch_key,execution_pointer_id,admission)
            SELECT @second,hub_id,partition_id,task_type,task_version,workflow_id,payload,state,owner,last_owner,epoch,lease_until,attempts,
              1,dispatch_key||'-second','pointer-2',1 FROM wfc_scale.hub_task WHERE id=@first;
            INSERT INTO wfc_scale.hub_task_attempt(task_id,epoch,workflow_id,step_index,attempt_number,worker_id)
            VALUES(@second,1,@workflow,1,1,'bench-worker')
            """,db);
        cmd.Parameters.AddWithValue("second",second);cmd.Parameters.AddWithValue("first",parallel.Task);
        cmd.Parameters.AddWithValue("workflow",parallel.Workflow);await cmd.ExecuteNonQueryAsync();
    }
    var pair=await Task.WhenAll(new[]{parallel.Task,second}.Select(t=>native.CompleteActivityWithExperimentalContinuationAsync(
        t,"bench-worker",1,completion,Offer(parallel.Hub),default)));
    Require(pair.All(x=>x.Accepted)&&pair.Count(x=>x.Continuation is not null)==1,"Parallel completion duplicated continuation");
    var runtime=await native.GetRuntimeAsync(parallel.Workflow,default);
    Require(runtime is not null && runtime.Inbox.Length==2,"Parallel inbox result lost");
    var suspended=rows[4];
    Require(await native.ChangeStatusAsync(suspended.Workflow,new("Suspended","probe-suspend"),default),"Suspend failed");
    var suspendedAck=await native.CompleteActivityWithExperimentalContinuationAsync(suspended.Task,"bench-worker",1,completion,Offer(suspended.Hub),default);
    Require(suspendedAck.Accepted && suspendedAck.Continuation is null,"Suspended workflow granted continuation");
    Console.WriteLine("PROBES PASSED: stale activity epoch, exact retry, forced lease expiry/reclaim, stale continuation epoch, no slot, wrong version, parallel completion, suspension.");
}

async Task<double[]> PgSnapshot()
{
    await using var db=new NpgsqlConnection(unpooledConnection);
    await db.OpenAsync();
    await using(var clear=new NpgsqlCommand("SELECT pg_stat_clear_snapshot()",db))
        await clear.ExecuteNonQueryAsync();
    await using var cmd=new NpgsqlCommand("""
        SELECT
          d.xact_commit, d.xact_rollback, d.blks_read, d.blks_hit,
          d.tup_inserted, d.tup_updated, d.blk_read_time, d.blk_write_time,
          (SELECT wal_bytes FROM pg_stat_wal),
          (SELECT wal_records FROM pg_stat_wal),
          (SELECT wal_write FROM pg_stat_wal),
          (SELECT wal_sync FROM pg_stat_wal),
          (SELECT wal_write_time FROM pg_stat_wal),
          (SELECT wal_sync_time FROM pg_stat_wal),
          (SELECT COALESCE(sum(reads),0) FROM pg_stat_io),
          (SELECT COALESCE(sum(writes),0) FROM pg_stat_io),
          (SELECT COALESCE(sum(extends),0) FROM pg_stat_io),
          (SELECT COALESCE(sum(fsyncs),0) FROM pg_stat_io),
          (SELECT COALESCE(sum(hits),0) FROM pg_stat_io),
          (SELECT COALESCE(sum(read_time),0) FROM pg_stat_io),
          (SELECT COALESCE(sum(write_time),0) FROM pg_stat_io)
        FROM pg_stat_database d WHERE d.datname=current_database()
        """,db);
    await using var r=await cmd.ExecuteReaderAsync();
    if(!await r.ReadAsync())throw new InvalidOperationException("Missing pg_stat_database");
    return Enumerable.Range(0,MetricNames.Length)
        .Select(i=>r.IsDBNull(i)?0d:Convert.ToDouble(r.GetValue(i),CultureInfo.InvariantCulture)).ToArray();
}
static async Task<(long CpuUsec,long ReadBytes,long WriteBytes)?> ContainerSnapshot(string? container)
{
    if(string.IsNullOrWhiteSpace(container))return null;
    try
    {
        async Task<string> DockerCat(string path)
        {
            using var process=new Process();
            process.StartInfo=new ProcessStartInfo("docker") {
                RedirectStandardOutput=true,RedirectStandardError=true,UseShellExecute=false
            };
            process.StartInfo.ArgumentList.Add("exec");
            process.StartInfo.ArgumentList.Add(container);
            process.StartInfo.ArgumentList.Add("cat");
            process.StartInfo.ArgumentList.Add(path);
            if(!process.Start())throw new InvalidOperationException("docker process failed to start");
            var output=process.StandardOutput.ReadToEndAsync();
            var errors=process.StandardError.ReadToEndAsync();
            await process.WaitForExitAsync();
            if(process.ExitCode!=0)throw new InvalidOperationException(await errors);
            return await output;
        }
        var cpu=await DockerCat("/sys/fs/cgroup/cpu.stat");
        var io=await DockerCat("/sys/fs/cgroup/io.stat");
        var usec=cpu.Split('\n',StringSplitOptions.RemoveEmptyEntries)
            .Where(s=>s.StartsWith("usage_usec ",StringComparison.Ordinal))
            .Select(s=>long.Parse(s.Split(' ',StringSplitOptions.RemoveEmptyEntries)[1],CultureInfo.InvariantCulture))
            .Single();
        long reads=0,writes=0;
        foreach(var line in io.Split('\n',StringSplitOptions.RemoveEmptyEntries))
            foreach(var token in line.Split(' ',StringSplitOptions.RemoveEmptyEntries))
            {
                if(token.StartsWith("rbytes="))reads+=long.Parse(token["rbytes=".Length..],CultureInfo.InvariantCulture);
                if(token.StartsWith("wbytes="))writes+=long.Parse(token["wbytes=".Length..],CultureInfo.InvariantCulture);
            }
        return(usec,reads,writes);
    }
    catch(Exception e)
    {
        Console.Error.WriteLine("PostgreSQL container cgroup sampling unavailable: "+e.Message);
        return null;
    }
}
