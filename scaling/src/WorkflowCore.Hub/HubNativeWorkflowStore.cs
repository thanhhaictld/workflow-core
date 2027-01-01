using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Npgsql;
using NpgsqlTypes;

namespace WorkflowCore.Hub;

/// <summary>Opaque native snapshots plus a durable inbox. Lock order: event lane,
/// workflow, task. Inbox delivery never changes the snapshot revision.</summary>
/// <summary>A native activity result to persist with its authoritative task fencing epoch.</summary>
public sealed record HubNativeCompletion(Guid TaskId, string WorkerId, long Epoch, JsonElement Result);

// Benchmark-only contract. Never expose this through a production HTTP endpoint:
// a caller must already reserve a compatible slot. The live SSE-credit and
// matching-owner integration is deliberately outside this experiment.
public sealed record HubExperimentalContinuationOffer(HubWorkflowCapability Capability, bool ReservedSlot);
public sealed record HubExperimentalContinuationResult(bool Accepted, HubLeasedTask? Continuation);
public sealed class HubNativeWorkflowStore(HubTaskStore tasks, HubDefinitionStore definitions)
{
    private NpgsqlDataSource Source => tasks.DataSource;
    private static JsonElement Json(string value) => JsonDocument.Parse(value).RootElement.Clone();
    // Keep lease eligibility opaque to partial-index matching. After an empty
    // queue is analyzed, state=1 can otherwise make PostgreSQL scan the entire
    // expired-task index instead of probing this completion's primary key.
    internal const string CompleteTaskSql = """
        UPDATE wfc_scale.hub_task SET state=2,owner=NULL,lease_until=NULL,result_json=@result::jsonb,updated_at=now()
        WHERE id=@task AND owner=@owner AND epoch=@epoch
          AND CASE state WHEN 1 THEN lease_until>clock_timestamp() ELSE false END
        """;

    // Keep the dispatch predicate outside the primary-key lookup. Statistics
    // from before an activity burst can make the dispatch index look empty.
    internal const string LockActivityWorkflowSql = """
        WITH task_by_id AS MATERIALIZED (
            SELECT workflow_id,execution_pointer_id,dispatch_key,native_step_id
            FROM wfc_scale.hub_task WHERE id=@task
        )
        SELECT w.id,w.hub_id,w.partition_id,w.native_status,t.execution_pointer_id,t.dispatch_key,t.native_step_id
        FROM task_by_id t JOIN wfc_scale.hub_workflow w ON w.id=t.workflow_id
        WHERE w.execution_mode='native' AND t.dispatch_key IS NOT NULL FOR UPDATE OF w
        """;
    // Fixed per Hub process; false selects the original per-event insert for A/B tests.
    private static readonly bool BatchHistoryEnabled =
        !string.Equals(Environment.GetEnvironmentVariable("WFC_HUB_BATCH_HISTORY_ENABLED"), "false", StringComparison.OrdinalIgnoreCase)
        && Environment.GetEnvironmentVariable("WFC_HUB_BATCH_HISTORY_ENABLED") != "0";
    // P4 experiment: hash-based compact retry receipts instead of persisting
    // the full commit request again in hub_task.result_json.
    // Both v1 and v2 receipts are always readable during rolling deployments.
    private static readonly bool CompactReceiptEnabled =
        string.Equals(Environment.GetEnvironmentVariable("WFC_HUB_NATIVE_COMPACT_RECEIPT"),
            "true", StringComparison.OrdinalIgnoreCase);

    private static string HashCommit(string canonical) =>
        Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(canonical))).ToLowerInvariant();

    // P3 experiment: set-based task and ActivityScheduled history inserts.
    // The activity registration, dispatch-key uniqueness and fenced transaction
    // remain authoritative. OFF preserves the legacy per-activity statements.
    private static readonly bool BulkActivitySql =
        string.Equals(Environment.GetEnvironmentVariable("WFC_HUB_NATIVE_BULK_ACTIVITIES"),
            "true", StringComparison.OrdinalIgnoreCase);

    // P2 experiment: batch inbox consumption and subscription INSERT statements.
    // OFF leaves the original exact-validation and write behavior intact.
    private static readonly bool BulkSubscriptionSql =
        string.Equals(Environment.GetEnvironmentVariable("WFC_HUB_NATIVE_BULK_EVENT_SQL"),
            "true", StringComparison.OrdinalIgnoreCase);

    // P1 experiment: do not execute subscription DELETE/MATCH on commits that
    // cannot have subscriptions. OFF preserves the original SQL path.
    private static readonly bool SkipEmptySubscriptionSql =
        string.Equals(Environment.GetEnvironmentVariable("WFC_HUB_NATIVE_SKIP_EMPTY_SUBS_SQL"),
            "true", StringComparison.OrdinalIgnoreCase);
    private const int HistoryBatchChunkSize = 256;
    // A/B experiment: move history JSON serialization before opening the fenced DB transaction.
    // The actual history INSERTs remain atomic with snapshot, inbox, dispatch and task ACK.
    private static readonly bool PrepareHistoryBeforeTransaction =
        string.Equals(Environment.GetEnvironmentVariable("WFC_HUB_PREPARE_HISTORY_BEFORE_TRANSACTION"),
            "true", StringComparison.OrdinalIgnoreCase);

    private static string SerializeHistoryChunk(HubNativeCommit request, int offset) =>
        JsonSerializer.Serialize(request.History.Skip(offset).Take(HistoryBatchChunkSize)
            .Select(history => new
            {
                step = history.StepId,
                task = request.TaskId,
                activity = history.ActivityType,
                eventType = history.EventType,
                pointer = history.PointerId,
                parent = history.ParentId,
                scope = history.Scope,
                attempt = history.Attempt,
                payload = history.Payload
            }));
    private static KeyValuePair<string, object?> HistoryModeTag =>
        new("history_mode", BatchHistoryEnabled ? "batch" : "legacy");

    // Temporary benchmark/rollback switch. The default path only takes the
    // Hub event lane when a native commit installs or removes subscriptions.
    // It is NOT safe to remove the lane for subscription commits: doing so
    // races a concurrent PublishEvent and can permanently lose wakeups.
    private static readonly bool AlwaysLockHubForNativeCommit =
        string.Equals(Environment.GetEnvironmentVariable("WFC_HUB_NATIVE_EVENT_LANE_MODE"),
            "hub", StringComparison.OrdinalIgnoreCase);

    private static KeyValuePair<string, object?> EventLaneModeTag =>
        new("event_lane_mode", AlwaysLockHubForNativeCommit ? "hub" : "subscriptions");

    internal static NpgsqlCommand Command(NpgsqlConnection db, NpgsqlTransaction tx,
        string sql, params (string Name, object? Value)[] values)
    {
        var command = new NpgsqlCommand(sql, db, tx);
        foreach (var (name, value) in values)
            if (value is null) command.Parameters.Add(name, NpgsqlDbType.Text).Value = DBNull.Value;
            else command.Parameters.AddWithValue(name, value);
        return command;
    }

    internal static async Task Execute(NpgsqlConnection db, NpgsqlTransaction tx,
        string sql, CancellationToken ct, params (string Name, object? Value)[] values)
    {
        await using var cmd = Command(db, tx, sql, values);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task EventLane(NpgsqlConnection db, NpgsqlTransaction tx, string hub,
        string operation, CancellationToken ct)
    {
        var lockStarted = System.Diagnostics.Stopwatch.GetTimestamp();
        await using var cmd = Command(db, tx,
            "SELECT pg_advisory_xact_lock(hashtextextended(@hub,12012))", ("hub", hub));
        await cmd.ExecuteNonQueryAsync(ct);
        HubTelemetry.NativeEventLaneLockWait.Record(
            System.Diagnostics.Stopwatch.GetElapsedTime(lockStarted).TotalSeconds,
            new KeyValuePair<string, object?>("operation", operation),
            HistoryModeTag, EventLaneModeTag);
    }

    public Task<HubNativeRuntime?> GetRuntimeAsync(Guid id, CancellationToken ct) =>
        GetRuntimeCoreAsync(id, null, null, ct);

    internal async Task<HubNativeRuntime?> GetRuntimeForLeaseAsync(Guid id, string hub, string ownerPrefix,
        CancellationToken ct)
    {
        try { return await GetRuntimeCoreAsync(id, hub, ownerPrefix, ct); }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.SerializationFailure)
        { return null; }
    }

    private async Task<HubNativeRuntime?> GetRuntimeCoreAsync(Guid id, string? scope, string? ownerPrefix,
        CancellationToken ct)
    {
        // One repeatable-read snapshot ensures inbox and workflow data agree.
        await using var db = await Source.OpenConnectionAsync(ct);
        await using var tx = await db.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct);
        string hub, definition, status, input; int version; long revision;
        JsonElement? snapshot; DateTime created;
        await using (var cmd = Command(db, tx, """
            SELECT hub_id,definition_id,definition_version,revision,native_status,
                   input_json::text,native_snapshot::text,created_at
            FROM wfc_scale.hub_workflow WHERE id=@id AND execution_mode='native'
            """ + (scope is null ? "" : HubTaskStore.ScopedRuntimeLeaseSql), ("id", id)))
        {
            if (scope is not null)
            {
                cmd.Parameters.AddWithValue("hub", scope);
                cmd.Parameters.AddWithValue("prefix", ownerPrefix!);
                cmd.Parameters.AddWithValue("task_type", "__native_workflow__");
            }
            await using var r = await cmd.ExecuteReaderAsync(ct);
            if (!await r.ReadAsync(ct)) return null;
            hub=r.GetString(0); definition=r.GetString(1); version=r.GetInt32(2);
            revision=r.GetInt64(3); status=r.GetString(4); input=r.GetString(5);
            snapshot=r.IsDBNull(6)?null:Json(r.GetString(6)); created=r.GetDateTime(7);
        }
        var messages = new List<HubNativeMessage>();
        await using (var cmd = Command(db, tx, """
            SELECT id,pointer_id,kind,payload::text FROM wfc_scale.hub_native_inbox
            WHERE workflow_id=@id AND NOT consumed ORDER BY id
            """, ("id", id)))
        {
            await using var r=await cmd.ExecuteReaderAsync(ct);
            while(await r.ReadAsync(ct)) messages.Add(new(r.GetInt64(0),r.GetString(1),r.GetString(2),Json(r.GetString(3))));
        }
        await tx.CommitAsync(ct);
        return new(1,id,hub,definition,version,revision,status,Json(input),snapshot,messages.ToArray(),created);
    }

    public async Task<HubTransitionResult?> CommitAsync(Guid id, HubNativeCommit request, CancellationToken ct)
        => (await CommitWithRoutingAsync(id, request, ct))?.Result;

    // Gateway notification metadata stays outside the public REST acknowledgement.
    public sealed record CommitOutcome(HubTransitionResult Result, string HubId);

    public async Task<CommitOutcome?> CommitWithRoutingAsync(Guid id, HubNativeCommit request, CancellationToken ct)
    {
        var commitStarted = System.Diagnostics.Stopwatch.GetTimestamp();
        if(request.ProtocolVersion is not (1 or 2 or 3) || request.TaskId==Guid.Empty || request.Epoch<1 || request.ExpectedRevision<0 ||
           string.IsNullOrWhiteSpace(request.WorkerId) || request.WorkerId.Length>128 ||
           request.Status is not ("Runnable" or "Suspended" or "Complete" or "Terminated") ||
           request.Snapshot.ValueKind!=JsonValueKind.Object || request.Snapshot.GetRawText().Length>4*1024*1024 ||
           request.Subscriptions is null || request.Activities is null || request.History is null || request.ConsumedInbox is null ||
           request.Subscriptions.Length>10000 || request.Activities.Length>10000 || request.History.Length>20000 ||
           request.ConsumedInbox.Length>20000 || request.Subscriptions.Any(s=>s.PointerId.Length>100 ||
               s.EventName.Length>200 || s.EventKey.Length>200) ||
           request.Activities.Any(a=>string.IsNullOrWhiteSpace(a.DispatchKey) || a.DispatchKey.Length>200 ||
               a.PointerId.Length>100 || a.StepId<0 || a.Input.ValueKind!=JsonValueKind.Object || a.Input.GetRawText().Length>65536) ||
           request.Timer is { StepId: <0 } || request.Timer?.PointerId.Length>100)
            throw new ArgumentException("Invalid native commit");
        if (request.Activities.Any(a => a.Affinity is not null) && request.ProtocolVersion < 2)
            throw new ArgumentException("Required processor affinity needs protocol 2 or later");
        if (request.Activities.Any(a => a.Affinity?.HasExtendedPolicy == true) && request.ProtocolVersion != 3)
            throw new ArgumentException("Extended processor affinity needs protocol 3");
        if (request.ProtocolVersion >= 2 && !HubAffinityRollout.Enabled)
            throw new InvalidOperationException("Required processor affinity is disabled");
        if (request.ProtocolVersion == 3 && !HubAffinityRollout.ExtendedEnabled)
            throw new InvalidOperationException("Extended processor affinity is disabled");
        foreach (var activity in request.Activities) activity.Affinity?.Validate();
        if (request.ObsoleteDispatches is { } obsolete &&
            (request.ActiveDispatches is null || (obsolete.Length > 0 &&
                (obsolete.Any(key => string.IsNullOrWhiteSpace(key) || key.Length > 200) ||
                 obsolete.Intersect(request.ActiveDispatches, StringComparer.Ordinal).Any()))))
            throw new ArgumentException("Invalid obsolete dispatch keys");
        // The full active set defines commit identity. Keep the same receipt format
        // on both Hub versions so another replica can acknowledge a lost response.
        var receiptRequest = request.ObsoleteDispatches is null ? request : request with { ObsoleteDispatches = null };
        var canonical = JsonSerializer.Serialize(receiptRequest);
        // Compute the digest outside the row-locked transaction when enabled.
        // Disabled replicas can still verify v2 receipts on exact replay.
        var canonicalHash = CompactReceiptEnabled ? HashCommit(canonical) : null;
        // CPU-only preparation is safe before the transaction: the request is already
        // validated and no database state is read. All writes are still fenced.
        string[]? preparedHistory = null;
        if (PrepareHistoryBeforeTransaction && BatchHistoryEnabled)
        {
            preparedHistory = Enumerable.Range(0, (request.History.Length + HistoryBatchChunkSize - 1) / HistoryBatchChunkSize)
                .Select(index => SerializeHistoryChunk(request, index * HistoryBatchChunkSize))
                .ToArray();
        }
        await using var db = await Source.OpenConnectionAsync(ct);
        await using var tx = await db.BeginTransactionAsync(ct);
        string hub;
        bool hasExistingSubscriptions;
        // A single query avoids an extra DB round trip on the hot path. New
        // subscriptions are declared by the commit request; old subscriptions
        // must be protected too, because this commit replaces/removes them.
        await using(var lookup=Command(db,tx,"""
            SELECT w.hub_id, EXISTS (
                SELECT 1 FROM wfc_scale.hub_native_subscription s
                WHERE s.workflow_id=w.id
            )
            FROM wfc_scale.hub_workflow w
            WHERE w.id=@id AND w.execution_mode='native'
            """,("id",id)))
        {
            await using var reader=await lookup.ExecuteReaderAsync(ct);
            if(!await reader.ReadAsync(ct))return null;
            hub=reader.GetString(0);
            hasExistingSubscriptions=reader.GetBoolean(1);
        }
        var requiresEventLane = AlwaysLockHubForNativeCommit ||
            hasExistingSubscriptions || request.Subscriptions.Length>0;
        // Lock order for event-sensitive commits is unchanged:
        // event lane -> workflow row -> task row. Without subscriptions,
        // the workflow row + fenced task lease alone serialize this workflow,
        // while other workflows in the same Hub may commit independently.
        if(requiresEventLane)
            await EventLane(db,tx,hub,"native_commit",ct);
        else
            HubTelemetry.NativeEventLaneBypass.Add(1,
                new KeyValuePair<string, object?>("operation","native_commit"),
                EventLaneModeTag);
        int partition;long revision;string status;
        var rowLockStarted=System.Diagnostics.Stopwatch.GetTimestamp();
        await using(var cmd=Command(db,tx,"""
            SELECT partition_id,revision,native_status FROM wfc_scale.hub_workflow
            WHERE id=@id FOR UPDATE
            """,("id",id)))
        {
            await using var r=await cmd.ExecuteReaderAsync(ct);
            if(!await r.ReadAsync(ct))return null;
            partition=r.GetInt32(0);revision=r.GetInt64(1);status=r.GetString(2);
        }
        HubTelemetry.NativeWorkflowRowLockDuration.Record(
            System.Diagnostics.Stopwatch.GetElapsedTime(rowLockStarted).TotalSeconds,
            EventLaneModeTag);
        await using(var cmd=Command(db,tx,"""
            SELECT state,owner,last_owner,epoch,lease_until,result_json::text
            FROM wfc_scale.hub_task WHERE id=@task AND workflow_id=@id
              AND task_type='__native_workflow__' FOR UPDATE
            """,("task",request.TaskId),("id",id)))
        {
            await using var r=await cmd.ExecuteReaderAsync(ct);
            if(!await r.ReadAsync(ct))return null;
            if(r.GetInt16(0)==2 && r.GetInt64(3)==request.Epoch && !r.IsDBNull(2) &&
               r.GetString(2)==request.WorkerId && !r.IsDBNull(5))
            {
                var stored=Json(r.GetString(5));
                var exactLegacy = stored.TryGetProperty("commit",out var previous) &&
                    JsonElement.DeepEquals(previous,Json(canonical));
                var exactCompact = !exactLegacy &&
                    stored.TryGetProperty("receiptVersion",out var version) &&
                    version.ValueKind==JsonValueKind.Number && version.GetInt32()==2 &&
                    stored.TryGetProperty("commitHash",out var hash) &&
                    hash.ValueKind==JsonValueKind.String &&
                    string.Equals(hash.GetString(),canonicalHash??HashCommit(canonical),
                        StringComparison.Ordinal);
                if(exactLegacy || exactCompact)
                {
                    return new(new(id,stored.GetProperty("revision").GetInt64(),
                        stored.GetProperty("status").GetString()!,true),hub);
                }
                return null;
            }
            if(r.GetInt16(0)!=1 || r.IsDBNull(1) || r.GetString(1)!=request.WorkerId ||
               r.GetInt64(3)!=request.Epoch || r.IsDBNull(4) || r.GetDateTime(4)<=DateTime.UtcNow ||
               revision!=request.ExpectedRevision)return null;
        }
        // A status change invalidates in-flight snapshots by incrementing revision.
        if(status is "Complete" or "Terminated")return null;
        var routes = new Dictionary<(string Activity, int Version), HubTaskRoute>();
        var dispatchKeys=request.Activities.Select(activity=>activity.DispatchKey)
            .Distinct(StringComparer.Ordinal).ToArray();
        var existingDispatchKeys=new HashSet<string>(StringComparer.Ordinal);
        if(dispatchKeys.Length>0 && (request.Status is "Runnable" or "Suspended"))
        {
            await using var existing=Command(db,tx,"""
                SELECT dispatch_key FROM wfc_scale.hub_task
                WHERE workflow_id=@id AND dispatch_key=ANY(@keys)
                """,("id",id),("keys",dispatchKeys));
            await using var rows=await existing.ExecuteReaderAsync(ct);
            while(await rows.ReadAsync(ct))existingDispatchKeys.Add(rows.GetString(0));
        }
        var obsoleteDispatches = request.ObsoleteDispatches is { Length: > 0 } removed
            ? new HashSet<string>(removed, StringComparer.Ordinal) : null;
        if (BulkSubscriptionSql)
        {
            var distinctIds=request.ConsumedInbox.Distinct().ToArray();
            if(distinctIds.Length>0)
            {
                var returned=new HashSet<long>();
                await using var batch=Command(db,tx,"""
                    UPDATE wfc_scale.hub_native_inbox SET consumed=true
                    WHERE workflow_id=@id AND id=ANY(@message_ids) AND NOT consumed
                    RETURNING id, CASE WHEN kind='Activity' THEN source_key END
                    """,("id",id),("message_ids",distinctIds));
                await using var rows=await batch.ExecuteReaderAsync(ct);
                while(await rows.ReadAsync(ct))
                {
                    returned.Add(rows.GetInt64(0));
                    if(!rows.IsDBNull(1))
                        obsoleteDispatches?.Remove(rows.GetString(1));
                }
                // Preserve per-message exactness and atomic rollback on a
                // stale/duplicate/already-consumed/unknown inbox message.
                if(returned.Count!=distinctIds.Length)
                    throw new ArgumentException("Unknown or already consumed inbox message");
            }
        }
        else
        {
            foreach(var consumed in request.ConsumedInbox.Distinct())
            {
                await using var cmd=Command(db,tx,"""
                    UPDATE wfc_scale.hub_native_inbox SET consumed=true
                    WHERE id=@message AND workflow_id=@id AND NOT consumed
                    RETURNING CASE WHEN kind='Activity' THEN source_key END
                    """,("message",consumed),("id",id));
                var sourceKey = await cmd.ExecuteScalarAsync(ct);
                if (sourceKey is null) throw new ArgumentException("Unknown or already consumed inbox message");
                if (sourceKey is string dispatchKey) obsoleteDispatches?.Remove(dispatchKey);
            }
        }
        if (!SkipEmptySubscriptionSql || hasExistingSubscriptions)
            await Execute(db,tx,"DELETE FROM wfc_scale.hub_native_subscription WHERE workflow_id=@id",ct,("id",id));
        if(BulkSubscriptionSql && request.Subscriptions.Length>0)
        {
            // A single typed set-based INSERT, still protected by the same Hub
            // event lane + workflow row + fenced task transaction.
            var bulkSubscriptions=JsonSerializer.Serialize(request.Subscriptions.Select(subscription=>new {
                pointer_id=subscription.PointerId,
                event_name=subscription.EventName,
                event_key=subscription.EventKey,
                as_of=subscription.AsOf.ToUniversalTime()
            }));
            await Execute(db,tx,"""
                INSERT INTO wfc_scale.hub_native_subscription
                    (workflow_id,pointer_id,event_name,event_key,as_of)
                SELECT @id,s.pointer_id,s.event_name,s.event_key,s.as_of
                FROM jsonb_to_recordset(@subscriptions::jsonb) AS s(
                    pointer_id text,event_name text,event_key text,as_of timestamptz)
                """,ct,("id",id),("subscriptions",bulkSubscriptions));
        }
        else
        {
            foreach(var subscription in request.Subscriptions)
                await Execute(db,tx,"""
                    INSERT INTO wfc_scale.hub_native_subscription(workflow_id,pointer_id,event_name,event_key,as_of)
                    VALUES(@id,@pointer,@name,@key,@asof)
                    """,ct,("id",id),("pointer",subscription.PointerId),("name",subscription.EventName),
                    ("key",subscription.EventKey),("asof",subscription.AsOf.ToUniversalTime()));
        }
        if (obsoleteDispatches is { Count: > 0 })
        {
            // Keep separate statements in one round trip. Closing attempts needs a
            // fresh snapshot if the task update waited for admission to commit.
            await Execute(db,tx,"""
                UPDATE wfc_scale.hub_task SET state=3,owner=NULL,lease_until=NULL,
                  last_error='Native pointer cancelled',updated_at=now()
                WHERE workflow_id=@id AND dispatch_key IS NOT NULL AND state IN (0,1)
                  AND dispatch_key=ANY(@obsolete);
                UPDATE wfc_scale.hub_task_attempt a SET outcome='Cancelled',finished_at=clock_timestamp()
                FROM wfc_scale.hub_task t WHERE a.task_id=t.id AND t.workflow_id=@id
                  AND t.dispatch_key IS NOT NULL AND t.dispatch_key=ANY(@obsolete)
                  AND a.workflow_id=@id AND t.last_error='Native pointer cancelled' AND a.finished_at IS NULL
                """, ct, ("id", id), ("obsolete", obsoleteDispatches.ToArray()));
        }
        else if(request.ObsoleteDispatches is null && request.ActiveDispatches is string[] active)
        {
            await Execute(db,tx,"""
                UPDATE wfc_scale.hub_task SET state=3,owner=NULL,lease_until=NULL,
                  last_error='Native pointer cancelled',updated_at=now()
                WHERE workflow_id=@id AND dispatch_key IS NOT NULL AND state IN (0,1)
                  AND NOT (dispatch_key=ANY(@active));
                UPDATE wfc_scale.hub_task_attempt a SET outcome='Cancelled',finished_at=clock_timestamp()
                FROM wfc_scale.hub_task t WHERE a.task_id=t.id AND t.workflow_id=@id
                  AND a.workflow_id=@id
                  AND t.last_error='Native pointer cancelled' AND a.finished_at IS NULL
                """,ct,("id",id),("active",active));
        }
        if(request.Status is "Runnable" or "Suspended")
        {
            if(BulkActivitySql)
                await ScheduleActivitiesBulkAsync(db,tx,definitions,request.Activities,id,hub,
                    partition,existingDispatchKeys,routes,ct);
            else
            {
                foreach(var activity in request.Activities)
                {
                    if (!existingDispatchKeys.Add(activity.DispatchKey)) continue;
                    var key = (activity.ActivityType, activity.Version);
                    if (!routes.TryGetValue(key, out var route))
                    {
                        route = await definitions.ResolveAsync(hub, activity.ActivityType, activity.Version, ct, db, tx)
                            ?? throw new KeyNotFoundException("Unregistered native activity");
                        routes.Add(key, route);
                    }
                    if (partition >= route.PartitionCount)
                        throw new InvalidOperationException("Activity partition mismatch");
                    var task=Guid.NewGuid();
                    await HubRemoteWorkflowStore.InsertActivityAsync(db,tx,task,id,hub,partition,null,route,
                        activity.Input.GetRawText(),ct,activity.PointerId,activity.DispatchKey,
                        activity.StepId,activity.NotBefore,activity.Affinity);
                    await HubRemoteWorkflowStore.JournalAsync(db,tx,id,activity.StepId,task,activity.ActivityType,"ActivityScheduled",
                        JsonSerializer.Serialize(new{executionPointerId=activity.PointerId,activity.DispatchKey}),ct);
                }
            }
            if (!SkipEmptySubscriptionSql || request.Subscriptions.Length > 0)
                await MatchEvents(db,tx,id,hub,ct);
        }
        await Execute(db,tx,"""
            WITH cancelled AS (
              UPDATE wfc_scale.hub_timer SET state=2,cancelled_at=clock_timestamp()
              WHERE workflow_id=@id AND state=0 RETURNING id,step_index,execution_pointer_id
            ) INSERT INTO wfc_scale.hub_workflow_event(workflow_id,step_index,activity_type,event_type,execution_pointer_id,payload)
              SELECT @id,step_index,'__native_workflow__','TimerCancelled',execution_pointer_id,jsonb_build_object('timerId',id)
              FROM cancelled
            """,ct,("id",id));
        if(request.Status=="Runnable" && request.WakeAt is DateTime deadline && !request.Runnable)
        {
            var timerId=Guid.NewGuid();
            await Execute(db,tx,"""
                INSERT INTO wfc_scale.hub_timer(id,workflow_id,hub_id,partition_id,step_index,timer_key,generation,due_at,scheduled_revision,execution_pointer_id)
                VALUES(@timer,@id,@hub,@partition,@step,'native-wakeup',@revision,@due,@revision,@pointer);
                INSERT INTO wfc_scale.hub_workflow_event(workflow_id,step_index,activity_type,event_type,execution_pointer_id,payload)
                VALUES(@id,@step,'__native_workflow__','TimerScheduled',@pointer,jsonb_build_object('timerId',@timer,'dueAt',@due))
                """,ct,("timer",timerId),("id",id),("hub",hub),("partition",partition),("step",request.Timer?.StepId??0),
                ("revision",revision+1),("due",deadline.ToUniversalTime()),("pointer",request.Timer?.PointerId));
        }
        var historyStarted = System.Diagnostics.Stopwatch.GetTimestamp();
        if (BatchHistoryEnabled)
        {
            // Ordering is preserved with WITH ORDINALITY (also across chunks).
            // All writes remain in the existing task-lease-fenced transaction.
            for (var offset = 0; offset < request.History.Length; offset += HistoryBatchChunkSize)
            {
                var values = preparedHistory is null
                    ? SerializeHistoryChunk(request, offset)
                    : preparedHistory[offset / HistoryBatchChunkSize];
                await Execute(db, tx, """
                    INSERT INTO wfc_scale.hub_workflow_event
                        (workflow_id,step_index,task_id,activity_type,event_type,
                         execution_pointer_id,parent_pointer_id,scope,attempt,payload)
                    SELECT @id,(item->>'step')::integer,
                           (item->>'task')::uuid,
                           COALESCE(item->>'activity','__native_workflow__'),
                           item->>'eventType',item->>'pointer',item->>'parent',
                           item->'scope',(item->>'attempt')::integer,
                           NULLIF(item->'payload','null'::jsonb)
                    FROM jsonb_array_elements(@history::jsonb) WITH ORDINALITY AS h(item, ordinal)
                    ORDER BY ordinal
                    """, ct, ("id", id), ("history", values));
            }
        }
        else
        {
            // Exact original path retained temporarily as a performance control.
            foreach (var history in request.History)
                await Execute(db,tx,"""
                    INSERT INTO wfc_scale.hub_workflow_event(workflow_id,step_index,task_id,activity_type,event_type,
                        execution_pointer_id,parent_pointer_id,scope,attempt,payload)
                    VALUES(@id,@step,@task,COALESCE(@activity,'__native_workflow__'),@event,@pointer,@parent,@scope::jsonb,@attempt,@payload::jsonb)
                    """,ct,("id",id),("step",history.StepId),("task",request.TaskId),("event",history.EventType),
                    ("pointer",history.PointerId),("parent",history.ParentId),("scope",JsonSerializer.Serialize(history.Scope)),
                    ("attempt",history.Attempt),("payload",history.Payload?.GetRawText()),("activity",history.ActivityType));
        }
        HubTelemetry.NativeHistoryWriteDuration.Record(
            System.Diagnostics.Stopwatch.GetElapsedTime(historyStarted).TotalSeconds, HistoryModeTag);
        HubTelemetry.NativeHistoryEventsPerCommit.Record(request.History.Length, HistoryModeTag);
        var nextStatus=request.Status;
        await Execute(db,tx,"""
            UPDATE wfc_scale.hub_workflow SET native_snapshot=@snapshot::jsonb,native_status=@status,
              waiting_for=CASE WHEN @waiting THEN 'native' ELSE NULL END,
              state=@state,revision=revision+1,updated_at=now(),
              completed_at=CASE WHEN @state>=2 THEN now() ELSE NULL END
            WHERE id=@id
            """,ct,("snapshot",request.Snapshot.GetRawText()),("status",nextStatus),
            ("state",(short)(nextStatus=="Complete"?2:nextStatus=="Terminated"?3:1)),("id",id),
            ("waiting",nextStatus is "Runnable" or "Suspended" && !request.Runnable));
        // Keep revision and status for lost-response retries. v2 stores a
        // SHA-256 of the same canonical request previously embedded as JSON.
        // The full snapshot/history remain in authoritative workflow tables.
        var receiptJson = CompactReceiptEnabled
            ? JsonSerializer.Serialize(new {receiptVersion=2,commitHash=canonicalHash,
                revision=revision+1,status=nextStatus})
            : JsonSerializer.Serialize(new {commit=receiptRequest,revision=revision+1,status=nextStatus});
        await using(var ack=Command(db,tx,CompleteTaskSql,("task",request.TaskId),("owner",request.WorkerId),("epoch",request.Epoch),
            ("result",receiptJson)))
            if(await ack.ExecuteNonQueryAsync(ct)!=1)return null;
        if(nextStatus=="Runnable")
        {
            await using var pending=Command(db,tx,"SELECT 1 FROM wfc_scale.hub_native_inbox WHERE workflow_id=@id AND NOT consumed LIMIT 1",("id",id));
            if(request.Runnable || await pending.ExecuteScalarAsync(ct) is not null)
                await WakeAsync(db,tx,id,hub,partition,ct);
        }
        else if(nextStatus is "Complete" or "Terminated")
            await RetireAsync(db,tx,id,ct);
        await tx.CommitAsync(ct);
        HubTelemetry.NativeCommitDuration.Record(
            System.Diagnostics.Stopwatch.GetElapsedTime(commitStarted).TotalSeconds,
            HistoryModeTag, EventLaneModeTag);
        if(nextStatus=="Complete")HubTelemetry.WorkflowsCompleted.Add(1,HubTelemetry.HubTag(hub));
        if(nextStatus=="Terminated")HubTelemetry.WorkflowsFailed.Add(1,HubTelemetry.HubTag(hub));
        return new(new(id,revision+1,nextStatus,false),hub);
    }


    // In a parallel workflow the old implementation generated two SQL commands
    // for every dispatch: one task INSERT and one ActivityScheduled event INSERT.
    // This path sends two set-based statements per chunk, in the SAME fenced
    // workflow transaction. Identities and journal payloads are constructed
    // before either INSERT so neither table has to infer another table's order.
    private static async Task ScheduleActivitiesBulkAsync(
        NpgsqlConnection db,NpgsqlTransaction tx,HubDefinitionStore definitions,
        HubNativeDispatch[] activities,Guid workflow,string hub,int partition,
        HashSet<string> existingDispatchKeys,
        Dictionary<(string Activity,int Version),HubTaskRoute> routes,
        CancellationToken ct)
    {
        var rows=new List<object>();
        foreach(var activity in activities)
        {
            if(!existingDispatchKeys.Add(activity.DispatchKey))continue;
            var key=(activity.ActivityType,activity.Version);
            if(!routes.TryGetValue(key,out var route))
            {
                route=await definitions.ResolveAsync(hub,activity.ActivityType,activity.Version,ct,db,tx)
                    ??throw new KeyNotFoundException("Unregistered native activity");
                routes.Add(key,route);
            }
            if(partition>=route.PartitionCount)
                throw new InvalidOperationException("Activity partition mismatch");
            rows.Add(new {
                task_id=Guid.NewGuid(),
                task_type=route.TaskType,
                task_version=route.Version,
                pointer=activity.PointerId,
                dispatch=activity.DispatchKey,
                step=activity.StepId,
                payload=activity.Input,
                due=activity.NotBefore?.ToUniversalTime(),
                required_region=activity.Affinity?.RequiredRegion,
                required_node_id=activity.Affinity?.RequiredNodeId,
                preferred_region=activity.Affinity?.PreferredRegion,
                preferred_node_id=activity.Affinity?.PreferredNodeId,
                required_labels=activity.Affinity?.RequiredLabels is { Count: > 0 } labels ? labels : null,
                fallback_seconds=activity.Affinity?.EffectiveFallbackSeconds,
                activity_type=activity.ActivityType,
                journal=new {executionPointerId=activity.PointerId,activity.DispatchKey}
            });
        }
        // Keep statement size bounded even when a workflow schedules thousands
        // of branches. Each chunk persists the tasks before its history records.
        const int chunkSize=128;
        for(var start=0;start<rows.Count;start+=chunkSize)
        {
            var data=JsonSerializer.Serialize(rows.Skip(start).Take(chunkSize));
            await Execute(db,tx,"""
                INSERT INTO wfc_scale.hub_task
                  (id,hub_id,partition_id,task_type,task_version,workflow_id,
                   workflow_step,payload,execution_pointer_id,dispatch_key,
                   native_step_id,due_at,admission,required_region,required_node_id,
                   preferred_region,preferred_node_id,required_labels,affinity_fallback_seconds,affinity_fallback_at)
                SELECT (e.item->>'task_id')::uuid,@hub,@partition,
                   e.item->>'task_type',(e.item->>'task_version')::integer,@id,
                   NULL,e.item->'payload',e.item->>'pointer',e.item->>'dispatch',
                   (e.item->>'step')::integer,
                   COALESCE((e.item->>'due')::timestamptz,now()),1,e.item->>'required_region',e.item->>'required_node_id',
                   e.item->>'preferred_region',e.item->>'preferred_node_id',NULLIF(e.item->'required_labels','null'::jsonb),
                   (e.item->>'fallback_seconds')::integer,
                   CASE WHEN e.item->>'fallback_seconds' IS NOT NULL THEN
                     GREATEST(now(),(e.item->>'due')::timestamptz)+make_interval(secs=>(e.item->>'fallback_seconds')::integer) END
                FROM jsonb_array_elements(@data::jsonb) WITH ORDINALITY AS e(item,ord)
                ORDER BY e.ord
                """,ct,("id",workflow),("hub",hub),("partition",partition),("data",data));
            await Execute(db,tx,"""
                INSERT INTO wfc_scale.hub_workflow_event
                  (workflow_id,step_index,task_id,activity_type,event_type,payload)
                SELECT @id,(e.item->>'step')::integer,(e.item->>'task_id')::uuid,
                   e.item->>'activity_type','ActivityScheduled',e.item->'journal'
                FROM jsonb_array_elements(@data::jsonb) WITH ORDINALITY AS e(item,ord)
                ORDER BY e.ord
                """,ct,("id",workflow),("data",data));
        }
    }

    internal static async Task WakeAsync(NpgsqlConnection db,NpgsqlTransaction tx,Guid id,string hub,int partition,CancellationToken ct)
    {
        await Execute(db,tx,"""
            INSERT INTO wfc_scale.hub_task(id,hub_id,partition_id,task_type,task_version,workflow_id,payload,admission)
            SELECT @task,@hub,@partition,'__native_workflow__',1,@id,'{}'::jsonb,1
            FROM wfc_scale.hub_workflow WHERE id=@id AND native_status='Runnable'
            ON CONFLICT DO NOTHING
            """,ct,("task",Guid.NewGuid()),("hub",hub),("partition",partition),("id",id));
    }

    private static async Task MatchEvents(NpgsqlConnection db,NpgsqlTransaction tx,Guid id,string hub,CancellationToken ct)
    {
        await Execute(db,tx,"""
            INSERT INTO wfc_scale.hub_native_inbox(workflow_id,pointer_id,kind,source_key,payload)
            SELECT s.workflow_id,s.pointer_id,'Event',e.id::text,e.data
            FROM wfc_scale.hub_native_subscription s
            CROSS JOIN LATERAL (
              SELECT id,data FROM wfc_scale.hub_native_event e
              WHERE e.hub_id=@hub AND e.event_name=s.event_name AND e.event_key=s.event_key
                AND e.effective_at>=s.as_of AND e.effective_at<=clock_timestamp()
                AND NOT EXISTS(SELECT 1 FROM wfc_scale.hub_native_inbox i
                    WHERE i.workflow_id=s.workflow_id AND i.pointer_id=s.pointer_id
                      AND i.kind='Event' AND i.source_key=e.id::text)
              ORDER BY e.effective_at,e.id LIMIT 1
            ) e WHERE s.workflow_id=@id
              AND NOT EXISTS(SELECT 1 FROM wfc_scale.hub_native_inbox i
                  WHERE i.workflow_id=s.workflow_id AND i.pointer_id=s.pointer_id AND i.kind='Event' AND NOT i.consumed)
            ON CONFLICT DO NOTHING
            """,ct,("hub",hub),("id",id));
    }

    public async Task PublishEventAsync(string hub,HubNativeEvent request,CancellationToken ct)
    {
        if(string.IsNullOrWhiteSpace(hub)||hub.Length>80||string.IsNullOrWhiteSpace(request.EventName)||
           request.EventName.Length>200||request.EventKey.Length>200||request.EventName.StartsWith("__hub",StringComparison.Ordinal)||
           string.IsNullOrWhiteSpace(request.IdempotencyKey)||request.IdempotencyKey.Length>128||request.Data.GetRawText().Length>65536)
            throw new ArgumentException("Invalid native event");
        await using var db=await Source.OpenConnectionAsync(ct);
        await using var tx=await db.BeginTransactionAsync(ct);
        await EventLane(db,tx,hub,"publish_event",ct);
        await Execute(db,tx,"""
            INSERT INTO wfc_scale.hub_native_event(hub_id,event_name,event_key,data,effective_at,request_key)
            VALUES(@hub,@name,@key,@data::jsonb,COALESCE(@at::timestamptz,clock_timestamp()),@request)
            ON CONFLICT DO NOTHING
            """,ct,("hub",hub),("name",request.EventName),("key",request.EventKey),("data",request.Data.GetRawText()),
            ("at",request.EffectiveAt is DateTime at?at.ToUniversalTime():null),("request",request.IdempotencyKey));
        await using(var check=Command(db,tx,"""
            SELECT 1 FROM wfc_scale.hub_native_event WHERE hub_id=@hub AND request_key=@request
              AND event_name=@name AND event_key=@key AND data=@data::jsonb
              AND (@at::timestamptz IS NULL OR effective_at=@at::timestamptz)
            """,("hub",hub),("name",request.EventName),("key",request.EventKey),("data",request.Data.GetRawText()),
            ("at",request.EffectiveAt is DateTime date?date.ToUniversalTime():null),("request",request.IdempotencyKey)))
            if(await check.ExecuteScalarAsync(ct) is null)throw new InvalidOperationException("Event idempotency key reused");
        var workflows=new List<(Guid Id,int Partition)>();
        await using(var cmd=Command(db,tx,"""
            SELECT w.id,w.partition_id FROM wfc_scale.hub_workflow w
            WHERE w.hub_id=@hub AND w.execution_mode='native' AND w.native_status IN ('Runnable','Suspended')
              AND EXISTS(SELECT 1 FROM wfc_scale.hub_native_subscription s
                         WHERE s.workflow_id=w.id AND s.event_name=@name AND s.event_key=@key)
            ORDER BY w.id FOR UPDATE
            """,("hub",hub),("name",request.EventName),("key",request.EventKey)))
        {
            await using var r=await cmd.ExecuteReaderAsync(ct);
            while(await r.ReadAsync(ct))workflows.Add((r.GetGuid(0),r.GetInt32(1)));
        }
        foreach(var workflow in workflows)
        {
            await MatchEvents(db,tx,workflow.Id,hub,ct);
            await WakeAsync(db,tx,workflow.Id,hub,workflow.Partition,ct);
        }
        await tx.CommitAsync(ct);
    }

    public async Task<bool> IsActivityAsync(Guid task,CancellationToken ct)
    {
        await using var cmd=Source.CreateCommand("SELECT 1 FROM wfc_scale.hub_task WHERE id=@id AND dispatch_key IS NOT NULL");
        cmd.Parameters.AddWithValue("id",task);
        return await cmd.ExecuteScalarAsync(ct) is not null;
    }

    /// <summary>Bounded scheduler reconciliation for future-effective events and
    /// activity transport attempts exhausted without a result. All delivery is durable.</summary>
    internal static async Task SweepInboxAsync(HubTaskStore tasks,int take,CancellationToken ct)
    {
        var candidates=new List<(Guid Id,string Hub)>();
        await using(var cmd=tasks.DataSource.CreateCommand("""
            SELECT DISTINCT candidates.id,candidates.hub_id FROM (
              SELECT w.id,w.hub_id
              FROM wfc_scale.hub_native_subscription s
              JOIN wfc_scale.hub_workflow w ON w.id=s.workflow_id
              JOIN wfc_scale.hub_native_event e ON e.hub_id=w.hub_id AND e.event_name=s.event_name AND e.event_key=s.event_key
              WHERE w.execution_mode='native' AND w.native_status IN ('Runnable','Suspended')
                AND e.effective_at>=s.as_of AND e.effective_at<=now()
                AND NOT EXISTS(SELECT 1 FROM wfc_scale.hub_native_inbox i WHERE i.workflow_id=w.id
                  AND i.pointer_id=s.pointer_id AND i.kind='Event' AND (NOT i.consumed OR i.source_key=e.id::text))
              UNION ALL
              SELECT w.id,w.hub_id
              FROM wfc_scale.hub_task t
              JOIN wfc_scale.hub_workflow w ON w.id=t.workflow_id
              WHERE t.state=3 AND t.dispatch_key IS NOT NULL
                AND t.last_error IS DISTINCT FROM 'Native pointer cancelled'
                AND w.execution_mode='native' AND w.native_status IN ('Runnable','Suspended')
                AND NOT EXISTS(SELECT 1 FROM wfc_scale.hub_native_inbox i WHERE i.workflow_id=w.id
                  AND i.pointer_id=t.execution_pointer_id AND i.kind='Activity' AND i.source_key=t.dispatch_key)
            ) candidates
            ORDER BY candidates.id LIMIT @take
            """))
        {
            cmd.Parameters.AddWithValue("take",take);
            await using var r=await cmd.ExecuteReaderAsync(ct);
            while(await r.ReadAsync(ct))candidates.Add((r.GetGuid(0),r.GetString(1)));
        }
        foreach(var candidate in candidates)
        {
            await using var db=await tasks.DataSource.OpenConnectionAsync(ct);
            await using var tx=await db.BeginTransactionAsync(ct);
            await EventLane(db,tx,candidate.Hub,"reconcile",ct);
            int partition;
            await using(var cmd=Command(db,tx,"""
                SELECT partition_id FROM wfc_scale.hub_workflow WHERE id=@id
                  AND native_status IN ('Runnable','Suspended') FOR UPDATE SKIP LOCKED
                """,("id",candidate.Id)))
            {
                var result=await cmd.ExecuteScalarAsync(ct);if(result is not int value)continue;partition=value;
            }
            await MatchEvents(db,tx,candidate.Id,candidate.Hub,ct);
            await Execute(db,tx,"""
                INSERT INTO wfc_scale.hub_native_inbox(workflow_id,pointer_id,kind,source_key,payload)
                SELECT workflow_id,execution_pointer_id,'Activity',dispatch_key,
                  jsonb_build_object('dispatchKey',dispatch_key,'outputs',null,'result',null,
                    'error','Activity transport attempts exhausted: '||COALESCE(last_error,'unknown outcome'))
                FROM wfc_scale.hub_task WHERE workflow_id=@id AND dispatch_key IS NOT NULL AND state=3
                  AND last_error IS DISTINCT FROM 'Native pointer cancelled'
                ON CONFLICT DO NOTHING
                """,ct,("id",candidate.Id));
            await WakeAsync(db,tx,candidate.Id,candidate.Hub,partition,ct);
            await tx.CommitAsync(ct);
        }
    }

    // The synchronous API retains its previous transaction boundary and replay behavior.
    public async Task<bool> CompleteActivityAsync(Guid task,string worker,long epoch,JsonElement result,CancellationToken ct)
    {
        if(result.GetRawText().Length>65536)throw new ArgumentException("Native result exceeds limit");
        using var span=HubTelemetry.Traces.StartActivity("hub.activity.complete.transaction");
        span?.SetTag("task.id",task.ToString());
        span?.SetTag("task.epoch",epoch);
        var connStarted=System.Diagnostics.Stopwatch.GetTimestamp();
        await using var db=await Source.OpenConnectionAsync(ct);
        span?.AddEvent(new System.Diagnostics.ActivityEvent("db.connection.acquired",
            tags:new System.Diagnostics.ActivityTagsCollection {
                { "elapsed.seconds", System.Diagnostics.Stopwatch.GetElapsedTime(connStarted).TotalSeconds }}));
        await using var tx=await db.BeginTransactionAsync(ct);
        var outcome=await CompleteActivityInTransactionAsync(db,tx,task,worker,epoch,result,ct,span);
        if(!outcome.Accepted)return false;
        if(!outcome.NewlyCommitted)return true;
        var commitStarted=System.Diagnostics.Stopwatch.GetTimestamp();
        await tx.CommitAsync(ct);
        span?.AddEvent(new System.Diagnostics.ActivityEvent("db.completion.committed",
            tags:new System.Diagnostics.ActivityTagsCollection {
                { "elapsed.seconds", System.Diagnostics.Stopwatch.GetElapsedTime(commitStarted).TotalSeconds }}));
        RecordActivityCompleted(outcome.Hub!);
        return true;
    }

    private sealed class ExperimentalContinuation(HubExperimentalContinuationOffer? offer, HubDirectContinuationAuthorization? authorization=null)
    {
        public HubExperimentalContinuationOffer? Offer { get; } = offer;
        public HubDirectContinuationAuthorization? Authorization { get; } = authorization;
        public HubLeasedTask? Lease { get; set; }
    }

    /// <summary>Persistence-only prototype. Not used by Gateway or worker.</summary>
    public async Task<HubExperimentalContinuationResult> CompleteActivityWithExperimentalContinuationAsync(
        Guid task,string worker,long epoch,JsonElement result,HubExperimentalContinuationOffer offer,CancellationToken ct)
    {
        if (!string.Equals(Environment.GetEnvironmentVariable("WFC_HUB_EXPERIMENTAL_DIRECT_CONTINUATION"),"true",StringComparison.OrdinalIgnoreCase))
            throw new InvalidOperationException("Direct continuation experiment is disabled");
        ArgumentNullException.ThrowIfNull(offer);
        ArgumentNullException.ThrowIfNull(offer.Capability);
        if(result.GetRawText().Length>65536 || string.IsNullOrWhiteSpace(worker) || worker.Length>128 || epoch<1)
            throw new ArgumentException("Invalid experimental completion");
        var continuation=new ExperimentalContinuation(offer);
        await using var db=await Source.OpenConnectionAsync(ct);
        await using var tx=await db.BeginTransactionAsync(ct);
        var outcome=await CompleteActivityInTransactionAsync(db,tx,task,worker,epoch,result,ct,null,continuation);
        if(!outcome.Accepted)return new(false,null);
        // An exact completion retry does not re-issue a lease that may already
        // be executing or reclaimed. Lost response recovers via normal expiry.
        if(!outcome.NewlyCommitted)return new(true,null);
        await tx.CommitAsync(ct);
        RecordActivityCompleted(outcome.Hub!);
        return new(true,continuation.Lease);
    }

    // Runtime path: acquire owner fence before workflow/task locks, just as
    // matching admission does. Never wait for speculative admission capacity.
    public async Task<(bool Accepted,HubDirectCompletionAck Ack)> CompleteActivityWithDirectContinuationAsync(
        Guid task,string worker,long epoch,JsonElement result,HubDirectContinuationAuthorization authorization,CancellationToken ct)
    {
        if(!string.Equals(Environment.GetEnvironmentVariable("WFC_HUB_EXPERIMENTAL_DIRECT_CONTINUATION"),"true",StringComparison.OrdinalIgnoreCase))
            return (await CompleteActivityAsync(task,worker,epoch,result,ct),new(null,false));
        if(!tasks.TryEnterDirectAdmission())
            return (await CompleteActivityAsync(task,worker,epoch,result,ct),new(null,false));
        try
        {
            using var span=HubTelemetry.Traces.StartActivity("hub.activity.complete.direct");
            await using var db=await Source.OpenConnectionAsync(ct);
            await using var tx=await db.BeginTransactionAsync(ct);
            var fenced=await HubMatchingPartitionLeaseStore.LockOwnerForAdmissionAsync(db,tx,authorization.Owner,authorization.PartitionCount,ct);
            var context=fenced?new ExperimentalContinuation(null,authorization):null;
            var outcome=await CompleteActivityInTransactionAsync(db,tx,task,worker,epoch,result,ct,span,context);
            if(!outcome.Accepted)return (false,new(null,false));
            if(!outcome.NewlyCommitted)return (true,new(null,false));
            await tx.CommitAsync(ct);
            RecordActivityCompleted(outcome.Hub!);
            if(context?.Lease is { } lease)HubTelemetry.TasksClaimed.Add(1,HubTelemetry.HubTag(lease.HubId),HubTelemetry.ActivityTag(lease.TaskType));
            return (true,new(context?.Lease,context?.Lease is null));
        }
        finally { tasks.ExitDirectAdmission(); }
    }

    // Retirement waits behind any in-flight completion on the activity row.
    // Once the original lease is no longer live, no new continuation can be
    // inserted by this request. Check the reserved task in a fresh snapshot.
    public async Task<bool> IsDirectContinuationRetiredAsync(HubDirectContinuationRetirement request,CancellationToken ct)
    {
        if(request.ReservationId==Guid.Empty || request.ActivityId==Guid.Empty || request.ActivityEpoch<1 ||
            string.IsNullOrWhiteSpace(request.ActivityOwner) || request.ActivityOwner.Length>128)throw new ArgumentException("Invalid retirement");
        await using var db=await Source.OpenConnectionAsync(ct);
        await using var tx=await db.BeginTransactionAsync(ct);
        await using(var cmd=Command(db,tx,"""
            WITH locked AS MATERIALIZED (SELECT state,owner,epoch,lease_until FROM wfc_scale.hub_task WHERE id=@id FOR UPDATE)
            SELECT EXISTS(SELECT 1 FROM locked WHERE state=1 AND owner=@owner AND epoch=@epoch AND lease_until>clock_timestamp())
            """,("id",request.ActivityId),("owner",request.ActivityOwner),("epoch",request.ActivityEpoch)))
            if(await cmd.ExecuteScalarAsync(ct) is true)return false;
        await using(var cmd=Command(db,tx,"""
            WITH locked AS MATERIALIZED (SELECT state,owner,lease_until FROM wfc_scale.hub_task WHERE id=@id FOR UPDATE)
            SELECT NOT EXISTS(SELECT 1 FROM locked WHERE state=1 AND owner=@owner AND lease_until>clock_timestamp())
            """,("id",request.ReservationId),("owner",$"direct:{request.ReservationId:N}")))
            return await cmd.ExecuteScalarAsync(ct) is true;
    }

    // Caller already holds workflow row lock. Insert only a NEW unconstrained
    // native workflow task; never steal a ready/leased task from matching.
    // The partial unique index prevents two live continuations per workflow.
    private static async Task<HubLeasedTask?> TryInsertExperimentalContinuationAsync(
        NpgsqlConnection db,NpgsqlTransaction tx,Guid id,string hub,int partition,
        string worker,ExperimentalContinuation continuation,CancellationToken ct)
    {
        var authorization=continuation.Authorization;
        var offer=continuation.Offer;
        if(authorization is null && (offer is null || !offer.ReservedSlot || offer.Capability.HubId!=hub))return null;
        if(authorization is not null && (authorization.Owner.HubId!=hub || partition%authorization.PartitionCount!=authorization.Owner.Partition))return null;
        var task=authorization?.Request.ReservationId??Guid.NewGuid();
        worker=authorization?.Request.LeaseOwner??worker;
        var pins=JsonSerializer.Serialize((authorization?.Capabilities??[offer!.Capability]).Select(c=>new{hub=c.HubId,definition=c.DefinitionId,version=c.Version}));
        DateTime until;
        await using(var cmd=Command(db,tx,"""
            INSERT INTO wfc_scale.hub_task
              (id,hub_id,partition_id,task_type,task_version,workflow_id,payload,admission,
               state,owner,last_owner,epoch,attempts,lease_until)
            SELECT @task,@hub,@partition,'__native_workflow__',1,@id,'{}'::jsonb,1,
               1,@worker,@worker,1,1,clock_timestamp()+interval '60 seconds'
            FROM wfc_scale.hub_workflow
            WHERE id=@id AND execution_mode='native' AND native_status='Runnable'
              AND EXISTS(SELECT 1 FROM jsonb_to_recordset(@pins::jsonb) AS p(hub text,definition text,version integer)
                  WHERE p.hub=@hub AND p.definition=definition_id AND p.version=definition_version)
            ON CONFLICT DO NOTHING
            RETURNING lease_until
            """,("task",task),("hub",hub),("partition",partition),("id",id),
            ("worker",worker),("pins",pins)))
        {
            if(await cmd.ExecuteScalarAsync(ct) is not DateTime leaseUntil)return null;
            until=leaseUntil;
        }
        // Match normal native workflow claim journal semantics. Native wake
        // tasks have no workflow_step/native_step_id, hence no attempt row.
        await Execute(db,tx,"""
            INSERT INTO wfc_scale.hub_workflow_event
                (workflow_id,step_index,task_id,activity_type,event_type,payload)
            SELECT id,next_step,@task,'__native_workflow__','WorkflowTaskClaimed',
                jsonb_build_object('worker',@worker,'epoch',1::bigint)
            FROM wfc_scale.hub_workflow WHERE id=@id
            """,ct,("id",id),("task",task),("worker",worker));
        return new(task,hub,partition,"__native_workflow__",1,id,Json("{}"),1,1,until);
    }

    /// <summary>
    /// Optional bounded experiment: complete independent native activities in one
    /// PostgreSQL transaction. No background queue or speculative ACK. All items
    /// are committed together; a database failure rolls back the entire batch.
    /// Every task still checks its owner/epoch and writes the same durable history.
    /// The result order matches the input. Reject duplicates and sort by workflow
    /// before taking locks to prevent batch/batch lock-order inversions.
    /// </summary>
    public async Task<IReadOnlyList<bool>> CompleteActivitiesBatchAsync(
        IReadOnlyList<HubNativeCompletion> completions,CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(completions);
        if(completions.Count==0)return Array.Empty<bool>();
        if(completions.Count>32)throw new ArgumentOutOfRangeException(nameof(completions),"Batch limit is 32");
        if(completions.Select(x=>x.TaskId).Distinct().Count()!=completions.Count)
            throw new ArgumentException("Duplicate task ID in completion batch",nameof(completions));
        foreach(var item in completions)
            if(item.Result.GetRawText().Length>65536)
                throw new ArgumentException("Native result exceeds limit",nameof(completions));

        using var span=HubTelemetry.Traces.StartActivity("hub.activity.complete.batch.transaction");
        span?.SetTag("batch.size",completions.Count);
        await using var db=await Source.OpenConnectionAsync(ct);
        await using var tx=await db.BeginTransactionAsync(ct);
        // Resolve workflow IDs before acquiring row locks, but inside the
        // same transaction so this lookup does not add an implicit commit.
        var workflowIds=new Dictionary<Guid,Guid>();
        await using(var order=new NpgsqlCommand("""
            SELECT id,workflow_id FROM wfc_scale.hub_task WHERE id=ANY(@tasks) AND workflow_id IS NOT NULL
            """,db,tx))
        {
            order.Parameters.AddWithValue("tasks",completions.Select(x=>x.TaskId).ToArray());
            await using var reader=await order.ExecuteReaderAsync(ct);
            while(await reader.ReadAsync(ct))
                workflowIds.Add(reader.GetGuid(0),reader.GetGuid(1));
        }
        var indices=Enumerable.Range(0,completions.Count)
            .OrderBy(i=>workflowIds.TryGetValue(completions[i].TaskId,out var id)?id:Guid.Empty)
            .ThenBy(i=>completions[i].TaskId).ToArray();
        var accepted=new bool[completions.Count];
        var newlyCompleted=new List<string>(completions.Count);
        foreach(var index in indices)
        {
            var item=completions[index];
            var outcome=await CompleteActivityInTransactionAsync(db,tx,item.TaskId,
                item.WorkerId,item.Epoch,item.Result,ct,null);
            accepted[index]=outcome.Accepted;
            if(outcome.NewlyCommitted)newlyCompleted.Add(outcome.Hub!);
        }
        await tx.CommitAsync(ct);
        foreach(var hub in newlyCompleted)RecordActivityCompleted(hub);
        span?.SetTag("batch.completed",newlyCompleted.Count);
        return accepted;
    }

    private static void RecordActivityCompleted(string hub)
    {
        HubTelemetry.ActivitiesCompleted.Add(1);
        HubTelemetry.TasksCompleted.Add(1,HubTelemetry.HubTag(hub));
    }

    // Caller owns the transaction. This is the exact fenced completion path
    // shared by single-commit and batch-commit execution; only COMMIT grouping
    // differs. Returning Accepted=true/NewlyCommitted=false is an exact replay.
    private static async Task<(bool Accepted,bool NewlyCommitted,string? Hub)> CompleteActivityInTransactionAsync(
        NpgsqlConnection db,NpgsqlTransaction tx,Guid task,string worker,long epoch,
        JsonElement result,CancellationToken ct,System.Diagnostics.Activity? span,
        ExperimentalContinuation? continuation=null)
    {
        var lockStarted=System.Diagnostics.Stopwatch.GetTimestamp();
        Guid id;string hub,status,pointer,dispatch;int partition,step;
        await using(var cmd=Command(db,tx,LockActivityWorkflowSql,("task",task)))
        {
            await using var r=await cmd.ExecuteReaderAsync(ct);
            if(!await r.ReadAsync(ct))return (false,false,null);
            id=r.GetGuid(0);hub=r.GetString(1);partition=r.GetInt32(2);status=r.GetString(3);
            pointer=r.GetString(4);dispatch=r.GetString(5);step=r.GetInt32(6);
        }
        span?.SetTag("workflow.id",id.ToString());
        span?.AddEvent(new System.Diagnostics.ActivityEvent("db.workflow.row.locked",
            tags:new System.Diagnostics.ActivityTagsCollection {
                { "elapsed.seconds", System.Diagnostics.Stopwatch.GetElapsedTime(lockStarted).TotalSeconds }}));
        await using(var cmd=Command(db,tx,"""
            SELECT state,last_owner,epoch,result_json::text FROM wfc_scale.hub_task WHERE id=@task FOR UPDATE
            """,("task",task)))
        {
            await using var r=await cmd.ExecuteReaderAsync(ct);
            if(!await r.ReadAsync(ct))return (false,false,hub);
            if(r.GetInt16(0)==2 && !r.IsDBNull(1) && r.GetString(1)==worker && r.GetInt64(2)==epoch)
                return (!r.IsDBNull(3) && JsonElement.DeepEquals(Json(r.GetString(3)),result),false,hub);
        }
        if(status is "Complete" or "Terminated")return (false,false,hub);
        await using(var cmd=Command(db,tx,CompleteTaskSql,
            ("result",result.GetRawText()),("task",task),("owner",worker),("epoch",epoch)))
            if(await cmd.ExecuteNonQueryAsync(ct)!=1)return (false,false,hub);
        await Execute(db,tx,"""
            UPDATE wfc_scale.hub_task_attempt SET outcome='Completed',finished_at=clock_timestamp()
            WHERE task_id=@task AND epoch=@epoch AND finished_at IS NULL
            """,ct,("task",task),("epoch",epoch));
        await Execute(db,tx,"""
            INSERT INTO wfc_scale.hub_native_inbox(workflow_id,pointer_id,kind,source_key,payload)
            VALUES(@id,@pointer,'Activity',@dispatch,@result::jsonb) ON CONFLICT DO NOTHING
            """,ct,("id",id),("pointer",pointer),("dispatch",dispatch),("result",result.GetRawText()));
        await HubRemoteWorkflowStore.JournalAsync(db,tx,id,step,task,"__native_activity__","ActivityResultReceived",
            JsonSerializer.Serialize(new{executionPointerId=pointer,dispatchKey=dispatch}),ct);
        if(continuation is not null)
            continuation.Lease=await TryInsertExperimentalContinuationAsync(db,tx,id,hub,partition,worker,continuation,ct);
        if(continuation?.Lease is null)
            await WakeAsync(db,tx,id,hub,partition,ct);
        return (true,true,hub);
    }

    private static async Task RetireAsync(NpgsqlConnection db,NpgsqlTransaction tx,Guid id,CancellationToken ct)
    {
        await Execute(db,tx,"DELETE FROM wfc_scale.hub_native_subscription WHERE workflow_id=@id",ct,("id",id));
        await Execute(db,tx,"""
            UPDATE wfc_scale.hub_timer SET state=2,cancelled_at=clock_timestamp() WHERE workflow_id=@id AND state=0;
            UPDATE wfc_scale.hub_task SET state=3,owner=NULL,lease_until=NULL,last_error='Workflow ended',updated_at=now()
            WHERE workflow_id=@id AND state IN (0,1);
            UPDATE wfc_scale.hub_task_attempt a SET outcome='Cancelled',finished_at=clock_timestamp()
            FROM wfc_scale.hub_task t WHERE t.id=a.task_id AND t.workflow_id=@id
              AND a.workflow_id=@id
              AND t.last_error='Workflow ended' AND a.finished_at IS NULL
            """,ct,("id",id));
    }

    public async Task<bool> ChangeStatusAsync(Guid id,HubNativeStatusChange request,CancellationToken ct)
    {
        if(request.Status is not ("Runnable" or "Suspended" or "Terminated") ||
           string.IsNullOrWhiteSpace(request.IdempotencyKey)||request.IdempotencyKey.Length>128)
            throw new ArgumentException("Invalid native status change");
        await using var db=await Source.OpenConnectionAsync(ct);
        await using var tx=await db.BeginTransactionAsync(ct);
        string hub,status;int partition;
        await using(var cmd=Command(db,tx,"""
            SELECT hub_id,partition_id,native_status FROM wfc_scale.hub_workflow
            WHERE id=@id AND execution_mode='native' FOR UPDATE
            """,("id",id)))
        {
            await using var r=await cmd.ExecuteReaderAsync(ct);if(!await r.ReadAsync(ct))return false;
            hub=r.GetString(0);partition=r.GetInt32(1);status=r.GetString(2);
        }
        await using(var check=Command(db,tx,"SELECT status FROM wfc_scale.hub_native_status_request WHERE workflow_id=@id AND request_key=@key",
            ("id",id),("key",request.IdempotencyKey)))
        {
            if(await check.ExecuteScalarAsync(ct) is string previous)
            { if(previous!=request.Status)throw new InvalidOperationException("Status idempotency key reused");return true; }
        }
        if(status is "Complete" or "Terminated")return false;
        await Execute(db,tx,"""
            INSERT INTO wfc_scale.hub_native_status_request(workflow_id,request_key,status) VALUES(@id,@key,@status);
            UPDATE wfc_scale.hub_workflow SET native_status=@status,revision=revision+1,updated_at=now(),
              state=CASE WHEN @status='Terminated' THEN 3 ELSE 1 END,
              completed_at=CASE WHEN @status='Terminated' THEN now() ELSE NULL END WHERE id=@id;
            UPDATE wfc_scale.hub_task SET state=3,owner=NULL,lease_until=NULL,last_error='Workflow status changed'
            WHERE workflow_id=@id AND task_type='__native_workflow__' AND state IN (0,1)
            """,ct,("id",id),("key",request.IdempotencyKey),("status",request.Status));
        if(request.Status=="Runnable")await WakeAsync(db,tx,id,hub,partition,ct);
        if(request.Status=="Terminated")await RetireAsync(db,tx,id,ct);
        await HubRemoteWorkflowStore.JournalAsync(db,tx,id,0,null,"__native_workflow__","WorkflowStatusChanged",
            JsonSerializer.Serialize(request),ct);
        await tx.CommitAsync(ct);return true;
    }
}
