using System.Text.Json;
using System.Diagnostics;
using Npgsql;
using NpgsqlTypes;

namespace WorkflowCore.Hub;

public sealed record HubCapability(string HubId, string TaskType, int Version);
public sealed record HubWorkflowCapability(string HubId, string DefinitionId, int Version);
public sealed record HubLeasedTask(
    Guid Id, string HubId, int PartitionId, string TaskType, int Version,
    Guid? WorkflowId, JsonElement Payload, long Epoch, int Attempts,
    DateTime LeaseUntil);
public sealed record HubTaskStatus(Guid Id, string HubId, int PartitionId,
    string TaskType, int Version, string State, int Attempts, string? Error,
    JsonElement? Result);

// Completion routing is immutable task metadata. Resolve once instead of making
// three independent classification queries and reloading task metadata after ACK.
public enum HubCompletionKind { Standalone, Managed, Remote, Native }
public sealed record HubCompletionRoute(string HubId, HubCompletionKind Kind);
public sealed record HubClaimRequest(string WorkerId, string[] Hubs,
    HubCapability[] Capabilities, int MaxTasks = 8, HubWorkflowCapability[]? Workflows = null,
    int? MatchingPartition = null, int? MatchingPartitionCount = null)
{
    // Set only by the Gateway from its captured session, never public claim JSON.
    [System.Text.Json.Serialization.JsonIgnore]
    internal HubProcessorTopology? ProcessorTopology { get; init; }
    [System.Text.Json.Serialization.JsonIgnore]
    internal bool TenantScoped { get; init; }
}
// Internal claim fence for a future owner-directed delivery transport. It is
// deliberately not part of the public worker claim request.
public sealed record HubClaimOwnerFence(string OwnerId, long Epoch);
// Captured metadata is advisory; every field is revalidated under the task lock.
internal enum HubCandidateClaimStatus { Leased, Unavailable, AdmissionDeferred, OwnerLost, CommitOutcomeUnknown }
// Lease is tentative when Status is CommitOutcomeUnknown. It cannot be delivered
// until a separate durable lookup confirms this exact worker and task epoch.
internal sealed record HubCandidateClaimResult(HubCandidateClaimStatus Status, HubLeasedTask? Lease = null);
internal sealed record HubCandidateClaimTestHooks(
    Func<CancellationToken, Task>? BeforeOwnerRecheck = null,
    Func<NpgsqlTransaction, CancellationToken, Task>? Commit = null);

internal sealed record HubCandidateClaim(Guid TaskId, long ObservedEpoch,
    string WorkerId, string HubId, int Partition, int PartitionCount,
    IReadOnlyList<HubCapability> Capabilities, IReadOnlyList<HubWorkflowCapability>? Workflows,
    HubMatchingPartitionLease Owner, TimeSpan Lease, HubProcessorTopology? Topology = null);
internal sealed record HubCandidateBatchItem(Guid TaskId, long ObservedEpoch, string? WorkerId = null,
    IReadOnlyList<HubCapability>? Capabilities = null, IReadOnlyList<HubWorkflowCapability>? Workflows = null,
    HubProcessorTopology? Topology = null, bool TenantScoped = false);
internal sealed record HubCandidateBatchClaim(IReadOnlyList<HubCandidateBatchItem> Items, string WorkerId,
    string HubId, int Partition, int PartitionCount, IReadOnlyList<HubCapability> Capabilities,
    IReadOnlyList<HubWorkflowCapability>? Workflows, HubMatchingPartitionLease Owner, TimeSpan Lease,
    HubProcessorTopology? Topology = null);
internal sealed record HubCandidateBatchResult(HubCandidateClaimStatus Status, IReadOnlyList<HubLeasedTask> Leases);
public sealed record HubEnqueueRequest(string HubId, string TaskType, int Version,
    JsonElement Payload, Guid? WorkflowId = null, string? IdempotencyKey = null);
public sealed record HubAffinityEnqueueRequest(string HubId, string TaskType, int Version,
    JsonElement Payload, HubProcessorAffinity Affinity, Guid? WorkflowId = null, string? IdempotencyKey = null);
public sealed record HubTaskResultRequest(string WorkerId, long Epoch,
    JsonElement Result, [property: System.Text.Json.Serialization.JsonIgnore(Condition=System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull)] HubDirectContinuationRequest? DirectContinuation=null);
public sealed record HubTaskHeartbeatRequest(string WorkerId, long Epoch);
public sealed record HubTaskFailureRequest(string WorkerId, long Epoch,
    string Error, int RetryDelaySeconds = 2);

/// <summary>
/// Transient backpressure signal for demand-matched claims only. The matching
/// dispatcher must retain the readiness hint and retry; no task is leased.
/// Never expose this as a permanent empty-queue result.
/// </summary>
public sealed class HubClaimAdmissionDeferredException : Exception
{
    public HubClaimAdmissionDeferredException() : base("Matching claim deferred while PostgreSQL claim capacity is occupied") { }
}
public sealed record HubDatabaseDiagnostics(long DatabaseConnections, long ActiveDbConnections,
    long ReadyTasks, long LeasedTasks, long DeadTasks);

/// <summary>
/// PostgreSQL-authoritative task queue with fenced, durable leases.
/// </summary>
public sealed class HubTaskStore : IAsyncDisposable
{
    // Selected IDs are advisory, while the row lock below remains the authority.
    // Selected IDs are advisory, while the row lock remains authoritative. Keep
    // all eligibility checks inside the locking probe; express state/attempt
    // eligibility as CASE so PostgreSQL cannot match the broad active partial
    // index when that index's row estimate is stale or zero.
    internal const string CandidateBatchAdmissionSql = """
        WITH selected AS MATERIALIZED (
            SELECT * FROM jsonb_to_recordset(@selected)
                AS s(id uuid,epoch bigint,worker text,capabilities jsonb,pins jsonb,region text,node_id text,labels jsonb)
        ), ordered_ids AS MATERIALIZED (
            SELECT s.id,s.epoch,s.worker,s.capabilities,s.pins,s.region,s.node_id,s.labels,t.sequence
            FROM selected s
            CROSS JOIN LATERAL (
                SELECT t.sequence
                FROM wfc_scale.hub_task t
                WHERE t.id=s.id AND t.epoch=s.epoch
                OFFSET 0
            ) t
            ORDER BY t.sequence
        ), picked AS MATERIALIZED (
            SELECT t.id,t.sequence,o.worker,o.region,o.node_id,o.labels
            FROM ordered_ids o
            CROSS JOIN LATERAL (
                SELECT t.id,t.sequence
                FROM wfc_scale.hub_task t
                WHERE t.id=o.id AND t.epoch=o.epoch
                  AND t.hub_id=@hub AND t.partition_id % @count=@partition
                  /*tenant_claim_scope*/
                  AND EXISTS (SELECT 1 FROM jsonb_to_recordset(o.capabilities) AS c(hub text,task_type text,version integer)
                      WHERE c.hub=t.hub_id AND c.task_type=t.task_type AND c.version=t.task_version)
                  AND CASE t.state
                      WHEN 0 THEN t.attempts<t.max_attempts AND t.due_at<=now()
                      WHEN 1 THEN t.attempts<t.max_attempts AND t.lease_until<now()
                      ELSE false
                  END
                  -- The registry is advisory; durable admission is a requirement.
                  -- Residual constraints invalidate even a stale "fast" descriptor.
                  AND t.admission=1
                  AND (t.required_region IS NULL OR (t.required_region COLLATE "C"=o.region COLLATE "C" AND (t.required_node_id IS NULL OR t.required_node_id COLLATE "C"=o.node_id COLLATE "C")))
                  AND ((t.preferred_region IS NULL AND t.required_labels IS NULL) OR wfc_scale.hub_extended_affinity_matches(t.preferred_region,t.preferred_node_id,t.required_labels,t.affinity_fallback_at,o.region,o.node_id,o.labels,statement_timestamp()))
                  AND NOT EXISTS (SELECT 1 FROM wfc_scale.hub_task_constraint c WHERE c.task_id=t.id)
                  AND NOT EXISTS (SELECT 1 FROM wfc_scale.hub_workflow w WHERE w.id=t.workflow_id AND w.execution_mode='native' AND w.native_status<>'Runnable')
                  AND (t.task_type NOT IN ('__workflow__','__native_workflow__') OR o.pins IS NULL OR o.pins = 'null'::jsonb OR EXISTS (
                      SELECT 1 FROM wfc_scale.hub_workflow w,jsonb_to_recordset(o.pins) AS p(hub text,definition text,version integer)
                      WHERE w.id=t.workflow_id AND w.hub_id=p.hub AND w.definition_id=p.definition AND w.definition_version=p.version))
                ORDER BY t.sequence
                FOR UPDATE OF t SKIP LOCKED
                OFFSET 0
            ) t
            ORDER BY t.sequence
        )
        UPDATE wfc_scale.hub_task t SET state=1,owner=p.worker,last_owner=p.worker,epoch=t.epoch+1,
            attempts=t.attempts+1,lease_until=now()+@lease,updated_at=now(),
            affinity_lease_epoch=CASE WHEN t.required_region IS NOT NULL THEN t.epoch+1 END,
            affinity_lease_region=CASE WHEN t.required_region IS NOT NULL THEN p.region END,
            affinity_lease_node_id=CASE WHEN t.required_region IS NOT NULL THEN p.node_id END,
            affinity_policy_lease_epoch=CASE WHEN t.preferred_region IS NOT NULL OR t.required_labels IS NOT NULL THEN t.epoch+1 END,
            affinity_policy_lease_region=CASE WHEN t.preferred_region IS NOT NULL OR t.required_labels IS NOT NULL THEN p.region END,
            affinity_policy_lease_node_id=CASE WHEN t.preferred_region IS NOT NULL OR t.required_labels IS NOT NULL THEN p.node_id END,
            affinity_policy_lease_labels=CASE WHEN t.preferred_region IS NOT NULL OR t.required_labels IS NOT NULL THEN NULLIF(p.labels,'null'::jsonb) END,
            affinity_policy_lease_at=CASE WHEN t.preferred_region IS NOT NULL OR t.required_labels IS NOT NULL THEN statement_timestamp() END
        -- Give the update target an indexable ID predicate independent of the
        -- join so a small queue does not get scanned for each batch.
        FROM picked p WHERE t.id=p.id AND t.id=ANY(ARRAY(SELECT id FROM picked))
        RETURNING t.id,t.hub_id,t.partition_id,t.task_type,t.task_version,t.workflow_id,t.payload::text,
            t.epoch,t.attempts,t.lease_until,COALESCE(t.workflow_step,t.native_step_id)
        """;

    // Sequential compatibility runs cannot advance through the scoped API.
    // Standalone routing associations and Hub-managed activity chains are valid.
    private const string ScopedClaimEligibility = """
        t.task_type<>'__workflow__'
        AND (t.task_type<>'__native_workflow__' OR EXISTS (
            SELECT 1 FROM wfc_scale.hub_workflow w
            WHERE w.id=t.workflow_id AND w.execution_mode='native'))
        AND (t.workflow_step IS NULL OR NOT EXISTS (
            SELECT 1 FROM wfc_scale.hub_workflow w
            WHERE w.id=t.workflow_id AND w.execution_mode='remote'))
        """;

    private readonly NpgsqlDataSource _dataSource;
    // Admission control reserves connections for completion, timers and writes.
    // Unlike a global workflow lock, this only limits speculative claim SQL.
    private readonly SemaphoreSlim _claimGate;
    private readonly bool _claimAdmissionEnabled;
    // Demand-aware mode leaves only a small number of claims waiting behind
    // active SQL. Extra event-matched claims stay in memory, preserving hints.
    // This never throttles completion/heartbeat/failure database operations.
    private readonly bool _demandAwareAdmissionEnabled;
    private readonly SemaphoreSlim _claimWaitSlots;
    // Opt-in: atomically lease batches of tasks without any resource constraints.
    // REST pulls can also use atomic queue batches.
    private readonly bool _unconstrainedBatchClaimsEnabled;
    // Index-backed filter for matching shard counts dividing 64; explicit opt-out
    // retains the legacy modulo expression for comparison.
    private readonly bool _indexedMatchingBucketClaimsEnabled;
    private readonly bool _splitBatchClaimCandidatesEnabled;
    internal NpgsqlDataSource DataSource => _dataSource;
    // Nonblocking: a speculative direct claim must never delay ordinary completion.
    internal bool TryEnterDirectAdmission() => _claimGate.Wait(0);
    internal void ExitDirectAdmission() => _claimGate.Release();

    public HubTaskStore(string connectionString, int maxPoolSize = 12,
        bool? enableUnconstrainedBatchClaims = null,
        bool? enableIndexedMatchingBucketClaims = null,
        bool? enableSplitBatchClaimCandidates = null,
        bool? enableTaskIdHints = null)
    {
        var builder = new NpgsqlConnectionStringBuilder(connectionString)
        {
            MaxPoolSize = Math.Clamp(maxPoolSize, 1, 100)
        };
        // Existing partition-owned candidate matching is controlled separately
        // by WFC_HUB_MATCHING_CANDIDATES_ENABLED. This session setting gates
        // only migration 032's experimental exact task-ID producer payload.
        var taskIdHintsEnabled = enableTaskIdHints ??
            Environment.GetEnvironmentVariable("WFC_HUB_CANDIDATE_TASK_ID_HINTS_ENABLED") is "true" or "1" or "True";
        var taskIdHintsSetting = "-c wfc.hub_candidate_task_id_hints=" + (taskIdHintsEnabled ? "on" : "off");
        builder.Options = string.IsNullOrWhiteSpace(builder.Options)
            ? taskIdHintsSetting
            : builder.Options + " " + taskIdHintsSetting;
        _dataSource = NpgsqlDataSource.Create(builder.ConnectionString);
        var admissionMode = Environment.GetEnvironmentVariable("WFC_HUB_CLAIM_ADMISSION_MODE");
        _demandAwareAdmissionEnabled = string.Equals(admissionMode, "demand",
            StringComparison.OrdinalIgnoreCase);
        if (!string.IsNullOrWhiteSpace(admissionMode) &&
            admissionMode is not ("queue" or "QUEUE" or "Queue") &&
            !_demandAwareAdmissionEnabled)
            throw new ArgumentException("WFC_HUB_CLAIM_ADMISSION_MODE must be queue or demand");

        // A shared data source is used for claims and completions. Reserve at
        // least one, normally four, pooled connections for non-claim traffic.
        var effectivePoolSize = Math.Clamp(maxPoolSize, 1, 100);
        var reservedConnections = Math.Min(4, Math.Max(1, effectivePoolSize - 1));
        var maximumClaimConnections = Math.Max(1, effectivePoolSize - reservedConnections);
        var configuredLimit = int.TryParse(
            Environment.GetEnvironmentVariable("WFC_HUB_CLAIM_ADMISSION_LIMIT"),
            out var claimLimit) ? claimLimit : Math.Max(1, effectivePoolSize / 4);
        if (configuredLimit < 1)
            throw new ArgumentException("WFC_HUB_CLAIM_ADMISSION_LIMIT must be positive");
        _claimGate = new SemaphoreSlim(Math.Clamp(configuredLimit, 1, maximumClaimConnections));
        var maxQueued = int.TryParse(
            Environment.GetEnvironmentVariable("WFC_HUB_CLAIM_ADMISSION_MAX_WAITERS"),
            out var maxWaiting) ? maxWaiting : 1;
        if (maxQueued is < 0 or > 128)
            throw new ArgumentException("WFC_HUB_CLAIM_ADMISSION_MAX_WAITERS must be 0..128");
        _claimWaitSlots = new SemaphoreSlim(maxQueued, Math.Max(1, maxQueued));
        _claimAdmissionEnabled = _demandAwareAdmissionEnabled ||
            Environment.GetEnvironmentVariable("WFC_HUB_CLAIM_ADMISSION_ENABLED") is "true" or "1" or "True";
        _unconstrainedBatchClaimsEnabled = enableUnconstrainedBatchClaims ??
            (Environment.GetEnvironmentVariable("WFC_HUB_BATCH_UNCONSTRAINED_CLAIMS") is "true" or "1" or "True");
        var indexedBucketMode = Environment.GetEnvironmentVariable("WFC_HUB_MATCHING_INDEXED_BUCKET_CLAIMS");
        _indexedMatchingBucketClaimsEnabled = enableIndexedMatchingBucketClaims ??
            (!string.Equals(indexedBucketMode, "false", StringComparison.OrdinalIgnoreCase) &&
             indexedBucketMode != "0");
        var splitBatchMode = Environment.GetEnvironmentVariable("WFC_HUB_SPLIT_BATCH_CLAIM_CANDIDATES");
        _splitBatchClaimCandidatesEnabled = enableSplitBatchClaimCandidates ??
            (!string.Equals(splitBatchMode, "false", StringComparison.OrdinalIgnoreCase) && splitBatchMode != "0");
    }

    public async Task<Guid> EnqueueAsync(HubTaskRoute route, string payload,
        Guid? workflowId, string? requestKey, CancellationToken ct, HubProcessorAffinity? affinity = null)
    {
        affinity?.Validate();
        if (affinity?.HasConstraints == true && !HubAffinityRollout.Enabled)
            throw new InvalidOperationException("Required processor affinity is disabled");
        if (affinity?.HasExtendedPolicy == true && !HubAffinityRollout.ExtendedEnabled)
            throw new InvalidOperationException("Extended processor affinity is disabled");
        var id = Guid.NewGuid();
        var partition = HubPartitionRouter.ForWorkflow(workflowId ?? id, route.PartitionCount);
        await using var db = await _dataSource.OpenConnectionAsync(ct);
        await using var tx = await db.BeginTransactionAsync(ct);

        await using (var insert = new NpgsqlCommand("""
            INSERT INTO wfc_scale.hub_task
                (id,hub_id,partition_id,task_type,task_version,workflow_id,payload,request_key,admission,required_region,required_node_id,
                 preferred_region,preferred_node_id,required_labels,affinity_fallback_seconds,affinity_fallback_at)
            VALUES (@id,@hub,@partition,@type,@version,@workflow,@payload,@request,1,@requiredRegion,@requiredNode,
                @preferredRegion,@preferredNode,@requiredLabels,@fallbackSeconds,
                CASE WHEN @fallbackSeconds IS NOT NULL THEN now()+make_interval(secs=>@fallbackSeconds) END)
            ON CONFLICT DO NOTHING RETURNING id
            """, db, tx))
        {
            insert.Parameters.AddWithValue("id", id);
            insert.Parameters.AddWithValue("hub", route.HubId);
            insert.Parameters.AddWithValue("partition", partition);
            insert.Parameters.AddWithValue("type", route.TaskType);
            insert.Parameters.AddWithValue("version", route.Version);
            insert.Parameters.Add("workflow", NpgsqlDbType.Uuid).Value =
                (object?)workflowId ?? DBNull.Value;
            insert.Parameters.Add("payload", NpgsqlDbType.Jsonb).Value = payload;
            insert.Parameters.Add("request", NpgsqlDbType.Text).Value =
                (object?)requestKey ?? DBNull.Value;
            insert.Parameters.Add("requiredRegion", NpgsqlDbType.Text).Value = (object?)affinity?.RequiredRegion ?? DBNull.Value;
            insert.Parameters.Add("requiredNode", NpgsqlDbType.Text).Value = (object?)affinity?.RequiredNodeId ?? DBNull.Value;
            AddExtendedAffinityParameters(insert, affinity);
            var inserted = await insert.ExecuteScalarAsync(ct);
            if (inserted is null)
            {
                if (requestKey is null)
                    throw new InvalidOperationException("Unexpected Hub task ID collision");
                await using var existing = new NpgsqlCommand("""
                    SELECT id FROM wfc_scale.hub_task
                    WHERE hub_id = @hub AND request_key = @request
                      AND task_type = @type AND task_version = @version
                      AND payload = @payload AND workflow_id IS NOT DISTINCT FROM @workflow
                      AND required_region COLLATE "C" IS NOT DISTINCT FROM @requiredRegion
                      AND required_node_id COLLATE "C" IS NOT DISTINCT FROM @requiredNode
                      AND preferred_region COLLATE "C" IS NOT DISTINCT FROM @preferredRegion
                      AND preferred_node_id COLLATE "C" IS NOT DISTINCT FROM @preferredNode
                      AND required_labels IS NOT DISTINCT FROM @requiredLabels
                      AND affinity_fallback_seconds IS NOT DISTINCT FROM @fallbackSeconds
                    """, db, tx);
                existing.Parameters.AddWithValue("hub", route.HubId);
                existing.Parameters.AddWithValue("request", requestKey);
                existing.Parameters.AddWithValue("type", route.TaskType);
                existing.Parameters.AddWithValue("version", route.Version);
                existing.Parameters.Add("payload", NpgsqlDbType.Jsonb).Value = payload;
                existing.Parameters.Add("workflow", NpgsqlDbType.Uuid).Value =
                    (object?)workflowId ?? DBNull.Value;
                existing.Parameters.Add("requiredRegion", NpgsqlDbType.Text).Value = (object?)affinity?.RequiredRegion ?? DBNull.Value;
                existing.Parameters.Add("requiredNode", NpgsqlDbType.Text).Value = (object?)affinity?.RequiredNodeId ?? DBNull.Value;
                AddExtendedAffinityParameters(existing, affinity);
                var previous = await existing.ExecuteScalarAsync(ct);
                if (previous is null)
                    throw new InvalidOperationException(
                        "Idempotency key reused for different Hub task");
                await tx.CommitAsync(ct);
                return (Guid)previous;
            }
        }
        await tx.CommitAsync(ct);
        return id;
    }

    public async Task<IReadOnlyList<HubLeasedTask>> ClaimAsync(
        string workerId, IReadOnlyList<string> hubs, IReadOnlyList<HubCapability> capabilities,
        int maxTasks, TimeSpan lease, CancellationToken ct, IReadOnlyList<HubWorkflowCapability>? workflows = null,
        int? matchingPartition = null, int? matchingPartitionCount = null,
        bool deferWhenBusy = false, HubMatchingPartitionLease? matchingOwner = null,
        HubClaimOwnerFence? ownerFence = null, HubProcessorTopology? topology = null,
        bool tenantScoped = false)
    {
        topology?.Validate();
        using var span = HubTelemetry.Traces.StartActivity("hub.task.claim");
        var claimStarted = Stopwatch.GetTimestamp();
        if (string.IsNullOrWhiteSpace(workerId) || workerId.Length > 128 ||
            hubs.Count is < 1 or > 32 || capabilities.Count is < 1 or > 128 ||
            maxTasks is < 1 or > 32 || workflows?.Count>128 || lease < TimeSpan.FromSeconds(10) ||
            lease > TimeSpan.FromMinutes(5) ||
            (ownerFence is not null && (hubs.Count != 1 || maxTasks != 1 ||
                !matchingPartition.HasValue || string.IsNullOrWhiteSpace(ownerFence.OwnerId) ||
                ownerFence.OwnerId.Length > 128 || ownerFence.Epoch < 1)) ||
            (matchingPartition.HasValue != matchingPartitionCount.HasValue) ||
            (matchingPartitionCount.HasValue &&
                (matchingPartitionCount.Value is < 1 or > 64 ||
                 matchingPartition!.Value < 0 ||
                 matchingPartition.Value >= matchingPartitionCount.Value)))
            throw new ArgumentException("Invalid worker claim parameters");

        // Experimental owner-fenced admission is limited to the atomic,
        // pull batch. It never falls through to individually
        // committed claims, which do not hold the owner lock.
        if (matchingOwner is not null && (!_unconstrainedBatchClaimsEnabled ||
            hubs.Count != 1 || matchingPartition is null || matchingPartitionCount is null ||
            matchingOwner.HubId != hubs[0] || matchingOwner.Partition != matchingPartition))
            throw new ArgumentException("Owner-fenced claims require one matching shard and batch claims");

        var matchPartition = matchingPartition ?? 0;
        var matchCount = matchingPartitionCount ?? 1;
        // (partition_id % 64) % matchCount == partition_id % matchCount
        // for divisors of 64. This preserves routing without repartitioning data.
        // Other shard counts retain the legacy predicate.
        var matchingBuckets = _indexedMatchingBucketClaimsEnabled && matchCount > 1 &&
            64 % matchCount == 0
            ? Enumerable.Range(0, 64 / matchCount)
                .Select(i => matchPartition + i * matchCount).ToArray()
            : null;
        span?.SetTag("matching.partition", matchingPartition);
        span?.SetTag("matching.partition_count", matchCount);
        span?.SetTag("claim.indexed_matching_buckets", matchingBuckets is not null);

        var gateAcquired = false;
        var queuedSlotAcquired = false;
        try
        {
            if (_claimAdmissionEnabled)
            {
                var waitStarted = Stopwatch.GetTimestamp();
                using (var admission = HubTelemetry.Traces.StartActivity("hub.task.claim.admission_wait"))
                {
                    admission?.SetTag("matching.partition", matchPartition);
                    admission?.SetTag("matching.partition_count", matchCount);
                    if (_demandAwareAdmissionEnabled && deferWhenBusy)
                    {
                        if (_claimGate.Wait(0))
                            gateAcquired = true;
                        else if (_claimWaitSlots.Wait(0))
                        {
                            queuedSlotAcquired = true;
                            HubTelemetry.ClaimAdmissionQueued.Add(1);
                            try
                            {
                                await _claimGate.WaitAsync(ct);
                                gateAcquired = true;
                            }
                            finally
                            {
                                HubTelemetry.ClaimAdmissionQueued.Add(-1);
                                _claimWaitSlots.Release();
                                queuedSlotAcquired = false;
                            }
                        }
                        else
                        {
                            HubTelemetry.ClaimAdmissionDeferred.Add(1);
                            admission?.SetTag("admission.deferred", true);
                            throw new HubClaimAdmissionDeferredException();
                        }
                    }
                    else
                    {
                        await _claimGate.WaitAsync(ct);
                        gateAcquired = true;
                    }
                    HubTelemetry.ClaimAdmissionActive.Add(1);
                    var waitSeconds = Stopwatch.GetElapsedTime(waitStarted).TotalSeconds;
                    admission?.SetTag("admission.wait_seconds", waitSeconds);
                    span?.SetTag("claim.admission_wait_seconds", waitSeconds);
                    span?.AddEvent(new ActivityEvent("claim.admission.acquired",
                        tags: new ActivityTagsCollection {
                            { "wait.seconds", waitSeconds },
                            { "matching.partition", matchPartition },
                            { "matching.partition_count", matchCount }
                        }));
                    HubTelemetry.ClaimAdmissionWait.Record(waitSeconds,
                        new KeyValuePair<string, object?>("claim_path",
                            matchingPartitionCount is > 1 ? "matching" : "legacy"));
                }
            }

        var supported = capabilities.Select(c => $"{c.HubId}|{c.TaskType}|{c.Version}").ToArray();
        var pins=workflows is null?null:JsonSerializer.Serialize(workflows.Select(w=>new{hub=w.HubId,definition=w.DefinitionId,version=w.Version}));
        var results = new List<HubLeasedTask>(maxTasks);
        var scannedCandidates = 0;
        var connectionStarted = Stopwatch.GetTimestamp();
        await using var db = await _dataSource.OpenConnectionAsync(ct);
        var connectionWaitSeconds = Stopwatch.GetElapsedTime(connectionStarted).TotalSeconds;
        HubTelemetry.ClaimConnectionWait.Record(connectionWaitSeconds);
        span?.SetTag("db.connection_acquire_seconds", connectionWaitSeconds);
        if (_unconstrainedBatchClaimsEnabled)
        {
            var batchLeases = await ClaimUnconstrainedBatchAsync(db, workerId,
                hubs, supported, pins, maxTasks, lease, matchPartition, matchCount, matchingBuckets, ct,
                matchingOwner, ownerFence, topology, tenantScoped);
            results.AddRange(batchLeases);
            span?.SetTag("tasks.batch_claimed", batchLeases.Count);
        }
        var initialBatchCount = results.Count;
        if (_unconstrainedBatchClaimsEnabled)
        {
            var batchOutcome = initialBatchCount == maxTasks ? "full" :
                initialBatchCount == 0 ? "empty" : "partial";
            HubTelemetry.ClaimBatchOutcome.Add(1,
                new KeyValuePair<string, object?>("outcome", batchOutcome));
        }
        var fallbackStarted = Stopwatch.GetTimestamp();
        // Keep owner-directed pull batches atomic.
        var nativeOnlyBatch = _unconstrainedBatchClaimsEnabled && maxTasks > 1 &&
            capabilities.All(c => c.TaskType == "__native_workflow__");
        var fallbackLimit = matchingOwner is not null ? results.Count :
            nativeOnlyBatch ? (results.Count == 0 ? 1 : results.Count) : maxTasks;
        for (var batch = results.Count; batch < fallbackLimit; batch++)
        {
            var candidates = new List<Guid>();
            var queryStarted = Stopwatch.GetTimestamp();
            await using (var candidateQuery = new NpgsqlCommand("""
                -- Filter task eligibility before the ordered query boundary.
                -- Single-hub equality permits a hub-selective index scan;
                -- multiple hubs still share one global sequence order.
                -- Share the workflow lookup between native status and version pins.
                SELECT t.id FROM (
                  SELECT id,sequence,hub_id,task_type,workflow_id,workflow_step FROM wfc_scale.hub_task
                  WHERE state IN (0,1) AND attempts < max_attempts
                    AND admission=1
                    AND (required_region IS NULL OR (required_region COLLATE "C"=@region AND (required_node_id IS NULL OR required_node_id COLLATE "C"=@node)))
                    AND ((preferred_region IS NULL AND required_labels IS NULL) OR wfc_scale.hub_extended_affinity_matches(preferred_region,preferred_node_id,required_labels,affinity_fallback_at,@region,@node,@labels,statement_timestamp()))
                    AND NOT EXISTS (SELECT 1 FROM wfc_scale.hub_task_constraint c WHERE c.task_id=hub_task.id)
                    AND /*hub_filter*/
                    AND /*partition_filter*/
                    AND hub_id || '|' || task_type || '|' || task_version::text = ANY(@types)
                    AND ((state = 0 AND due_at <= now()) OR
                         (state = 1 AND lease_until < now()))
                  ORDER BY sequence OFFSET 0
                ) t
                LEFT JOIN wfc_scale.hub_workflow w ON w.id = t.workflow_id
                WHERE (w.id IS NULL OR w.execution_mode<>'native' OR w.native_status='Runnable')
                  /*tenant_claim_scope*/
                  AND (t.task_type NOT IN ('__workflow__','__native_workflow__') OR @pins IS NULL OR EXISTS(
                    SELECT 1 FROM jsonb_to_recordset(@pins) AS p(hub text,definition text,version integer)
                    WHERE w.hub_id=p.hub
                      AND w.definition_id=p.definition AND w.definition_version=p.version))
                ORDER BY t.sequence LIMIT 96
                """.Replace("/*hub_filter*/", hubs.Count == 1
                    ? "hub_id = @hub" : "hub_id = ANY(@hubs)")
                   .Replace("/*tenant_claim_scope*/", tenantScoped ? "AND " + ScopedClaimEligibility : "")
                   .Replace("/*partition_filter*/", matchCount == 1
                    ? "TRUE" : matchingBuckets is not null
                        ? "partition_id % 64 = ANY(@matchingBuckets)"
                        : "partition_id % @matchCount = @matchPartition"), db))
            {
                candidateQuery.Parameters.AddWithValue("hubs", hubs.ToArray());
                candidateQuery.Parameters.AddWithValue("hub", hubs[0]);
                candidateQuery.Parameters.AddWithValue("matchCount", matchCount);
                candidateQuery.Parameters.AddWithValue("matchPartition", matchPartition);
                candidateQuery.Parameters.AddWithValue("matchingBuckets", matchingBuckets ?? Array.Empty<int>());
                candidateQuery.Parameters.AddWithValue("types", supported);
                AddAffinityParameters(candidateQuery, topology);
                candidateQuery.Parameters.Add("pins",NpgsqlDbType.Jsonb).Value=(object?)pins??DBNull.Value;
                await using var reader = await candidateQuery.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct)) candidates.Add(reader.GetGuid(0));
            }
            var querySeconds = Stopwatch.GetElapsedTime(queryStarted).TotalSeconds;
            HubTelemetry.ClaimCandidateQuery.Record(querySeconds);
            span?.AddEvent(new ActivityEvent("claim.candidates.selected",
                tags: new ActivityTagsCollection { { "candidates", candidates.Count }, { "query.seconds", querySeconds } }));
            scannedCandidates += candidates.Count;

            HubLeasedTask? found = null;
            foreach (var taskId in candidates)
            {
                found = await ClaimPullCandidateAsync(db, taskId, hubs[0], workerId, lease,
                    matchPartition, matchCount, matchingBuckets, supported, pins, ownerFence, ct, topology, tenantScoped);
                if (found is not null) break;
            }

            if (found is null) break;
            results.Add(found);
            HubTelemetry.TasksClaimed.Add(1, HubTelemetry.HubTag(found.HubId),
                HubTelemetry.ActivityTag(found.TaskType));
        }
        if (_unconstrainedBatchClaimsEnabled && initialBatchCount < maxTasks)
            HubTelemetry.ClaimLegacyFallbackDuration.Record(
                Stopwatch.GetElapsedTime(fallbackStarted).TotalSeconds,
                new KeyValuePair<string, object?>("batch_result",
                    initialBatchCount == 0 ? "empty" : "partial"));
        var outcome = results.Count == 0 ? "empty" : "claimed";
        // Stable process-level label separates the two benchmark modes without
        // cardinality from hubs, workflow IDs or worker IDs.
        var mode = string.Equals(Environment.GetEnvironmentVariable("WFC_HUB_BATCH_HISTORY_ENABLED"),
            "false", StringComparison.OrdinalIgnoreCase) ||
            Environment.GetEnvironmentVariable("WFC_HUB_BATCH_HISTORY_ENABLED") == "0" ? "legacy" : "batch";
        var modeTag = new KeyValuePair<string, object?>("history_mode", mode);
        var outcomeTag = new KeyValuePair<string, object?>("outcome", outcome);
        var claimStrategyTag = new KeyValuePair<string, object?>("claim_strategy",
            _unconstrainedBatchClaimsEnabled ? "batch" : "legacy");
        HubTelemetry.ClaimDuration.Record(Stopwatch.GetElapsedTime(claimStarted).TotalSeconds,
            outcomeTag, modeTag, claimStrategyTag);
        HubTelemetry.ClaimCandidateCount.Record(scannedCandidates, outcomeTag, modeTag, claimStrategyTag);
        HubTelemetry.ClaimReturnedCount.Record(results.Count, outcomeTag, modeTag, claimStrategyTag);
        span?.SetTag("tasks.claimed", results.Count);
        span?.SetTag("tasks.candidates_scanned", scannedCandidates);
        span?.SetTag("tasks.claim_amplification", results.Count == 0 ? scannedCandidates : (double)scannedCandidates / results.Count);
        return results;
        }
        finally
        {
            if (queuedSlotAcquired)
            {
                HubTelemetry.ClaimAdmissionQueued.Add(-1);
                _claimWaitSlots.Release();
            }
            if (gateAcquired)
            {
                HubTelemetry.ClaimAdmissionActive.Add(-1);
                _claimGate.Release();
            }
        }
    }

    internal async Task<HubCandidateClaimResult> ClaimCandidateAsync(
        HubCandidateClaim request, CancellationToken ct, HubCandidateClaimTestHooks? testHooks = null)
    {
        var result = await ClaimCandidateBatchAsync(new(
            [new(request.TaskId, request.ObservedEpoch, Topology: request.Topology)], request.WorkerId, request.HubId,
            request.Partition, request.PartitionCount, request.Capabilities, request.Workflows,
            request.Owner, request.Lease, request.Topology), ct, testHooks);
        return new(result.Status, result.Leases.SingleOrDefault());
    }

    // A positive lookup confirms this exact live lease. A negative lookup is
    // inconclusive: an uncertain transaction may still be completing, or the
    // lease may have expired or been superseded. Never infer an unused credit.
    internal async Task<bool> IsCandidateLeaseCurrentAsync(HubLeasedTask tentative, string workerId, CancellationToken ct)
    {
        await using var cmd = _dataSource.CreateCommand("""
            SELECT EXISTS (SELECT 1 FROM wfc_scale.hub_task
              WHERE id=@id AND hub_id=@hub AND state=1 AND owner=@worker
                AND epoch=@epoch AND lease_until>clock_timestamp())
            """);
        cmd.Parameters.AddWithValue("id", tentative.Id);
        cmd.Parameters.AddWithValue("hub", tentative.HubId);
        cmd.Parameters.AddWithValue("worker", workerId);
        cmd.Parameters.AddWithValue("epoch", tentative.Epoch);
        return (bool)(await cmd.ExecuteScalarAsync(ct))!;
    }

    // True only when the database clock has passed the tentative deadline and
    // this exact epoch is not still live. This retires bookkeeping; it does not
    // prove whether the transaction once committed or mint a worker credit.
    internal async Task<bool> CanRetireCandidateLeaseAsync(HubLeasedTask tentative, string workerId, CancellationToken ct)
    {
        await using var cmd = _dataSource.CreateCommand("""
            SELECT clock_timestamp() > @until AND NOT EXISTS (SELECT 1 FROM wfc_scale.hub_task
                WHERE id=@id AND hub_id=@hub AND state=1 AND owner=@worker AND epoch=@epoch AND lease_until>clock_timestamp())
            """);
        cmd.Parameters.AddWithValue("id",tentative.Id); cmd.Parameters.AddWithValue("hub",tentative.HubId);
        cmd.Parameters.AddWithValue("worker",workerId); cmd.Parameters.AddWithValue("epoch",tentative.Epoch);
        cmd.Parameters.AddWithValue("until",tentative.LeaseUntil);
        return (bool)(await cmd.ExecuteScalarAsync(ct))!;
    }

    internal async Task<HashSet<(Guid Id, long Epoch)>> RetirableCandidateLeasesAsync(
        IReadOnlyList<(HubLeasedTask Lease, string Worker)> leases, CancellationToken ct)
    {
        if (leases.Count is < 1 or > 256) throw new ArgumentOutOfRangeException(nameof(leases));
        await using var cmd = _dataSource.CreateCommand("""
            SELECT x.id,x.epoch FROM jsonb_to_recordset(@leases)
              AS x(id uuid,hub text,worker text,epoch bigint,deadline timestamptz)
            WHERE clock_timestamp() > x.deadline AND NOT EXISTS (
                SELECT 1 FROM wfc_scale.hub_task t WHERE t.id=x.id AND t.hub_id=x.hub
                  AND t.state=1 AND t.owner=x.worker AND t.epoch=x.epoch AND t.lease_until>clock_timestamp())
            """);
        cmd.Parameters.Add("leases", NpgsqlDbType.Jsonb).Value = JsonSerializer.Serialize(leases.Select(x => new {
            id = x.Lease.Id, hub = x.Lease.HubId, worker = x.Worker, epoch = x.Lease.Epoch, deadline = x.Lease.LeaseUntil
        }));
        var result = new HashSet<(Guid, long)>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct)) result.Add((reader.GetGuid(0), reader.GetInt64(1)));
        HubTelemetry.CandidateReconciliationQueries.Add(1);
        return result;
    }

    // One owner, worker and transaction: callers must have a real reserved
    // credit for every item.
    internal async Task<HubCandidateBatchResult> ClaimCandidateBatchAsync(HubCandidateBatchClaim request,
        CancellationToken ct, HubCandidateClaimTestHooks? testHooks = null)
    {
        if (request.Items.Count is < 1 or > 32 || request.Items.Any(x => x.TaskId == Guid.Empty || x.ObservedEpoch < 0) ||
            request.Items.Any(x => x.WorkerId is not null && (string.IsNullOrWhiteSpace(x.WorkerId) || x.WorkerId.Length > 128) ||
                x.Capabilities is { Count: < 1 or > 128 } || x.Workflows?.Count > 128) ||
            request.Items.Select(x => x.TaskId).Distinct().Count() != request.Items.Count ||
            string.IsNullOrWhiteSpace(request.WorkerId) || request.WorkerId.Length > 128 ||
            string.IsNullOrWhiteSpace(request.HubId) || request.HubId.Length > 80 ||
            request.PartitionCount is < 1 or > 64 || request.Partition < 0 || request.Partition >= request.PartitionCount ||
            request.Owner.HubId != request.HubId || request.Owner.Partition != request.Partition || request.Owner.Epoch < 1 ||
            request.Capabilities.Count is < 1 or > 128 || request.Workflows?.Count > 128 ||
            request.Lease < TimeSpan.FromSeconds(10) || request.Lease > TimeSpan.FromMinutes(5))
            throw new ArgumentException("Invalid candidate batch claim parameters");
        var strategyTag = new KeyValuePair<string, object?>("claim_strategy", "candidate");
        if (!await _claimGate.WaitAsync(0, ct))
        {
            HubTelemetry.ClaimAdmissionDeferred.Add(1, strategyTag);
            return new(HubCandidateClaimStatus.AdmissionDeferred, []);
        }
        var started = Stopwatch.GetTimestamp();
        var outcome = "error";
        HubTelemetry.ClaimAdmissionActive.Add(1, strategyTag);
        try
        {
            await using var db = await _dataSource.OpenConnectionAsync(ct);
            await using var tx = await db.BeginTransactionAsync(ct);
            if (!await HubMatchingPartitionLeaseStore.LockOwnerForAdmissionAsync(db,tx,request.Owner,request.PartitionCount,ct))
                return Finish(HubCandidateClaimStatus.OwnerLost, "owner_lost", []);
            var claimed = new List<(HubLeasedTask Lease, bool HasStep)>();
            var tenantScoped = request.Items.Any(x => x.TenantScoped);
            var sql = tenantScoped
                ? CandidateBatchAdmissionSql.Replace("/*tenant_claim_scope*/",
                    "AND (t.id<>ALL(@scoped_ids) OR (" + ScopedClaimEligibility + "))")
                : CandidateBatchAdmissionSql;
            await using (var cmd = new NpgsqlCommand(sql,db,tx))
            {
                cmd.Parameters.Add("selected",NpgsqlDbType.Jsonb).Value = JsonSerializer.Serialize(request.Items.Select(x => new {
                    id=x.TaskId, epoch=x.ObservedEpoch, worker=x.WorkerId ?? request.WorkerId,
                    capabilities=(x.Capabilities ?? request.Capabilities).Select(c => new { hub=c.HubId,task_type=c.TaskType,version=c.Version }),
                    pins=(x.Capabilities is null ? request.Workflows : x.Workflows)?.Select(w => new { hub=w.HubId,definition=w.DefinitionId,version=w.Version }),
                    region=(x.WorkerId is null ? request.Topology : x.Topology)?.Region,
                    node_id=(x.WorkerId is null ? request.Topology : x.Topology)?.NodeId,
                    labels=(x.WorkerId is null ? request.Topology : x.Topology)?.Labels
                }));
                if (tenantScoped)
                    cmd.Parameters.AddWithValue("scoped_ids",
                        request.Items.Where(x => x.TenantScoped).Select(x => x.TaskId).ToArray());
                cmd.Parameters.AddWithValue("hub",request.HubId); cmd.Parameters.AddWithValue("count",request.PartitionCount);
                cmd.Parameters.AddWithValue("partition",request.Partition);
                cmd.Parameters.Add("lease",NpgsqlDbType.Interval).Value=request.Lease;
                await using var rows = await cmd.ExecuteReaderAsync(ct);
                while (await rows.ReadAsync(ct))
                {
                    var workflow=rows.IsDBNull(5) ? (Guid?)null : rows.GetGuid(5);
                    var task=new HubLeasedTask(rows.GetGuid(0),rows.GetString(1),rows.GetInt32(2),rows.GetString(3),rows.GetInt32(4),workflow,
                        JsonDocument.Parse(rows.GetString(6)).RootElement.Clone(),rows.GetInt64(7),rows.GetInt32(8),rows.GetDateTime(9));
                    claimed.Add((task,workflow.HasValue && !rows.IsDBNull(10)));
                }
            }
            if (claimed.Count == 0) return Finish(HubCandidateClaimStatus.Unavailable, "empty", []);
            var stepIds=claimed.Where(x => x.HasStep).Select(x => x.Lease.Id).ToArray();
            if (stepIds.Length != 0)
            {
                await using var attempt = new NpgsqlCommand("""
                    UPDATE wfc_scale.hub_task_attempt SET finished_at=clock_timestamp(),outcome='LeaseExpired'
                    WHERE task_id=ANY(@ids) AND finished_at IS NULL;
                    INSERT INTO wfc_scale.hub_task_attempt(task_id,epoch,workflow_id,step_index,attempt_number,worker_id)
                    SELECT id,epoch,workflow_id,COALESCE(workflow_step,native_step_id),attempts,owner
                    FROM wfc_scale.hub_task WHERE id=ANY(@ids);
                    """,db,tx);
                attempt.Parameters.AddWithValue("ids",stepIds);
                await attempt.ExecuteNonQueryAsync(ct);
            }
            var workflowIds=claimed.Where(x => x.Lease.WorkflowId.HasValue && x.Lease.TaskType is "__workflow__" or "__native_workflow__").Select(x => x.Lease.Id).ToArray();
            if (workflowIds.Length != 0)
            {
                await using var journal = new NpgsqlCommand("""
                    INSERT INTO wfc_scale.hub_workflow_event(workflow_id,step_index,task_id,activity_type,event_type,payload)
                    SELECT w.id,w.next_step,t.id,t.task_type,'WorkflowTaskClaimed',jsonb_build_object('worker',t.owner,'epoch',t.epoch)
                    FROM wfc_scale.hub_task t JOIN wfc_scale.hub_workflow w ON w.id=t.workflow_id WHERE t.id=ANY(@ids)
                    """,db,tx);
                journal.Parameters.AddWithValue("ids",workflowIds);
                await journal.ExecuteNonQueryAsync(ct);
            }
            if (testHooks?.BeforeOwnerRecheck is not null) await testHooks.BeforeOwnerRecheck(ct);
            try { await CheckClaimOwnerAsync(db,tx,request.HubId,request.Partition,new(request.Owner.OwnerId,request.Owner.Epoch),false,ct); }
            catch (InvalidOperationException) { return Finish(HubCandidateClaimStatus.OwnerLost, "owner_lost", []); }
            var leases=claimed.Select(x=>x.Lease).ToArray();
            try { if (testHooks?.Commit is not null) await testHooks.Commit(tx,ct); else await tx.CommitAsync(ct); }
            catch (Exception) { return Finish(HubCandidateClaimStatus.CommitOutcomeUnknown, "commit_unknown", leases); }
            foreach (var lease in leases)
                HubTelemetry.TasksClaimed.Add(1, HubTelemetry.HubTag(lease.HubId), HubTelemetry.ActivityTag(lease.TaskType));
            return Finish(HubCandidateClaimStatus.Leased, "claimed", leases);
        }
        finally
        {
            _claimGate.Release();
            var seconds = Stopwatch.GetElapsedTime(started).TotalSeconds;
            HubTelemetry.ClaimAdmissionActive.Add(-1, strategyTag);
            HubTelemetry.CandidateAdmissionLatency.Record(seconds);
            HubTelemetry.ClaimDuration.Record(seconds, strategyTag, new KeyValuePair<string, object?>("outcome", outcome));
        }

        HubCandidateBatchResult Finish(HubCandidateClaimStatus status, string measureOutcome, HubLeasedTask[] leases)
        {
            outcome = measureOutcome;
            return new(status, leases);
        }
    }

    private static async Task<HubLeasedTask?> ClaimPullCandidateAsync(
        NpgsqlConnection db, Guid taskId, string ownerHub, string workerId, TimeSpan lease,
        int matchPartition, int matchCount, int[]? matchingBuckets, string[] supported, string? pins,
        HubClaimOwnerFence? ownerFence, CancellationToken ct, HubProcessorTopology? topology, bool tenantScoped)
    {
        HubLeasedTask found;
        await using var tx = await db.BeginTransactionAsync(ct);
        await CheckClaimOwnerAsync(db, tx, ownerHub, matchPartition, ownerFence, true, ct);
        Guid id; string hub; string taskType; int version, partition, attempts;
        int? workflowStep;
        Guid? workflow; string payload;
        await using (var row = new NpgsqlCommand("""
            SELECT id,hub_id,partition_id,task_type,task_version,workflow_id,
                   payload::text,attempts,COALESCE(workflow_step,native_step_id)
            FROM wfc_scale.hub_task t WHERE id = @id
              /*tenant_claim_scope*/
              AND t.hub_id || '|' || t.task_type || '|' || t.task_version::text = ANY(@types)
              AND /*indexed_partition_filter*/
              AND (task_type NOT IN ('__workflow__','__native_workflow__') OR @pins IS NULL OR EXISTS(
                SELECT 1 FROM wfc_scale.hub_workflow w,
                  jsonb_to_recordset(@pins) AS p(hub text,definition text,version integer)
                WHERE w.id=workflow_id AND w.hub_id=p.hub
                  AND w.definition_id=p.definition AND w.definition_version=p.version))
              AND NOT EXISTS (SELECT 1 FROM wfc_scale.hub_workflow w
                  WHERE w.id=workflow_id AND w.execution_mode='native' AND w.native_status<>'Runnable')
              -- Keep the eligibility check, but do not let stale statistics
              -- turn this primary-key lookup into an active-queue scan.
              AND attempts::bigint < max_attempts
              AND t.admission=1
              AND (t.required_region IS NULL OR (t.required_region COLLATE "C"=@region AND (t.required_node_id IS NULL OR t.required_node_id COLLATE "C"=@node)))
                  AND ((t.preferred_region IS NULL AND t.required_labels IS NULL) OR wfc_scale.hub_extended_affinity_matches(t.preferred_region,t.preferred_node_id,t.required_labels,t.affinity_fallback_at,@region,@node,@labels,statement_timestamp()))
              AND NOT EXISTS (SELECT 1 FROM wfc_scale.hub_task_constraint c WHERE c.task_id=t.id)
              AND ((state = 0 AND due_at <= now()) OR
                   (state = 1 AND lease_until < now()))
            FOR UPDATE SKIP LOCKED
            """.Replace("/*tenant_claim_scope*/", tenantScoped ? "AND " + ScopedClaimEligibility : "")
                .Replace("/*indexed_partition_filter*/", matchCount == 1
                ? "TRUE" : matchingBuckets is not null
                    ? "partition_id % 64 = ANY(@matchingBuckets)"
                    : "partition_id % @matchCount = @matchPartition"), db, tx))
        {
            row.Parameters.AddWithValue("id", taskId);
            AddAffinityParameters(row, topology);
            row.Parameters.AddWithValue("types", supported);
            row.Parameters.AddWithValue("matchCount", matchCount);
            row.Parameters.AddWithValue("matchPartition", matchPartition);
            row.Parameters.AddWithValue("matchingBuckets", matchingBuckets ?? Array.Empty<int>());
            row.Parameters.Add("pins",NpgsqlDbType.Jsonb).Value=(object?)pins??DBNull.Value;
            await using var reader = await row.ExecuteReaderAsync(ct);
            if (!await reader.ReadAsync(ct)) return null;
            id = reader.GetGuid(0);
            hub = reader.GetString(1);
            partition = reader.GetInt32(2);
            taskType = reader.GetString(3);
            version = reader.GetInt32(4);
            workflow = reader.IsDBNull(5) ? null : reader.GetGuid(5);
            payload = reader.GetString(6);
            attempts = reader.GetInt32(7);
            workflowStep = reader.IsDBNull(8) ? null : reader.GetInt32(8);
        }

        await using var claim = new NpgsqlCommand("""
            UPDATE wfc_scale.hub_task
            SET state = 1, owner = @owner, last_owner = @owner,
                epoch = epoch + 1, attempts = attempts + 1,
                lease_until = now() + @lease, updated_at = now(),
                affinity_lease_epoch=CASE WHEN required_region IS NOT NULL THEN epoch+1 END,
                affinity_lease_region=CASE WHEN required_region IS NOT NULL THEN @region END,
                affinity_lease_node_id=CASE WHEN required_region IS NOT NULL THEN @node END,
                affinity_policy_lease_epoch=CASE WHEN preferred_region IS NOT NULL OR required_labels IS NOT NULL THEN epoch+1 END,
                affinity_policy_lease_region=CASE WHEN preferred_region IS NOT NULL OR required_labels IS NOT NULL THEN @region END,
                affinity_policy_lease_node_id=CASE WHEN preferred_region IS NOT NULL OR required_labels IS NOT NULL THEN @node END,
                affinity_policy_lease_labels=CASE WHEN preferred_region IS NOT NULL OR required_labels IS NOT NULL THEN @labels END,
                affinity_policy_lease_at=CASE WHEN preferred_region IS NOT NULL OR required_labels IS NOT NULL THEN statement_timestamp() END
            WHERE id = @id
            RETURNING epoch, lease_until
            """, db, tx);
        claim.Parameters.AddWithValue("id", id);
        AddAffinityParameters(claim, topology);
        claim.Parameters.AddWithValue("owner", workerId);
        claim.Parameters.Add("lease", NpgsqlDbType.Interval).Value = lease;
        await using (var reader = await claim.ExecuteReaderAsync(ct))
        {
            if (!await reader.ReadAsync(ct))
                throw new InvalidOperationException("Locked task disappeared");
            var epoch = reader.GetInt64(0);
            var until = reader.GetDateTime(1);
            found = new(id, hub, partition, taskType, version, workflow,
                JsonDocument.Parse(payload).RootElement.Clone(), epoch, attempts + 1, until);
        }
        // A lease is a durable fencing epoch. Keep one actual claim
        // timestamp per managed workflow activity attempt, including
        // retries and lease takeovers. This is NOT worker CPU time.
        if (workflowStep is not null && workflow is not null)
        {
            await using (var replaced = new NpgsqlCommand("""
                UPDATE wfc_scale.hub_task_attempt
                SET finished_at=clock_timestamp(), outcome='LeaseExpired'
                WHERE task_id=@id AND finished_at IS NULL
                """, db, tx))
            {
                replaced.Parameters.AddWithValue("id", id);
                await replaced.ExecuteNonQueryAsync(ct);
            }
            await using var attempt = new NpgsqlCommand("""
                INSERT INTO wfc_scale.hub_task_attempt
                    (task_id,epoch,workflow_id,step_index,attempt_number,worker_id)
                VALUES (@id,@epoch,@workflow,@step,@number,@worker)
                """, db, tx);
            attempt.Parameters.AddWithValue("id", id);
            attempt.Parameters.AddWithValue("epoch", found.Epoch);
            attempt.Parameters.AddWithValue("workflow", workflow.Value);
            attempt.Parameters.AddWithValue("step", workflowStep.Value);
            attempt.Parameters.AddWithValue("number", attempts + 1);
            attempt.Parameters.AddWithValue("worker", workerId);
            await attempt.ExecuteNonQueryAsync(ct);
        }
        if (taskType is "__workflow__" or "__native_workflow__" && workflow is Guid processorWorkflow)
        {
            await using var log = new NpgsqlCommand("""
                INSERT INTO wfc_scale.hub_workflow_event
                (workflow_id,step_index,task_id,activity_type,event_type,payload)
                SELECT w.id,w.next_step,@task,@type,
                       'WorkflowTaskClaimed',
                       jsonb_build_object('worker',@worker,'epoch',@epoch)
                FROM wfc_scale.hub_workflow w WHERE w.id=@workflow
                """, db, tx);
            log.Parameters.AddWithValue("task", id);
            log.Parameters.AddWithValue("type", taskType);
            log.Parameters.AddWithValue("workflow", processorWorkflow);
            log.Parameters.AddWithValue("worker", workerId);
            log.Parameters.AddWithValue("epoch", found.Epoch);
            await log.ExecuteNonQueryAsync(ct);
        }
        await CheckClaimOwnerAsync(db, tx, ownerHub, matchPartition, ownerFence, false, ct);
        await tx.CommitAsync(ct);
        return found;
    }

    // Each branch locks at most the requested batch size. Their ordered merge
    // preserves the existing oldest-eligible selection, while SKIP LOCKED avoids
    // waiting on competitors. Rows locked by a branch but omitted by the merge
    // remain locked only until this transaction commits; they are never leased.
    // Set WFC_HUB_SPLIT_BATCH_CLAIM_CANDIDATES=false to use the original query.
    private static readonly string SplitBatchClaimSql = """
        WITH ready AS MATERIALIZED (
            SELECT t.id,t.sequence FROM wfc_scale.hub_task t
            WHERE t.state=0 AND t.due_at<=now() AND /*eligibility*/
            ORDER BY t.sequence LIMIT @limit FOR UPDATE OF t SKIP LOCKED
        ), expired AS MATERIALIZED (
            SELECT t.id,t.sequence FROM wfc_scale.hub_task t
            WHERE t.state=1 AND t.lease_until<now() AND /*eligibility*/
            ORDER BY t.sequence LIMIT @limit FOR UPDATE OF t SKIP LOCKED
        ), candidates AS MATERIALIZED (
            SELECT id FROM (SELECT id,sequence FROM ready UNION ALL
                            SELECT id,sequence FROM expired) eligible
            ORDER BY sequence LIMIT @limit
        )
        UPDATE wfc_scale.hub_task t
        SET state=1, owner=@owner, last_owner=@owner, epoch=t.epoch+1,
            attempts=t.attempts+1, lease_until=now()+@lease, updated_at=now(),
                affinity_lease_epoch=CASE WHEN t.required_region IS NOT NULL THEN t.epoch+1 END,
                affinity_lease_region=CASE WHEN t.required_region IS NOT NULL THEN @region END,
                affinity_lease_node_id=CASE WHEN t.required_region IS NOT NULL THEN @node END,
                affinity_policy_lease_epoch=CASE WHEN t.preferred_region IS NOT NULL OR t.required_labels IS NOT NULL THEN t.epoch+1 END,
                affinity_policy_lease_region=CASE WHEN t.preferred_region IS NOT NULL OR t.required_labels IS NOT NULL THEN @region END,
                affinity_policy_lease_node_id=CASE WHEN t.preferred_region IS NOT NULL OR t.required_labels IS NOT NULL THEN @node END,
                affinity_policy_lease_labels=CASE WHEN t.preferred_region IS NOT NULL OR t.required_labels IS NOT NULL THEN @labels END,
                affinity_policy_lease_at=CASE WHEN t.preferred_region IS NOT NULL OR t.required_labels IS NOT NULL THEN statement_timestamp() END
        FROM candidates c WHERE t.id=c.id
        RETURNING t.id,t.hub_id,t.partition_id,t.task_type,t.task_version,
                  t.workflow_id,t.payload::text,t.epoch,t.attempts,t.lease_until,
                  COALESCE(t.workflow_step,t.native_step_id)
        """.Replace("/*eligibility*/", BatchEligibility);

    private const string BatchEligibility = """
            /*hub_filter*/ AND /*indexed_partition_filter*/
            /*tenant_claim_scope*/
            AND t.hub_id || '|' || t.task_type || '|' || t.task_version::text = ANY(@types)
            AND t.attempts < t.max_attempts
            AND t.admission=1
            AND (t.required_region IS NULL OR (t.required_region COLLATE "C"=@region AND (t.required_node_id IS NULL OR t.required_node_id COLLATE "C"=@node)))
                  AND ((t.preferred_region IS NULL AND t.required_labels IS NULL) OR wfc_scale.hub_extended_affinity_matches(t.preferred_region,t.preferred_node_id,t.required_labels,t.affinity_fallback_at,@region,@node,@labels,statement_timestamp()))
            AND NOT EXISTS (SELECT 1 FROM wfc_scale.hub_task_constraint c WHERE c.task_id=t.id)
            AND NOT EXISTS (SELECT 1 FROM wfc_scale.hub_workflow w
                            WHERE w.id=t.workflow_id AND w.execution_mode='native'
                              AND w.native_status<>'Runnable')
            AND (t.task_type NOT IN ('__workflow__','__native_workflow__')
                 OR @pins IS NULL OR EXISTS (
                     SELECT 1 FROM wfc_scale.hub_workflow w,
                         jsonb_to_recordset(@pins) AS p(hub text,definition text,version integer)
                     WHERE w.id=t.workflow_id AND w.hub_id=p.hub
                       AND w.definition_id=p.definition AND w.definition_version=p.version))
            """;

    internal static void AddExtendedAffinityParameters(NpgsqlCommand command, HubProcessorAffinity? affinity)
    {
        command.Parameters.Add("preferredRegion", NpgsqlDbType.Text).Value = (object?)affinity?.PreferredRegion ?? DBNull.Value;
        command.Parameters.Add("preferredNode", NpgsqlDbType.Text).Value = (object?)affinity?.PreferredNodeId ?? DBNull.Value;
        command.Parameters.Add("requiredLabels", NpgsqlDbType.Jsonb).Value = (object?)HubAffinityLabels.ToJson(affinity?.RequiredLabels) ?? DBNull.Value;
        command.Parameters.Add("fallbackSeconds", NpgsqlDbType.Integer).Value = (object?)affinity?.EffectiveFallbackSeconds ?? DBNull.Value;
    }

    private static void AddAffinityParameters(NpgsqlCommand command, HubProcessorTopology? topology)
    {
        command.Parameters.Add("region", NpgsqlDbType.Text).Value = (object?)topology?.Region ?? DBNull.Value;
        command.Parameters.Add("node", NpgsqlDbType.Text).Value = (object?)topology?.NodeId ?? DBNull.Value;
        command.Parameters.Add("labels", NpgsqlDbType.Jsonb).Value = (object?)HubAffinityLabels.ToJson(topology?.Labels) ?? DBNull.Value;
    }

    // Single-round-trip pull selection and lease update.
    private async Task<IReadOnlyList<HubLeasedTask>> ClaimUnconstrainedBatchAsync(
        NpgsqlConnection db, string workerId, IReadOnlyList<string> hubs,
        string[] supported, string? pins, int maxTasks, TimeSpan lease,
        int matchingPartition, int matchingCount, int[]? matchingBuckets, CancellationToken ct,
        HubMatchingPartitionLease? matchingOwner = null, HubClaimOwnerFence? ownerFence = null,
        HubProcessorTopology? topology = null, bool tenantScoped = false)
    {
        var started = Stopwatch.GetTimestamp();
        await using var tx = await db.BeginTransactionAsync(ct);
        if (matchingOwner is not null &&
            !await HubMatchingPartitionLeaseStore.LockOwnerForAdmissionAsync(
                db, tx, matchingOwner, matchingCount, ct))
            throw new InvalidOperationException("Matching owner generation is no longer valid");
        await CheckClaimOwnerAsync(db, tx, hubs[0], matchingPartition, ownerFence, true, ct);
        var claimed = new List<(HubLeasedTask Lease, bool HasStep)>();
        await using (var command = new NpgsqlCommand((_splitBatchClaimCandidatesEnabled ? SplitBatchClaimSql : """
            WITH candidates AS MATERIALIZED (
                SELECT t.id
                FROM wfc_scale.hub_task t
                WHERE /*hub_filter*/
                  /*tenant_claim_scope*/
                  AND t.state IN (0,1)
                  AND /*indexed_partition_filter*/
                  AND t.hub_id || '|' || t.task_type || '|' || t.task_version::text = ANY(@types)
                  AND t.attempts < t.max_attempts
                  AND t.admission=1
                  AND (t.required_region IS NULL OR (t.required_region COLLATE "C"=@region AND (t.required_node_id IS NULL OR t.required_node_id COLLATE "C"=@node)))
                  AND ((t.preferred_region IS NULL AND t.required_labels IS NULL) OR wfc_scale.hub_extended_affinity_matches(t.preferred_region,t.preferred_node_id,t.required_labels,t.affinity_fallback_at,@region,@node,@labels,statement_timestamp()))
                  AND NOT EXISTS (SELECT 1 FROM wfc_scale.hub_task_constraint c WHERE c.task_id=t.id)
                  AND ((t.state=0 AND t.due_at<=now()) OR
                       (t.state=1 AND t.lease_until<now()))
                  AND NOT EXISTS (
                      SELECT 1 FROM wfc_scale.hub_workflow w
                      WHERE w.id=t.workflow_id AND w.execution_mode='native'
                        AND w.native_status<>'Runnable')
                  AND (t.task_type NOT IN ('__workflow__','__native_workflow__')
                       OR @pins IS NULL OR EXISTS (
                           SELECT 1 FROM wfc_scale.hub_workflow w,
                               jsonb_to_recordset(@pins) AS p(hub text,definition text,version integer)
                           WHERE w.id=t.workflow_id AND w.hub_id=p.hub
                             AND w.definition_id=p.definition AND w.definition_version=p.version))
                ORDER BY t.sequence
                LIMIT @limit
                FOR UPDATE OF t SKIP LOCKED
            )
            UPDATE wfc_scale.hub_task t
            SET state=1, owner=@owner, last_owner=@owner, epoch=t.epoch+1,
                attempts=t.attempts+1, lease_until=now()+@lease, updated_at=now(),
                affinity_lease_epoch=CASE WHEN t.required_region IS NOT NULL THEN t.epoch+1 END,
                affinity_lease_region=CASE WHEN t.required_region IS NOT NULL THEN @region END,
                affinity_lease_node_id=CASE WHEN t.required_region IS NOT NULL THEN @node END,
                affinity_policy_lease_epoch=CASE WHEN t.preferred_region IS NOT NULL OR t.required_labels IS NOT NULL THEN t.epoch+1 END,
                affinity_policy_lease_region=CASE WHEN t.preferred_region IS NOT NULL OR t.required_labels IS NOT NULL THEN @region END,
                affinity_policy_lease_node_id=CASE WHEN t.preferred_region IS NOT NULL OR t.required_labels IS NOT NULL THEN @node END,
                affinity_policy_lease_labels=CASE WHEN t.preferred_region IS NOT NULL OR t.required_labels IS NOT NULL THEN @labels END,
                affinity_policy_lease_at=CASE WHEN t.preferred_region IS NOT NULL OR t.required_labels IS NOT NULL THEN statement_timestamp() END
            FROM candidates c WHERE t.id=c.id
            RETURNING t.id,t.hub_id,t.partition_id,t.task_type,t.task_version,
                      t.workflow_id,t.payload::text,t.epoch,t.attempts,t.lease_until,
                      COALESCE(t.workflow_step,t.native_step_id)
            """).Replace("/*tenant_claim_scope*/", tenantScoped ? "AND " + ScopedClaimEligibility : "")
               .Replace("/*hub_filter*/", hubs.Count == 1
                ? "t.hub_id = @hub" : "t.hub_id = ANY(@hubs)")
               .Replace("/*indexed_partition_filter*/", matchingCount == 1
                ? "TRUE" : matchingBuckets is not null
                    ? "t.partition_id % 64 = ANY(@matchingBuckets)"
                    : "t.partition_id % @matchCount = @matchPartition"), db, tx))
        {
            command.Parameters.AddWithValue("hubs", hubs.ToArray());
            command.Parameters.AddWithValue("hub", hubs[0]);
            command.Parameters.AddWithValue("matchCount", matchingCount);
            command.Parameters.AddWithValue("matchPartition", matchingPartition);
            command.Parameters.AddWithValue("matchingBuckets", matchingBuckets ?? Array.Empty<int>());
            command.Parameters.AddWithValue("types", supported);
            command.Parameters.Add("pins", NpgsqlDbType.Jsonb).Value =
                (object?)pins ?? DBNull.Value;
            command.Parameters.AddWithValue("limit", maxTasks);
            command.Parameters.AddWithValue("owner", workerId);
            AddAffinityParameters(command, topology);
            command.Parameters.Add("lease", NpgsqlDbType.Interval).Value = lease;
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                var workflow = reader.IsDBNull(5) ? (Guid?)null : reader.GetGuid(5);
                var leased = new HubLeasedTask(
                    reader.GetGuid(0), reader.GetString(1), reader.GetInt32(2),
                    reader.GetString(3), reader.GetInt32(4), workflow,
                    JsonDocument.Parse(reader.GetString(6)).RootElement.Clone(),
                    reader.GetInt64(7), reader.GetInt32(8), reader.GetDateTime(9));
                claimed.Add((leased, workflow.HasValue && !reader.IsDBNull(10)));
            }
        }

        if (claimed.Count == 0)
        {
            await tx.CommitAsync(ct);
            HubTelemetry.ClaimUnconstrainedBatchCount.Record(0);
            HubTelemetry.ClaimUnconstrainedBatchDuration.Record(
                Stopwatch.GetElapsedTime(started).TotalSeconds);
            return Array.Empty<HubLeasedTask>();
        }

        // Preserve exactly the same attempt lifecycle as the legacy claim:
        // close the previous expired attempt, then append the new epoch.
        var stepTaskIds = claimed.Where(c => c.HasStep).Select(c => c.Lease.Id).ToArray();
        if (stepTaskIds.Length > 0)
        {
            await using (var close = new NpgsqlCommand("""
                UPDATE wfc_scale.hub_task_attempt
                SET finished_at=clock_timestamp(), outcome='LeaseExpired'
                WHERE task_id=ANY(@ids) AND finished_at IS NULL
                """, db, tx))
            {
                close.Parameters.AddWithValue("ids", stepTaskIds);
                await close.ExecuteNonQueryAsync(ct);
            }
            await using (var attempts = new NpgsqlCommand("""
                INSERT INTO wfc_scale.hub_task_attempt
                    (task_id,epoch,workflow_id,step_index,attempt_number,worker_id)
                SELECT t.id,t.epoch,t.workflow_id,
                       COALESCE(t.workflow_step,t.native_step_id),t.attempts,@worker
                FROM wfc_scale.hub_task t WHERE t.id=ANY(@ids)
                """, db, tx))
            {
                attempts.Parameters.AddWithValue("ids", stepTaskIds);
                attempts.Parameters.AddWithValue("worker", workerId);
                await attempts.ExecuteNonQueryAsync(ct);
            }
        }

        var workflowTaskIds = claimed.Where(c =>
            c.Lease.WorkflowId.HasValue &&
            c.Lease.TaskType is "__workflow__" or "__native_workflow__")
            .Select(c => c.Lease.Id).ToArray();
        if (workflowTaskIds.Length > 0)
        {
            await using var journal = new NpgsqlCommand("""
                INSERT INTO wfc_scale.hub_workflow_event
                    (workflow_id,step_index,task_id,activity_type,event_type,payload)
                SELECT w.id,w.next_step,t.id,t.task_type,'WorkflowTaskClaimed',
                       jsonb_build_object('worker',@worker,'epoch',t.epoch)
                FROM wfc_scale.hub_task t
                JOIN wfc_scale.hub_workflow w ON w.id=t.workflow_id
                WHERE t.id=ANY(@ids)
                """, db, tx);
            journal.Parameters.AddWithValue("ids", workflowTaskIds);
            journal.Parameters.AddWithValue("worker", workerId);
            await journal.ExecuteNonQueryAsync(ct);
        }

        await CheckClaimOwnerAsync(db, tx, hubs[0], matchingPartition, ownerFence, false, ct);
        await tx.CommitAsync(ct);
        HubTelemetry.ClaimUnconstrainedBatchCount.Record(claimed.Count);
        HubTelemetry.ClaimUnconstrainedBatchDuration.Record(
            Stopwatch.GetElapsedTime(started).TotalSeconds);
        foreach (var item in claimed)
            HubTelemetry.TasksClaimed.Add(1, HubTelemetry.HubTag(item.Lease.HubId),
                HubTelemetry.ActivityTag(item.Lease.TaskType));
        return claimed.Select(item => item.Lease).ToArray();
    }

    // The shared row lock serializes takeover against this transaction. Check
    // the deadline again after task/history writes so a long claim cannot
    // commit based solely on an already-expired owner lease.
    private static async Task CheckClaimOwnerAsync(NpgsqlConnection db, NpgsqlTransaction tx,
        string hub, int partition, HubClaimOwnerFence? fence, bool takeLock, CancellationToken ct)
    {
        if (fence is null) return;
        await using var command = new NpgsqlCommand("""
            SELECT 1 FROM wfc_scale.hub_matching_partition_owner
            WHERE hub_id=@hub AND matching_partition=@partition AND owner_id=@owner
              AND epoch=@epoch AND lease_until>clock_timestamp()
            """ + (takeLock ? " FOR SHARE" : ""), db, tx);
        command.Parameters.AddWithValue("hub", hub);
        command.Parameters.AddWithValue("partition", partition);
        command.Parameters.AddWithValue("owner", fence.OwnerId);
        command.Parameters.AddWithValue("epoch", fence.Epoch);
        if (await command.ExecuteScalarAsync(ct) is null)
            throw new InvalidOperationException("Matching owner lease was lost during claim");
    }

    public async Task<bool> IsManagedWorkflowStepAsync(Guid id, CancellationToken ct)
    {
        await using var cmd = _dataSource.CreateCommand("""
            SELECT workflow_step IS NOT NULL FROM wfc_scale.hub_task WHERE id=@id
            """);
        cmd.Parameters.AddWithValue("id", id);
        return await cmd.ExecuteScalarAsync(ct) is true;
    }

    public async Task<bool> HeartbeatAsync(Guid id, string worker, long epoch,
        TimeSpan lease, CancellationToken ct)
    {
        if (lease <= TimeSpan.Zero || lease > TimeSpan.FromMinutes(5)) return false;
        await using var command = _dataSource.CreateCommand("""
            WITH locked_lease AS MATERIALIZED (
                SELECT id, lease_until FROM wfc_scale.hub_task
                WHERE id=@id AND owner=@owner AND epoch=@epoch AND state=1 FOR UPDATE
            )
            UPDATE wfc_scale.hub_task t SET lease_until=clock_timestamp()+@lease, updated_at=clock_timestamp()
            FROM locked_lease l WHERE t.id=l.id AND l.lease_until>clock_timestamp()
            """);
        command.Parameters.AddWithValue("id", id);
        command.Parameters.AddWithValue("owner", worker);
        command.Parameters.AddWithValue("epoch", epoch);
        command.Parameters.Add("lease", NpgsqlDbType.Interval).Value = lease;
        return await command.ExecuteNonQueryAsync(ct) == 1;
    }

    public async Task<HubCompletionRoute?> GetCompletionRouteAsync(Guid id, CancellationToken ct)
    {
        await using var cmd = _dataSource.CreateCommand("""
            SELECT t.hub_id,
                   CASE WHEN t.dispatch_key IS NOT NULL THEN 3
                        WHEN w.execution_mode='remote' AND t.workflow_step IS NOT NULL
                             AND t.task_type<>'__workflow__' THEN 2
                        WHEN t.workflow_step IS NOT NULL THEN 1
                        ELSE 0 END
            FROM wfc_scale.hub_task t
            LEFT JOIN wfc_scale.hub_workflow w ON w.id=t.workflow_id
            WHERE t.id=@id
            """);
        cmd.Parameters.AddWithValue("id", id);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct)) return null;
        return new(reader.GetString(0), (HubCompletionKind)reader.GetInt32(1));
    }

    public async Task<bool> CompleteAsync(Guid id, string worker, long epoch,
        string resultJson, CancellationToken ct)
    {
        await using var cmd = _dataSource.CreateCommand("""
            UPDATE wfc_scale.hub_task
            SET state=2, owner=NULL, lease_until=NULL, result_json=@result, updated_at=now()
            WHERE id=@id AND owner=@owner AND epoch=@epoch
              AND state=1 AND lease_until>now()
            RETURNING task_type
            """);
        cmd.Parameters.AddWithValue("id", id);
        cmd.Parameters.AddWithValue("owner", worker);
        cmd.Parameters.AddWithValue("epoch", epoch);
        cmd.Parameters.Add("result", NpgsqlDbType.Jsonb).Value = resultJson;
        if (await cmd.ExecuteScalarAsync(ct) is string taskType)
        {
            if (taskType is not ("__workflow__" or "__native_workflow__"))
                HubTelemetry.ActivitiesCompleted.Add(1);
            return true;
        }

        // Client may retry after successful commit but a lost HTTP response.
        await using var check = _dataSource.CreateCommand("""
            SELECT 1 FROM wfc_scale.hub_task
            WHERE id=@id AND state=2 AND last_owner=@owner AND epoch=@epoch
              AND result_json=@result
            """);
        check.Parameters.AddWithValue("id", id);
        check.Parameters.AddWithValue("owner", worker);
        check.Parameters.AddWithValue("epoch", epoch);
        check.Parameters.Add("result", NpgsqlDbType.Jsonb).Value = resultJson;
        return await check.ExecuteScalarAsync(ct) is not null;
    }

    public async Task<bool> FailAsync(Guid id, string worker, long epoch,
        string error, TimeSpan retryDelay, CancellationToken ct)
    {
        if (retryDelay < TimeSpan.Zero || retryDelay > TimeSpan.FromHours(1))
            return false;
        await using var cmd = _dataSource.CreateCommand("""
            WITH failed AS (UPDATE wfc_scale.hub_task
            SET state=CASE WHEN attempts >= max_attempts THEN 3 ELSE 0 END,
                owner=NULL, lease_until=NULL, due_at=now()+@delay,
                last_error=@error, updated_at=now()
            WHERE id=@id AND state=1 AND owner=@owner AND epoch=@epoch
              AND lease_until>now() RETURNING id,state),
            closed AS (
              UPDATE wfc_scale.hub_task_attempt a SET finished_at=clock_timestamp(),
                outcome=CASE WHEN f.state=3 THEN 'Failed' ELSE 'RetryScheduled' END
              FROM failed f WHERE a.task_id=f.id AND a.epoch=@epoch AND a.finished_at IS NULL
              RETURNING a.task_id
            ) SELECT count(*) FROM failed
            """);
        cmd.Parameters.AddWithValue("id", id);
        cmd.Parameters.AddWithValue("owner", worker);
        cmd.Parameters.AddWithValue("epoch", epoch);
        cmd.Parameters.AddWithValue("error", error.Length > 1000 ? error[..1000] : error);
        cmd.Parameters.Add("delay", NpgsqlDbType.Interval).Value = retryDelay;
        return Convert.ToInt32(await cmd.ExecuteScalarAsync(ct)) == 1;
    }

    /// <summary>Refuse tenant traffic before the scope-integrity cutover is installed.</summary>
    public async Task EnsureTenantIsolationSchemaAsync(CancellationToken ct)
    {
        await using var cmd = _dataSource.CreateCommand("""
            SELECT
              (SELECT count(*) FROM pg_constraint WHERE convalidated AND (
                 (conrelid='wfc_scale.hub_task'::regclass AND conname='fk_hub_task_workflow_scope') OR
                 (conrelid='wfc_scale.hub_timer'::regclass AND conname='fk_hub_timer_workflow_scope') OR
                 (conrelid='wfc_scale.hub_workflow_history'::regclass AND conname='fk_hub_history_task_scope') OR
                 (conrelid='wfc_scale.hub_task_attempt'::regclass AND conname='fk_hub_attempt_task_scope') OR
                 (conrelid='wfc_scale.hub_workflow_event'::regclass AND conname='fk_hub_event_task_scope')
              ))=5 AND
              (SELECT count(*) FROM pg_trigger WHERE tgenabled IN ('O','A') AND (
                 (tgrelid='wfc_scale.hub_task'::regclass AND tgname='hub_task_scope_immutable') OR
                 (tgrelid='wfc_scale.hub_workflow'::regclass AND tgname='hub_workflow_scope_immutable')
              ))=2
            """);
        if (await cmd.ExecuteScalarAsync(ct) is not true)
            throw new InvalidOperationException("Tenant isolation requires validated migrations 044 and 045 and scope immutability");
        await ReadPushRecoveryKeyAsync(ct);
    }

    internal async Task<byte[]> ReadPushRecoveryKeyAsync(CancellationToken ct)
    {
        await using var cmd = _dataSource.CreateCommand("""
            SELECT secret FROM wfc_scale.hub_push_recovery_key WHERE singleton
            """);
        return await cmd.ExecuteScalarAsync(ct) is byte[] { Length: 32 } secret
            ? secret : throw new InvalidOperationException("Tenant isolation requires a push recovery key");
    }

    // Resolve ownership without loading customer payloads. Only the trusted
    // Gateway uses these metadata lookups to authorize existing resource IDs.
    public async Task<string?> ResolveResourceHubAsync(Guid id, bool workflow, CancellationToken ct)
    {
        var sql = workflow
            ? "SELECT hub_id FROM wfc_scale.hub_workflow WHERE id=@id"
            : "SELECT hub_id FROM wfc_scale.hub_task WHERE id=@id";
        await using var cmd = _dataSource.CreateCommand(sql);
        cmd.Parameters.AddWithValue("id", id);
        return await cmd.ExecuteScalarAsync(ct) as string;
    }

    // Used in the same repeatable-read snapshot as the runtime. Hold a share
    // lock through the payload/inbox read and check expiry after any lock wait.
    internal const string ScopedRuntimeLeaseSql = """
         AND hub_id=@hub AND EXISTS (
             WITH locked_lease AS MATERIALIZED (
                 SELECT lease_until FROM wfc_scale.hub_task
                 WHERE workflow_id=@id AND hub_id=@hub AND task_type=@task_type
                   AND state=1 AND starts_with(owner,@prefix) AND lease_until>clock_timestamp()
                 FOR SHARE
             )
             SELECT 1 FROM locked_lease WHERE lease_until>clock_timestamp()
         )
        """;

    internal static async Task<TRuntime?> ReadScopedRuntimeAsync<TRuntime>(Func<Task<TRuntime?>> read)
        where TRuntime : class
    {
        // PostgreSQL can invalidate the snapshot when a heartbeat changes the
        // lease row before the share lock is acquired. Recheck authority in a
        // fresh snapshot once, then fail closed if the read still contends.
        for (var attempt = 0; ; attempt++)
        {
            try { return await read(); }
            catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.SerializationFailure)
            {
                if (attempt > 0) return null;
            }
        }
    }

    public Task<HubTaskStatus?> GetAsync(Guid id, CancellationToken ct) =>
        GetCoreAsync(id, null, ct);

    public Task<HubTaskStatus?> GetForHubAsync(string hub, Guid id, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(hub);
        return GetCoreAsync(id, hub, ct);
    }

    private async Task<HubTaskStatus?> GetCoreAsync(Guid id, string? hub, CancellationToken ct)
    {
        await using var cmd = _dataSource.CreateCommand("""
            SELECT id, hub_id, partition_id, task_type, task_version,
                   state, attempts, last_error, result_json::text
            FROM wfc_scale.hub_task WHERE id=@id AND (@hub IS NULL OR hub_id=@hub)
            """);
        cmd.Parameters.AddWithValue("id", id);
        cmd.Parameters.Add("hub", NpgsqlDbType.Text).Value = (object?)hub ?? DBNull.Value;
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct)) return null;
        var states = new[] { "Ready", "Leased", "Complete", "Dead" };
        return new(reader.GetGuid(0), reader.GetString(1), reader.GetInt32(2),
            reader.GetString(3), reader.GetInt32(4), states[reader.GetInt16(5)],
            reader.GetInt32(6), reader.IsDBNull(7) ? null : reader.GetString(7),
            reader.IsDBNull(8) ? null : JsonDocument.Parse(reader.GetString(8)).RootElement.Clone());
    }

    /// <summary>
    /// Low-frequency recovery scan for missed PostgreSQL notifications.
    /// Returns shard-targetable hints, not a one-query-per-worker claim.
    /// The dispatcher deduplicates these before touching the claim store.
    /// </summary>
    public async Task<IReadOnlyList<(string Hub, string TaskType, int Version, int Partition)>> ReadyMatchingHintsAsync(
        CancellationToken ct, (string Hub, string TaskType, int Version, int Partition)? after = null)
    {
        await using var cmd = _dataSource.CreateCommand("""
            SELECT hub_id,task_type,task_version,partition_id
            FROM wfc_scale.hub_task
            WHERE attempts < max_attempts AND
                  ((state=0 AND due_at<=now()) OR
                  (state=1 AND lease_until<now()))
              AND (@start OR (hub_id,task_type,task_version,partition_id) >
                  (@hub,@type,@version,@partition))
            GROUP BY hub_id,task_type,task_version,partition_id
            ORDER BY hub_id,task_type,task_version,partition_id
            LIMIT 512
            """);
        cmd.Parameters.AddWithValue("start", after is null);
        cmd.Parameters.AddWithValue("hub", after?.Hub ?? "");
        cmd.Parameters.AddWithValue("type", after?.TaskType ?? "");
        cmd.Parameters.AddWithValue("version", after?.Version ?? 0);
        cmd.Parameters.AddWithValue("partition", after?.Partition ?? 0);
        var hints = new List<(string Hub, string TaskType, int Version, int Partition)>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
            hints.Add((reader.GetString(0), reader.GetString(1), reader.GetInt32(2),
                reader.GetInt32(3)));
        return hints;
    }

    public async Task<string[]> ReadyHubsAsync(CancellationToken ct)
    {
        // Seek past each discovered hub instead of reading every eligible task
        // before deduplicating. Keep the two states separate so each branch can
        // use its existing partial index; UNION merges hubs ready in both states.
        await using var cmd = _dataSource.CreateCommand("""
            WITH RECURSIVE ready AS (
                (SELECT hub_id FROM wfc_scale.hub_task
                 WHERE state=0 AND due_at<=now()
                 ORDER BY hub_id LIMIT 1)
                UNION ALL
                SELECT next.hub_id
                FROM ready previous
                CROSS JOIN LATERAL (
                    SELECT hub_id FROM wfc_scale.hub_task
                    WHERE hub_id>previous.hub_id AND state=0 AND due_at<=now()
                    ORDER BY hub_id LIMIT 1
                ) next
            ), expired AS (
                (SELECT hub_id FROM wfc_scale.hub_task
                 WHERE state=1 AND lease_until<now() AND attempts<max_attempts
                 ORDER BY hub_id LIMIT 1)
                UNION ALL
                SELECT next.hub_id
                FROM expired previous
                CROSS JOIN LATERAL (
                    SELECT hub_id FROM wfc_scale.hub_task
                    WHERE hub_id>previous.hub_id AND state=1
                      AND lease_until<now() AND attempts<max_attempts
                    ORDER BY hub_id LIMIT 1
                ) next
            )
            SELECT hub_id FROM ready
            UNION
            SELECT hub_id FROM expired
            """);
        var hubs = new List<string>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct)) hubs.Add(reader.GetString(0));
        return hubs.ToArray();
    }

    public async Task<int> DeadLetterExpiredAsync(CancellationToken ct)
    {
        await using var cmd = _dataSource.CreateCommand("""
            WITH expired AS (UPDATE wfc_scale.hub_task SET state=3, owner=NULL, lease_until=NULL,
                updated_at=now(), last_error=coalesce(last_error,'Lease expired after max attempts')
            WHERE state=1 AND lease_until<now() AND attempts>=max_attempts RETURNING id),
            closed AS (
              UPDATE wfc_scale.hub_task_attempt a SET finished_at=clock_timestamp(),outcome='LeaseExpired'
              FROM expired e WHERE a.task_id=e.id AND a.finished_at IS NULL RETURNING a.task_id
            ) SELECT count(*) FROM expired
            """);
        return Convert.ToInt32(await cmd.ExecuteScalarAsync(ct));
    }

    public async Task<HubDatabaseDiagnostics> DiagnosticsAsync(CancellationToken ct)
    {
        await using var command = _dataSource.CreateCommand("""
            SELECT (SELECT count(*) FROM pg_stat_activity
                    WHERE datname=current_database()),
                   (SELECT count(*) FROM pg_stat_activity
                    WHERE datname=current_database() AND state='active'),
                   (SELECT count(*) FROM wfc_scale.hub_task WHERE state=0 AND due_at<=now()),
                   (SELECT count(*) FROM wfc_scale.hub_task WHERE state=1 AND lease_until>now()),
                   (SELECT count(*) FROM wfc_scale.hub_task WHERE state=3)
            """);
        await using var reader = await command.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct)) throw new InvalidOperationException("Database metrics unavailable");
        return new(reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2),
            reader.GetInt64(3), reader.GetInt64(4));
    }

    public async Task PingAsync(CancellationToken ct)
    {
        await using var cmd = _dataSource.CreateCommand("SELECT 1");
        await cmd.ExecuteScalarAsync(ct);
    }

    public async ValueTask DisposeAsync()
    {
        await _dataSource.DisposeAsync();
        _claimGate.Dispose();
        _claimWaitSlots.Dispose();
    }
}
