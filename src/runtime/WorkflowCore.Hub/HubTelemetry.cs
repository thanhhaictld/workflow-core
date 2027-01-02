using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace WorkflowCore.Hub;

/// <summary>
/// Low-cardinality application telemetry. Never use workflow IDs, tenants,
/// request keys or payloads as metric labels. Trace spans may carry IDs but
/// must not include input/output payloads or auth tokens.
/// </summary>
public static class HubTelemetry
{
    public const string MeterName = "WorkflowCore.Hub";
    public const string ActivitySourceName = "WorkflowCore.Hub";
    private static readonly Meter Meter = new(MeterName, "1.0.0");
    public static readonly ActivitySource Traces = new(ActivitySourceName, "1.0.0");

    public static readonly Counter<long> WorkflowsStarted =
        Meter.CreateCounter<long>("workflow_hub_workflows_started", "{workflow}");
    public static readonly Counter<long> WorkflowsCompleted =
        Meter.CreateCounter<long>("workflow_hub_workflows_completed", "{workflow}");
    public static readonly Counter<long> WorkflowsFailed =
        Meter.CreateCounter<long>("workflow_hub_workflows_failed", "{workflow}");
    public static readonly Histogram<double> WorkflowDuration =
        Meter.CreateHistogram<double>("workflow_hub_workflow_duration_seconds", "s");
    private static long _pendingTimers;
    private static long _dueTimers;
    private static readonly ObservableGauge<long> TimerPending =
        Meter.CreateObservableGauge("workflow_hub_timer_pending",
            () => Volatile.Read(ref _pendingTimers), "{timer}");
    private static readonly ObservableGauge<long> TimerDue =
        Meter.CreateObservableGauge("workflow_hub_timer_due",
            () => Volatile.Read(ref _dueTimers), "{timer}");
    public static void PublishTimerSnapshot(HubRemoteTimerMetrics metrics)
    {
        Interlocked.Exchange(ref _pendingTimers, metrics.Pending);
        Interlocked.Exchange(ref _dueTimers, metrics.Due);
    }

    public static readonly Counter<long> TimerFired =
        Meter.CreateCounter<long>("workflow_hub_timer_fired", "{timer}");
    public static readonly Histogram<double> TimerFireLag =
        Meter.CreateHistogram<double>("workflow_hub_timer_fire_lag_seconds", "s");
    public static readonly Histogram<double> TimerBatchDuration =
        Meter.CreateHistogram<double>("workflow_hub_timer_batch_duration_seconds", "s");
    public static readonly Counter<long> TimerSchedulerErrors =
        Meter.CreateCounter<long>("workflow_hub_timer_scheduler_errors", "{error}");
    public static readonly Counter<long> ConnectivityDispatch=Meter.CreateCounter<long>("workflow_hub_connectivity_dispatch");
    // From gateway dispatch to a completed grant entering the worker outbox.
    public static readonly Histogram<double> ConnectivityGrantDuration=Meter.CreateHistogram<double>("workflow_hub_connectivity_grant_duration_seconds","s");
    public static readonly UpDownCounter<long> GrpcWorkerStreams=Meter.CreateUpDownCounter<long>("workflow_hub_grpc_worker_streams");
    public static readonly Counter<long> GrpcWorkerDirectGrants=Meter.CreateCounter<long>("workflow_hub_grpc_worker_direct_grants");
    public static readonly Counter<long> GrpcWorkerAssignments=Meter.CreateCounter<long>("workflow_hub_grpc_worker_assignments");
    public static readonly Counter<long> GrpcWorkerOperations=Meter.CreateCounter<long>("workflow_hub_grpc_worker_operations");
    public static readonly Counter<long> GrpcWorkerFallbacks=Meter.CreateCounter<long>("workflow_hub_grpc_worker_fallbacks");
    public static readonly Counter<long> DirectContinuationOffers=Meter.CreateCounter<long>("workflow_hub_direct_continuation_offers");
    public static readonly Counter<long> DirectContinuationOutcomes=Meter.CreateCounter<long>("workflow_hub_direct_continuation_outcomes");
    public static readonly Counter<long> ActivitiesCompleted = Meter.CreateCounter<long>("workflow_activities_completed");
    public static readonly Counter<long> TasksClaimed =
        Meter.CreateCounter<long>("workflow_hub_tasks_claimed", "{task}");
    public static readonly Counter<long> TasksCompleted =
        Meter.CreateCounter<long>("workflow_hub_tasks_completed", "{task}");
    public static readonly Counter<long> TasksFailed =
        Meter.CreateCounter<long>("workflow_hub_tasks_failed", "{task}");
    private static long _candidateCredits, _candidateReservations, _candidateEntries, _candidateBytes;
    private static readonly ObservableGauge<long> CandidateCredits = Meter.CreateObservableGauge(
        "workflow_hub_candidate_credits", () => Volatile.Read(ref _candidateCredits), "{credit}");
    private static readonly ObservableGauge<long> CandidateReservations = Meter.CreateObservableGauge(
        "workflow_hub_candidate_reservations", () => Volatile.Read(ref _candidateReservations), "{reservation}");
    private static readonly ObservableGauge<long> CandidateEntries = Meter.CreateObservableGauge(
        "workflow_hub_candidate_entries", () => Volatile.Read(ref _candidateEntries), "{candidate}");
    private static readonly ObservableGauge<long> CandidateBytes = Meter.CreateObservableGauge(
        "workflow_hub_candidate_bytes", () => Volatile.Read(ref _candidateBytes), "By");
    public static readonly Counter<long> CandidateCapacityFallbacks =
        Meter.CreateCounter<long>("workflow_hub_candidate_capacity_fallbacks", "{fallback}");
    public static readonly Counter<long> NotificationOutboxRows =
        Meter.CreateCounter<long>("workflow_hub_notification_outbox_rows", "{row}");
    public static readonly Histogram<double> NotificationOutboxAge =
        Meter.CreateHistogram<double>("workflow_hub_notification_outbox_oldest_age_seconds", "s");
    public static readonly Counter<long> CandidateReconciliationQueries =
        Meter.CreateCounter<long>("workflow_hub_candidate_reconciliation_queries", "{query}");
    public static readonly Histogram<int> CandidateBatchFill =
        Meter.CreateHistogram<int>("workflow_hub_candidate_batch_fill", "{task}");
    public static readonly Histogram<double> CandidateAdmissionLatency =
        Meter.CreateHistogram<double>("workflow_hub_candidate_admission_seconds", "s");
    public static readonly Histogram<double> CandidateOwnerFenceWait =
        Meter.CreateHistogram<double>("workflow_hub_candidate_owner_fence_wait_seconds", "s");
    public static readonly Histogram<double> CandidateOwnerRenewalDuration =
        Meter.CreateHistogram<double>("workflow_hub_candidate_owner_renewal_seconds", "s");
    public static readonly Histogram<double> CandidateDemandToAdmissionDuration =
        Meter.CreateHistogram<double>("workflow_hub_candidate_demand_to_admission_seconds", "s");
    public static readonly UpDownCounter<long> CandidateWaitingSessions =
        Meter.CreateUpDownCounter<long>("workflow_hub_candidate_waiting_sessions", "{session}");
    public static readonly Histogram<double> CandidateCapacityWait =
        Meter.CreateHistogram<double>("workflow_hub_candidate_capacity_wait_seconds", "s");
    public static readonly Counter<long> CandidateSignalBucketQueries =
        Meter.CreateCounter<long>("workflow_hub_candidate_signal_bucket_queries", "{query}");
    public static readonly Counter<long> CandidateSignalHintsCoalesced =
        Meter.CreateCounter<long>("workflow_hub_candidate_signal_hints_coalesced", "{hint}");
    public static readonly Counter<long> CandidateDiscoveryRows =
        Meter.CreateCounter<long>("workflow_hub_candidate_discovery_rows", "{row}");
    public static readonly Counter<long> CandidateHintsReceived =
        Meter.CreateCounter<long>("workflow_hub_candidate_task_hints_received", "{hint}");
    public static readonly Counter<long> CandidateHintsDeduped =
        Meter.CreateCounter<long>("workflow_hub_candidate_task_hints_deduped", "{hint}");
    public static readonly Counter<long> CandidateHintsDropped =
        Meter.CreateCounter<long>("workflow_hub_candidate_task_hints_dropped", "{hint}");
    public static readonly Counter<long> CandidateHydrationCalls =
        Meter.CreateCounter<long>("workflow_hub_candidate_hydration_calls", "{call}");
    public static readonly Counter<long> CandidateHydrationRows =
        Meter.CreateCounter<long>("workflow_hub_candidate_hydration_rows", "{row}");
    public static readonly Counter<long> CandidateHydrationOversized =
        Meter.CreateCounter<long>("workflow_hub_candidate_hydration_oversized", "{row}");
    public static readonly Counter<long> CandidateWorkflowMetadataCalls =
        Meter.CreateCounter<long>("workflow_hub_candidate_workflow_metadata_calls", "{call}");
    public static readonly Counter<long> CandidateWorkflowMetadataRows =
        Meter.CreateCounter<long>("workflow_hub_candidate_workflow_metadata_rows", "{row}");
    public static readonly Counter<long> CandidateWorkflowMetadataFailures =
        Meter.CreateCounter<long>("workflow_hub_candidate_workflow_metadata_failures", "{failure}");
    public static readonly Counter<long> CandidateWorkflowCacheHits =
        Meter.CreateCounter<long>("workflow_hub_candidate_workflow_cache_hits", "{hit}");
    public static readonly Counter<long> CandidateWorkflowCacheMisses =
        Meter.CreateCounter<long>("workflow_hub_candidate_workflow_cache_misses", "{miss}");
    public static readonly Counter<long> CandidateWorkflowCacheEvictions =
        Meter.CreateCounter<long>("workflow_hub_candidate_workflow_cache_evictions", "{eviction}");
    public static readonly Counter<long> CandidateRecoveryRequests =
        Meter.CreateCounter<long>("workflow_hub_candidate_recovery_requests", "{request}");
    // Matcher work is recorded per lock-held matching pass, with no task or
    // worker labels. Checks count entries visited in already type/version-indexed queues.
    public static readonly Histogram<double> CandidateMatcherLockDuration =
        Meter.CreateHistogram<double>("workflow_hub_candidate_match_lock_duration_seconds", "s");
    public static readonly Histogram<int> CandidateMatcherEntriesChecked =
        Meter.CreateHistogram<int>("workflow_hub_candidate_match_entries_checked", "{entry}");
    public static readonly Histogram<int> CandidateMatcherCompatibilityChecks =
        Meter.CreateHistogram<int>("workflow_hub_candidate_match_compatibility_checks", "{check}");
    public static readonly Histogram<int> CandidateMatcherUnmatchedCredits =
        Meter.CreateHistogram<int>("workflow_hub_candidate_match_unmatched_credits", "{credit}");
    // Fixed outcome vocabulary only; never export raw topology, labels or credentials.
    private static readonly Counter<long> AffinityCandidateChecks =
        Meter.CreateCounter<long>("workflow_hub_affinity_candidate_checks");
    private static readonly Counter<long> AffinityCandidateAdmissions =
        Meter.CreateCounter<long>("workflow_hub_affinity_candidate_admissions");
    private static readonly Counter<long> AffinityTopologyRegistrations =
        Meter.CreateCounter<long>("workflow_hub_affinity_topology_registrations");
    private static long _affinityHardRejected, _affinityPreferenceWaiting, _affinityPreferenceDeferred,
        _affinityRequiredAdmitted, _affinityPreferredAdmitted, _affinityFallbackAdmitted,
        _affinityVerifiedRegistrations, _affinityUnverifiedRegistrations, _affinityRejectedRegistrations;

    internal static void RecordAffinityChecks(int hardRejected, int waiting, int deferred)
    {
        if (hardRejected > 0) {
            Interlocked.Add(ref _affinityHardRejected, hardRejected);
            AffinityCandidateChecks.Add(hardRejected, new KeyValuePair<string,object?>("outcome","hard_mismatch"));
        }
        if (waiting > 0) {
            Interlocked.Add(ref _affinityPreferenceWaiting, waiting);
            AffinityCandidateChecks.Add(waiting, new KeyValuePair<string,object?>("outcome","before_fallback"));
        }
        if (deferred > 0) {
            Interlocked.Add(ref _affinityPreferenceDeferred, deferred);
            AffinityCandidateChecks.Add(deferred, new KeyValuePair<string,object?>("outcome","preferred_credit_available"));
        }
    }

    internal static void RecordAffinityAdmission(HubTaskCandidate task, HubProcessorTopology? topology)
    {
        if (task.Affinity is not { HasConstraints: true } policy) return;
        string outcome;
        if (policy.PreferredRegion is null) {
            Interlocked.Increment(ref _affinityRequiredAdmitted); outcome = "required";
        } else if (policy.Prefers(topology)) {
            Interlocked.Increment(ref _affinityPreferredAdmitted); outcome = "preferred";
        } else {
            Interlocked.Increment(ref _affinityFallbackAdmitted); outcome = "fallback";
        }
        AffinityCandidateAdmissions.Add(1, new KeyValuePair<string,object?>("outcome",outcome));
    }

    public static void RecordTopologyRegistration(bool verified, bool rejected = false)
    {
        string outcome;
        if (rejected) { Interlocked.Increment(ref _affinityRejectedRegistrations); outcome = "rejected"; }
        else if (verified) { Interlocked.Increment(ref _affinityVerifiedRegistrations); outcome = "verified"; }
        else { Interlocked.Increment(ref _affinityUnverifiedRegistrations); outcome = "unverified"; }
        AffinityTopologyRegistrations.Add(1, new KeyValuePair<string,object?>("outcome",outcome));
    }

    public static object AffinitySnapshot() => new {
        hardMismatchChecks = Interlocked.Read(ref _affinityHardRejected),
        beforeFallbackChecks = Interlocked.Read(ref _affinityPreferenceWaiting),
        preferredCreditDeferredChecks = Interlocked.Read(ref _affinityPreferenceDeferred),
        requiredAdmissions = Interlocked.Read(ref _affinityRequiredAdmitted),
        preferredAdmissions = Interlocked.Read(ref _affinityPreferredAdmitted),
        fallbackAdmissions = Interlocked.Read(ref _affinityFallbackAdmitted),
        verifiedRegistrations = Interlocked.Read(ref _affinityVerifiedRegistrations),
        unverifiedRegistrations = Interlocked.Read(ref _affinityUnverifiedRegistrations),
        rejectedRegistrations = Interlocked.Read(ref _affinityRejectedRegistrations)
    };

    public static readonly Counter<long> CandidateLeased =
        Meter.CreateCounter<long>("workflow_hub_candidate_leased", "{task}");
    public static void PublishCandidateSnapshot(int credits, int reservations, int entries, long bytes)
    {
        Interlocked.Exchange(ref _candidateCredits, credits);
        Interlocked.Exchange(ref _candidateReservations, reservations);
        Interlocked.Exchange(ref _candidateEntries, entries);
        Interlocked.Exchange(ref _candidateBytes, bytes);
    }
    // PostgreSQL hub-scoped advisory lock wait; tracks implicit native-runtime
    // coordination across runtime replicas.
    public static readonly Histogram<double> NativeEventLaneLockWait =
        Meter.CreateHistogram<double>("workflow_hub_native_event_lane_lock_wait_seconds", "s");
    public static readonly Histogram<double> ClaimDuration =
        Meter.CreateHistogram<double>("workflow_hub_claim_duration_seconds", "s");
    // P0 diagnostics: low-cardinality mode and operation only. No workflow,
    // worker, tenant or unbounded hub labels on histograms.
    public static readonly Histogram<double> NativeCommitDuration =
        Meter.CreateHistogram<double>("workflow_hub_native_commit_duration_seconds", "s");
    // Bounded cardinality diagnostic for the native, event-free fast path.
    public static readonly Counter<long> NativeEventLaneBypass =
        Meter.CreateCounter<long>("workflow_hub_native_event_lane_bypass", "{commit}");
    public static readonly Histogram<double> NativeWorkflowRowLockDuration =
        Meter.CreateHistogram<double>("workflow_hub_native_workflow_row_lock_duration_seconds", "s");
    public static readonly Histogram<double> NativeHistoryWriteDuration =
        Meter.CreateHistogram<double>("workflow_hub_native_history_write_duration_seconds", "s");
    public static readonly Histogram<int> NativeHistoryEventsPerCommit =
        Meter.CreateHistogram<int>("workflow_hub_native_history_events_per_commit", "{event}");
    public static readonly Histogram<int> ClaimCandidateCount =
        Meter.CreateHistogram<int>("workflow_hub_claim_candidates_scanned", "{task}");
    public static readonly Histogram<int> ClaimReturnedCount =
        Meter.CreateHistogram<int>("workflow_hub_claim_tasks_returned", "{task}");
    public static readonly Histogram<int> ClaimUnconstrainedBatchCount =
        Meter.CreateHistogram<int>("workflow_hub_claim_unconstrained_batch_count", "{task}");
    public static readonly Histogram<double> ClaimUnconstrainedBatchDuration =
        Meter.CreateHistogram<double>("workflow_hub_claim_unconstrained_batch_duration_seconds", "s");
    // An extra legacy claim scan after an empty/partial batch can dominate
    // high-cardinality matching workloads. Labels are strictly bounded.
    public static readonly Counter<long> ClaimBatchOutcome =
        Meter.CreateCounter<long>("workflow_hub_claim_batch_outcome", "{claim}");
    public static readonly Histogram<double> ClaimLegacyFallbackDuration =
        Meter.CreateHistogram<double>("workflow_hub_claim_legacy_fallback_duration_seconds", "s");
    public static readonly Histogram<double> StoreOperationDuration =
        Meter.CreateHistogram<double>("workflow_hub_store_duration_seconds", "s");
    public static readonly Counter<long> SseNotifications =
        Meter.CreateCounter<long>("workflow_hub_sse_notifications", "{notification}");
    // Low-cardinality transport health; no hub/tenant identifiers on these instruments.
    public static readonly Counter<long> PostgresHintsReceived =
        Meter.CreateCounter<long>("workflow_hub_pg_notify_received", "{notification}");
    public static readonly Counter<long> PostgresHintsForwarded =
        Meter.CreateCounter<long>("workflow_hub_pg_notify_forwarded", "{notification}");
    public static readonly Counter<long> PostgresListenerFailures =
        Meter.CreateCounter<long>("workflow_hub_pg_notify_failures", "{failure}");
    public static readonly UpDownCounter<long> PostgresListenersActive =
        Meter.CreateUpDownCounter<long>("workflow_hub_pg_notify_listeners", "{connection}");
    public static readonly UpDownCounter<long> SseConnections =
        Meter.CreateUpDownCounter<long>("workflow_hub_sse_connections", "{connection}");
    public static readonly UpDownCounter<long> SseTaskSessions =
        Meter.CreateUpDownCounter<long>("workflow_hub_sse_task_sessions", "{session}");
    public static readonly Counter<long> SseTasksDispatched =
        Meter.CreateCounter<long>("workflow_hub_sse_tasks_dispatched", "{task}");
    public static readonly Counter<long> MatchingOwnershipChanges =
        Meter.CreateCounter<long>("workflow_hub_matching_ownership_changes", "{change}");
    public static readonly Counter<long> SseTaskReconnects =
        Meter.CreateCounter<long>("workflow_hub_sse_task_reconnects", "{reconnect}");
    public static readonly Histogram<double> SseSessionFirstDispatch =
        Meter.CreateHistogram<double>("workflow_hub_sse_session_first_dispatch_seconds", "s");
    public static readonly UpDownCounter<long> WorkerInflight =
        Meter.CreateUpDownCounter<long>("workflow_hub_worker_inflight", "{task}");
    public static readonly Counter<long> WorkerExecutions =
        Meter.CreateCounter<long>("workflow_hub_worker_executions", "{task}");
    public static readonly Histogram<double> WorkerExecutionDuration =
        Meter.CreateHistogram<double>("workflow_hub_worker_execution_duration_seconds", "s");
    public static readonly Histogram<double> WorkerBodyDuration =
        Meter.CreateHistogram<double>("workflow_hub_worker_body_duration_seconds", "s");
    public static readonly Histogram<double> WorkerCompletionDuration =
        Meter.CreateHistogram<double>("workflow_hub_worker_completion_http_duration_seconds", "s");
    public static readonly Histogram<double> ClaimConnectionWait =
        Meter.CreateHistogram<double>("workflow_hub_claim_db_connection_acquire_seconds", "s");
    public static readonly Histogram<double> ClaimAdmissionWait =
        Meter.CreateHistogram<double>("workflow_hub_claim_admission_wait_seconds", "s");
    // Demand-matched claims can be deferred without consuming a DB connection,
    // but their readiness signal remains parked in the matcher.
    public static readonly Counter<long> ClaimAdmissionDeferred =
        Meter.CreateCounter<long>("workflow_hub_claim_admission_deferred", "{claim}");
    public static readonly UpDownCounter<long> ClaimAdmissionQueued =
        Meter.CreateUpDownCounter<long>("workflow_hub_claim_admission_queued", "{claim}");
    public static readonly UpDownCounter<long> ClaimAdmissionActive =
        Meter.CreateUpDownCounter<long>("workflow_hub_claim_admission_active", "{claim}");
    public static readonly Histogram<double> ClaimCandidateQuery =
        Meter.CreateHistogram<double>("workflow_hub_claim_candidate_query_seconds", "s");
    public static readonly Histogram<double> ClaimPermitCheck =
        Meter.CreateHistogram<double>("workflow_hub_claim_permit_check_seconds", "s");
    public static readonly Counter<long> MatchingDispatchAttempts =
        Meter.CreateCounter<long>("workflow_hub_matching_dispatch_attempts", "{attempt}");
    public static readonly Histogram<double> MatchingDispatchDuration =
        Meter.CreateHistogram<double>("workflow_hub_matching_dispatch_duration_seconds", "s");
    // Includes in-memory matching wait and deferred SQL admission retries.
    public static readonly Histogram<double> MatchingPollDuration =
        Meter.CreateHistogram<double>("workflow_hub_matching_poll_duration_seconds", "s");
    // These observable instruments are process-local, not estimates of
    // total machine / container memory. Resource service.instance.id disambiguates.
    private static readonly Meter ProcessMeter = new("WorkflowCore.Hub.Process", "1.0.0");
    private static readonly ObservableGauge<long> ProcessWorkingSet =
        ProcessMeter.CreateObservableGauge("workflow_hub_process_working_set_bytes",
            () => Environment.WorkingSet, "By", "Resident process memory");
    private static readonly ObservableGauge<long> ManagedHeap =
        ProcessMeter.CreateObservableGauge("workflow_hub_managed_heap_bytes",
            () => GC.GetTotalMemory(false), "By", "Approximate live managed heap");
    private static readonly ObservableGauge<long> ThreadPoolPending =
        ProcessMeter.CreateObservableGauge("workflow_hub_threadpool_pending",
            () => ThreadPool.PendingWorkItemCount, "{work_item}");
    // A process-local gauge. OpenTelemetry service.name and service.instance.id
    // identify each Hub/worker in Prometheus; no custom identity labels needed.
    private const long NoCpuSample = long.MinValue;
    private static long _processCpuPercentBits = NoCpuSample;
    private static readonly ObservableGauge<double> ProcessCpuPercent =
        ProcessMeter.CreateObservableGauge("workflow_hub_process_cpu_percent",
            ProcessCpuPercentMeasurements, "%",
            "Process CPU as a percentage of the CPU capacity visible to this container.");

    public static void PublishProcessCpuPercent(double value) =>
        Interlocked.Exchange(ref _processCpuPercentBits, BitConverter.DoubleToInt64Bits(value));

    private static IEnumerable<Measurement<double>> ProcessCpuPercentMeasurements()
    {
        var bits = Interlocked.Read(ref _processCpuPercentBits);
        if (bits != NoCpuSample)
            yield return new Measurement<double>(BitConverter.Int64BitsToDouble(bits));
    }

    // No measurements until the first sample succeeds. Disabling the sampler
    // must leave these series absent rather than report fabricated zero values.
    private static HubDatabaseDiagnostics? _databaseSnapshot;
    private static readonly ObservableGauge<long> DatabaseConnections =
        Meter.CreateObservableGauge("workflow_hub_database_connections",
            () => DatabaseMeasurements(s => s.DatabaseConnections), "{connection}");
    private static readonly ObservableGauge<long> ActiveDatabaseConnections =
        Meter.CreateObservableGauge("workflow_hub_database_active_connections",
            () => DatabaseMeasurements(s => s.ActiveDbConnections), "{connection}");
    private static readonly ObservableGauge<long> QueueReady =
        Meter.CreateObservableGauge("workflow_hub_queue_ready",
            () => DatabaseMeasurements(s => s.ReadyTasks), "{task}");
    private static readonly ObservableGauge<long> QueueLeased =
        Meter.CreateObservableGauge("workflow_hub_queue_leased",
            () => DatabaseMeasurements(s => s.LeasedTasks), "{task}");
    private static readonly ObservableGauge<long> QueueDead =
        Meter.CreateObservableGauge("workflow_hub_queue_dead",
            () => DatabaseMeasurements(s => s.DeadTasks), "{task}");

    private static IEnumerable<Measurement<long>> DatabaseMeasurements(Func<HubDatabaseDiagnostics, long> select)
    {
        var snapshot = Volatile.Read(ref _databaseSnapshot);
        if (snapshot is not null) yield return new Measurement<long>(select(snapshot));
    }

    public static void PublishDatabaseSnapshot(HubDatabaseDiagnostics stats) =>
        Volatile.Write(ref _databaseSnapshot, stats);

    public static KeyValuePair<string, object?> HubTag(string hub) => new("hub", hub);
    public static KeyValuePair<string, object?> TaskKindTag(string kind) => new("task_kind", kind);
    public static KeyValuePair<string, object?> ActivityTag(string type) =>
        new("activity_type", type);
}
