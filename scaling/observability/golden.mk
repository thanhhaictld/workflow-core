# Canonical distributed Hub golden profile (development/benchmark only).
# Read by GNU Make and scripts/owner-recovery.ps1. Keep assignments literal.
# Explicit environment / command-line overrides select experimental controls.
$(GOLDEN_TARGETS): export WFC_HUB_EXPERIMENTAL_DIRECT_CONTINUATION ?= true
$(GOLDEN_TARGETS): export WFC_HUB_TRANSPORT ?= grpc
$(GOLDEN_TARGETS): export WFC_HUB_CONNECTIVITY_MODE ?= distributed
$(GOLDEN_TARGETS): export WFC_HUB_REUSE_SNAPSHOT_CONTRACTS ?= true
$(GOLDEN_TARGETS): export WFC_HUB_METRICS_SAMPLER_ENABLED ?= false
$(GOLDEN_TARGETS): export WFC_HUB_DB_POOL ?= 12
$(GOLDEN_TARGETS): export WFC_HUB_CLAIM_ADMISSION_ENABLED ?= true
$(GOLDEN_TARGETS): export WFC_HUB_CLAIM_ADMISSION_MODE ?= demand
$(GOLDEN_TARGETS): export WFC_HUB_CLAIM_ADMISSION_LIMIT ?= 3
$(GOLDEN_TARGETS): export WFC_HUB_CLAIM_ADMISSION_MAX_WAITERS ?= 1
$(GOLDEN_TARGETS): export WFC_HUB_BATCH_UNCONSTRAINED_CLAIMS ?= false
$(GOLDEN_TARGETS): export WFC_HUB_SPLIT_BATCH_CLAIM_CANDIDATES ?= true
$(GOLDEN_TARGETS): export WFC_HUB_MATCHING_INDEXED_BUCKET_CLAIMS ?= true
$(GOLDEN_TARGETS): export WFC_HUB_COMPLETION_FAST_PATH_ENABLED ?= true
$(GOLDEN_TARGETS): export WFC_HUB_BATCH_HISTORY_ENABLED ?= true
$(GOLDEN_TARGETS): export WFC_HUB_NATIVE_EVENT_LANE_MODE ?= subscriptions
$(GOLDEN_TARGETS): export HUB_SCHEDULER_ENABLED ?= true
$(GOLDEN_TARGETS): export WFC_HUB_ADAPTIVE_CLAIMS ?= true
$(GOLDEN_TARGETS): export WFC_HUB_MATCHING_PARTITIONS ?= 4
$(GOLDEN_TARGETS): export WFC_HUB_TASK_SSE_PUSH ?= false
$(GOLDEN_TARGETS): export WORKFLOW_WORKERS ?= 8
$(GOLDEN_TARGETS): export ACTIVITY_WORKERS ?= 8
$(GOLDEN_TARGETS): export WFC_HUB_WORKER_MAX_SHARD_POLLS ?= 4
$(GOLDEN_TARGETS): export WFC_HUB_WORKER_MAX_INFLIGHT_PER_LANE ?= 0
$(GOLDEN_TARGETS): export WFC_HUB_WORKER_CAPACITY_FANOUT ?= false
$(GOLDEN_TARGETS): export WFC_HUB_PUSH_ENABLED ?= true
$(GOLDEN_TARGETS): export WFC_HUB_PUSH_TRUSTED_OWNERS ?= http://hub:5100,http://hub-2:5100
# Existing partition-owned candidate matching is enabled in the standard stack.
$(GOLDEN_TARGETS): export WFC_HUB_MATCHING_CANDIDATES_ENABLED ?= true
# Exact task-ID hydration is an experimental enhancement and remains off by default.
$(GOLDEN_TARGETS): export WFC_HUB_CANDIDATE_TASK_ID_HINTS_ENABLED ?= false
# Candidate admission concurrency is configured only by the canonical setting.
$(GOLDEN_TARGETS): export WFC_HUB_CANDIDATE_ADMISSION_CONCURRENCY ?= 2
$(GOLDEN_TARGETS): export WFC_HUB_CANDIDATE_BACKPRESSURE ?= true
$(GOLDEN_TARGETS): export WFC_HUB_CANDIDATE_CROSS_WORKER_BATCH ?= true
$(GOLDEN_TARGETS): export WFC_HUB_CANDIDATE_CONCURRENT_ADMISSION ?= true
$(GOLDEN_TARGETS): export WFC_HUB_CANDIDATE_BATCH_SIZE ?= 32
# Pair PostgreSQL outbox writes with a dispatcher on each Hub.
$(GOLDEN_TARGETS): export WFC_HUB_PG_OPTIONS ?= -c wfc.hub_notification_outbox=on
$(GOLDEN_TARGETS): export WFC_HUB_OUTBOX_ENABLED ?= true
$(GOLDEN_TARGETS): export WFC_HUB_OUTBOX_BATCH_SIZE ?= 128
$(GOLDEN_TARGETS): export WFC_HUB_OUTBOX_MIN_DELAY_MS ?= 10
$(GOLDEN_TARGETS): export WFC_HUB_OUTBOX_MAX_DELAY_MS ?= 1000

