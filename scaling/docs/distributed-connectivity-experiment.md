# Distributed connectivity — selected golden state

Base: experiment/grpc-dual-stream at b6f209364efba26bde255c091362a8d80b38ea41.
Validated golden state: 9df61660da1d6309a876ba2f59c06ca40e1ab476
([CI run 47653601267](https://github.com/thanhhaictld/workflow-core/actions/runs/47653601267),
all nine jobs passed, including four and sixteen processors and six lifecycle faults).
The selected state is now the default launch configuration. See [golden state](golden-state.md).

Both startup targets now share the same baseline, including distributed gRPC,
direct continuation, two Hubs, four matching partitions, 8 workflow and
8 activity slots per processor, and the full observability stack.
Only the number of processor replicas differs (4 or 16).
The previous ups-4 override of 32 workflow / 128 activity slots is removed.

```sh
make ups-4
make obs-test-light OBS_PROCESSOR_COUNT=4
make obs-test OBS_PROCESSOR_COUNT=4
make obs-clean OBS_PROCESSOR_COUNT=4

# Larger baseline
make ups-16

# Explicit SSE control; keep the same settings for obs-* commands.
make ups-4 WFC_HUB_TRANSPORT=sse WFC_HUB_CONNECTIVITY_MODE=owner WFC_HUB_EXPERIMENTAL_DIRECT_CONTINUATION=false
```

OBS_PROCESSOR_COUNT is optional for inspecting the four-worker Compose model
and does not rescale an already running stack during benchmarks. CI checks
both startup sizes without explicit transport flags.

Prerequisites: golden stack prerequisites plus openssl and Python. The launcher
generates disposable 30-day lab certificates under artifacts/connectivity-certs/<project>.
No key is committed or included in CI artifacts. To rotate lab certs, stop the
lab, remove that project's generated certificate directory and restart.

## Transport

Worker has one public HTTPS endpoint (https://worker-lb:443 inside the worker
network, https://localhost:5443 on the lab host), one logical gRPC channel, two
duplex streams, and pooled restricted HTTPS REST for remaining operations.
Both streams attach to one gateway session. L4 HAProxy forwards encrypted TCP
to a Hub on port 5102. Each gateway maintains a cached owner directory and
one reusable private gRPC channel per peer (port 5103, separate mTLS CA).
Admission is local in-process or a batched unary RPC to the actual owner.
No message broker or schema changes. Topology updates contain only opaque
owner identities, epochs, logical sessions and partition IDs, not private URLs.
Peer batches are serialized per logical owner session, parallel across owners.
This favors simple admission ordering; measure queue latency before tuning.
Logical sessions expire without touches and their outstanding admission is
cancelled; committed leases survive. Session recovery never reallocates an
uncertain grant until original owner/SQL fencing proves retirement. Existing
fast-path completion is forwarded to the actual owner, with frozen-result
REST fallback on uncertainty.

## Security boundary

Worker network cannot route to private Hubs or PostgreSQL. OTLP collector is
the explicit telemetry exception. Public port only allows worker methods and
requires mTLS plus a separate worker token. Private matching RPC requires
separate peer mTLS and token. Admin API remains on private port 5100.
The existing owner-directed h2c port 5101 remains available internally for
the A/B control. Lab uses a shared worker identity, shared peer identity and
fixed test tokens, not per-processor scoped authorization. Production requires
unique certs/identity, namespace/resource-level authorization, certificate
rotation and revocation policy, secret management and an HA managed L4 LB.
The lab HAProxy is a single container; do not mistake it for an HA LB deployment.
Public listener is loopback-published in Compose; external production ingress
must use real DNS and PKI. There is no plaintext fallback on public port.

## Evidence

CI runs the golden durable audit, proves 16 active streams per lane and both
local and remote admission, verifies public mTLS and network isolation, and
kills the exact connectivity gateway after a remote committed lease before
delivery. Two additional crash tests reuse direct-continuation scenarios.
Tests require recovery with a newer task epoch, stale heartbeat rejection and
no incomplete/duplicate durable workflow events. Performance is not yet
measured. Owner-directed gRPC and SSE remain explicit comparison controls.

## Lifecycle fault matrix

CI executes six destructive tests against independent golden stacks: Hub crash,
Hub graceful shutdown, processor crash and processor graceful shutdown at the
direct-continuation boundary, plus connectivity gateway crash and graceful
shutdown after a remote owner's admission commits but before task delivery.

Crash uses `docker kill --signal SIGKILL` and requires exit 137 without
graceful cleanup. Graceful uses `docker stop --signal SIGTERM --time 45`
and requires exit 0 (forced termination fails). Zero-grace Docker stop is
not a reliable crash injection: CI 47665191375 exposed a race where the
SIGTERM handler completed before the forced kill. The fault scripts now
record the actual requested signal and scope shutdown witnesses to the
victim's current process incarnation. All recovery assertions remain intact.
The Hub streaming and peer handlers observe ApplicationStopping. Matching
partition release is logged only after the existing SQL release succeeds.
Processor graceful stop cancels cooperative execution and waits for its
connection/execution loops; this is not a promise to finish every activity
before shutdown. The processor's unfinished continuation is recovered by
normal durable lease expiry.

Both modes require survivor-only completion before restarting the victim,
a newer task epoch, stale heartbeat/commit rejection (direct continuation),
and the existing durable history/inbox/task audits. The remote-admission
test validates the actual committed lease while the matching owner remains
alive. Evidence includes stop mode, exit code, shutdown duration, pre/post
lease state, recovery duration and survivor-only cohort summary. No SQL writes,
forced lease expiration or lowered TTL. Preserve CI-only fault hooks and use
dedicated wfc-direct-fault-* / wfc-connectivity-fault-* Compose projects.

To reproduce a Hub graceful shutdown case in a dedicated local lab (bash):
```sh
export OWNER_PROJECT=wfc-direct-fault-local
export OBS_ENV_FILE=scaling/observability/.env
export OWNER_PYTHON=python3
export WFC_HUB_TRANSPORT=grpc WFC_HUB_CONNECTIVITY_MODE=distributed
export WFC_HUB_EXPERIMENTAL_DIRECT_CONTINUATION=true
export WFC_HUB_DIRECT_TEST_FAULT_WINDOW=hub-before-ack
make ups-16
python3 scaling/observability/benchmark/direct_continuation_failover.py \
  --project "$OWNER_PROJECT" --env-file "$OBS_ENV_FILE" \
  --window "$WFC_HUB_DIRECT_TEST_FAULT_WINDOW" --transport grpc \
  --connectivity distributed --stop-mode graceful --output artifacts/lifecycle-local
make obs-clean
```

Use processor-after-ack for worker lifecycle and crash for SIGKILL. Stop and
clean the dedicated lab between scenarios. Existing non-distributed tests
default to crash mode.
