# Cross-language distributed workflow runtime — agent handoff

**Status as of 2026-12-14 (Vietnam time).** This is the source-of-truth handoff for continuing the experiment. Refresh branch heads, PRs and Actions results before editing; do not assume historical CI is current. The user requested an implementation, not just a design, and explicitly authorized breaking changes because this runtime has never reached production.

## 1. Objective and constraints

Evolve the existing distributed .NET Workflow Core / PostgreSQL runtime into a language-agnostic workflow platform. A Go worker must be able to execute activities in .NET workflows; ultimately Go must also be able to execute portable workflow definitions. The Hub remains responsible for durable state, scheduling, matching, leases, fencing, retries, timers and recovery; application code executes in language-specific processors. The Hub must not load application types or assemblies. Workers must not need PostgreSQL credentials or private Hub connectivity.

Owner's explicit decision: **no backward data compatibility requirement**. Remove the CLR-specific distributed serialization contract instead of wrapping it in a compatibility adapter. Breaking APIs and schema changes are acceptable in this pre-production experiment; reset only disposable lab databases. Do not maintain duplicate snapshot formats or fallback decoders solely for legacy data. This is not authorization to destroy unrelated data, remove security controls, or change production resources.

Preserve durability guarantees, tenant boundaries, task ordering/concurrency policies, affinity, matching ownership, gRPC network isolation and fast-path throughput. Do not promise exactly-once external side effects; activity execution is at-least-once across lease loss and requires idempotency.

## 2. Repository and PR stack

Repository: [thanhhaictld/workflow-core](https://github.com/thanhhaictld/workflow-core).

| Layer | Branch | Last observed implementation head | PR/status |
|---|---|---|---|
| Mainline | master | 8d598239d9503d0694f53c46e6a71776c3038812 | untouched by these PRs |
| gRPC golden experimental base | experiment/distributed-connectivity | 3ae070aed841497ba4d5ced7df25b37184e0293c | existing baseline |
| P0/P1 | experiment/go-remote-worker | 71334ec62f08605ad84ff20d47ed7a9a78f063f3 | [#88](https://github.com/thanhhaictld/workflow-core/pull/88), open draft |
| P2 | experiment/portable-execution-contracts | e39f2c270049b33a8f2fdde4eec42951ca98210a | [#89](https://github.com/thanhhaictld/workflow-core/pull/89), open draft, CI red |

PR #88 targets the gRPC experimental base; PR #89 targets #88's branch. The P2 head above is the code commit before this handoff documentation commit. Continue P2 fixes directly on #89's head. Create P3 and subsequent phases as stacked draft PRs targeting their immediate predecessor. Do not merge or retarget the stack without owner review. Reconcile with current master before a final integration PR: the gRPC base diverged from master (previous comparison 19 ahead / 39 behind); master used SSE/REST and lacked worker.proto, despite documentation describing the experimental golden gRPC path. Do not silently lose newer master changes (affinity, heartbeat resilience, tenant isolation). Check latest comparisons rather than assuming historical counts.

Separate AOT experiment PR #70 is not part of this stack. Avoid interfering with it.

## 3. Architecture and code map

Existing gRPC transport: `scaling/protocol/worker.proto`. Package workflow.worker.v1, WorkerTransport.Control and WorkerTransport.Execution are bidirectional streams. MatchingPeer.Invoke is an internal Hub-to-Hub RPC, not a public worker API. Current Frame is an envelope: kind, correlation, resource_id, bytes payload (JSON), status. It is not yet a fully typed portable protocol.

Public worker endpoint is mTLS + worker bearer token (lab only), with separate admin and peer credentials/listeners; L4 TLS passthrough. A worker's control and execution streams attach to the same in-memory Hub session over one channel. The worker connects via public endpoint, not private owner URLs. REST endpoints remain for registration, heartbeat, retirement/failure and recovery. A single global gateway is not the owner of durable state.

Important files:
- `scaling/src/WorkflowCore.Hub.Gateway/HubGrpcWorkerService.cs`: public stream handshake and execution operations.
- `scaling/src/WorkflowCore.Hub.Gateway/HubConnectivityRouter.cs`: logical peer sessions, topology, credit admission, local/remote routing.
- `scaling/src/WorkflowCore.Hub/HubPushContracts.cs`: capabilities, session, grants, recovery, direct continuation.
- `scaling/src/WorkflowCore.Hub/HubTaskStore.cs`: durable leases, epochs, heartbeat, completion/failure, idempotent receipt.
- `scaling/src/WorkflowCore.Hub/HubNativeContracts.cs`: native runtime snapshot/inbox and atomic commit (expected revision, task/epoch/owner, subscriptions, activities, history, timer, active/obsolete dispatches).
- `scaling/src/WorkflowCore.Hub/HubNativeWorkflowStore.cs`: transactional state/effects/inbox completion; activity completion does not advance workflow snapshot revision.
- `scaling/sdk/dotnet/src/WorkflowCore.RemoteExecution/HubNativeExecutor.cs`: .NET executor, activity middleware, routed result handling.
- `scaling/sdk/dotnet/src/WorkflowCore.RemoteExecution/HubSnapshotCodec.cs`: portable codec in P2.
- `scaling/sdk/dotnet/src/WorkflowCore.RemoteExecution/HubWorkflowRegistration.cs`: local workflow/activity catalog, registration metadata and input/output mapping.
- `scaling/sdk/dotnet/src/WorkflowCore.RemoteExecution/HubWorkflowClient.cs`: start/event payloads.
- `scaling/sdk/dotnet/src/WorkflowCore.RemoteExecution/HubPushProcessor.cs` and HubGrpcSession.cs: existing .NET worker behavior (verify exact locations).
- `src/WorkflowCore/Models/MemberMapParameter.cs`: P2 maps untyped JSON trees to locally declared output types.
- `scaling/src/WorkflowCore.Hub/HubRemoteWorkflowStore.cs`: older sequential JSON workflow contract (ScheduleActivity/ScheduleTimer/CompleteWorkflow). Useful reference, not the full native engine; do not mistake it for full workflow portability.
- `scaling/observability/golden.mk`, `scripts/owner-recovery.ps1`, `Makefile`: golden compose profile; `make ups-4`, `make ups-16`, `make obs-test-light`, `make obs-clean`.
- `scaling/sdk/go/`: P1 Go worker, generator, unit tests, verify.py, README and P2 PORTABLE-CONTRACTS.md.
- `scaling/tests/WorkflowCore.Scaling.PostgreSQL.Tests/`: native semantics, routed activities, transport retries, state/lease recovery, snapshot contract tests.

Protocol essentials: register-distributed -> ready (owner session); execution attach -> ready; control receives topology and sends distributed-grants; assignment returns a session/grant and leased tasks. One-shot credits must remain reserved until retirement/completion/recovery. Lease owner is push:{logical session GUID without hyphens}:{grant sequence}, not the physical gateway session or worker ID. All mutable operations are fenced by task ID, owner and epoch; workflow commits also require expected revision. Do not re-run an activity merely because its completion ACK is lost; retry the frozen result. On uncertain admission reconcile the exact grant before restoring capacity. A Go activity-only worker cannot reserve a local .NET workflow slot for direct continuation; normal durable wake-up is correct.

## 4. Completed work and evidence

### P0/P1 — validated Go standalone activity worker

PR #88 adds seven files under the experiment and one Actions workflow (seven files total). No existing Hub code or database schema was changed. Go 1.23 generates stubs from the existing proto, uses mTLS, a single activity credit, a simple double activity, a one-time REST heartbeat and gRPC complete. On uncertain admission it fails closed; on uncertain completion it attempts a frozen-result REST retry and retires the session. It is a feasibility probe, not a general SDK or resilient worker. It does not execute .NET-defined workflow activities or Go-defined workflows.

[Go interoperability CI run 49116352827](https://github.com/thanhhaictld/workflow-core/actions/runs/49116352827): success on P1 code head. All steps passed, including generation, Go race tests, golden deployment with four .NET processors, 16 standalone Go tasks with correct durable results and one attempt each, and the existing .NET light workload. This is proof of connectivity and standalone execution, not proof of mixed-language workflow or fault recovery.

[Other P1 runtime CI 49116365645](https://github.com/thanhhaictld/workflow-core/actions/runs/49116365645): 294/295 tests; one obsolete golden Makefile assertion; legacy and candidate 1,000-workflow jobs passed. P2 updated the test to inspect golden.mk.

### P2 — code committed, not validated end-to-end

PR #89 implementation commit changes nine files. Replaces the distributed Newtonsoft CLR binder (TypeNameHandling.Auto, clrType/clrAssembly, boxed $hubValueFormat) with TypeNameHandling.None, metadata ignored, portable camel-case JSON. Workflow data rehydrates from the locally registered hub/definition/version. Pointer persistenceKind is json/control/iterator/schedule; eventKind is json/activity-reply/activity-result. Application object slots normalize primitives and use JSON trees (JObject/JArray) for complex values. No wire type name can choose the local CLR type. Activity inputs are top-level JSON plus reserved __hubContext; __hubValues removed. Outputs/activityData are plain JSON, execution result remains a JSON object such as {"proceed":true}. Registration removes CLR full names/assembly MVIDs and publishes coarse JSON types. Local mapping converts JSON trees using the declared target type. Explicit schemas and fully typed Protobuf messages are still outstanding.

Breaking behavior: arbitrary object casts and custom persistence CLR objects no longer roundtrip unchanged. Numeric normalization (int32/int64/double), enum/date handling, large values, dictionary keys, reserved fields, custom state, event and context data need deliberate portable semantics and conformance tests. Do not claim these are fully solved. The codec's CLR-side types are internal implementation details; the wire format is not yet a finalized language-neutral specification. Review any global impact of MemberMapParameter change on upstream non-distributed workflows.

### P2 CI evidence (all on e39f2c270...)

| Run | Conclusion |
|---|---|
| [Distributed PostgreSQL Runtime 49118271284](https://github.com/thanhhaictld/workflow-core/actions/runs/49118271284) | FAIL: 294/295 tests; both 1,000-workflow jobs fail verification |
| [SSE Task Push E2E 49118271206](https://github.com/thanhhaictld/workflow-core/actions/runs/49118271206) | FAIL: same transport test |
| [Candidate Matching + SSE Failover 49118271278](https://github.com/thanhhaictld/workflow-core/actions/runs/49118271278) | PASS |
| [Candidate + SSE Observability 49118271216](https://github.com/thanhhaictld/workflow-core/actions/runs/49118271216) | PASS |

Bootstrap, monitor build and Windows validation jobs passed. Native combined-host crash recovery was not validated by the failed test job. The P1 Go workflow push trigger only lists experiment/go-remote-worker, so no Go interoperability run on P2 yet. No valid post-P2 throughput measurement.

## 5. Immediate next actions — fix #89 before proceeding

- [x] **P2.1 transport test:** The portable reply assertions cover capability identity, dispatch identity and the execution result. All five completion calls carry identical JSON. The body runs once and the original registration, admission and failure assertions remain. The focused suite passed locally.
- [x] **P2.2 benchmark consumer:** The verifier reads the portable snapshot fields and checks the version, final state, output and step order. The 1,000-workflow acceptance runs are tracked under P2.4.
- [x] Audit the old wire consumers. Migrated the transport fixtures, PowerShell recovery check, k6 scripts and Python recovery analyzers. The monitor carries the snapshot as opaque JSON.
- [x] **P2.3 CI and fixtures:** Enabled the Go workflow for the portable branch and stacked PRs. Pinned dependencies and added a fixture read by both runtimes. Focused .NET tests and Go race tests passed locally. Full golden and CI verification remain under P2.4.
- [ ] **P2.4 gate:** all required CI green including 295+ tests, SSE E2E, candidate failover, combined-host recovery, both 1,000-workflow benchmarks and actual golden gRPC interoperability. Inspect artifacts and exact commit SHA, compare against matched pre-change baseline. If CI fails, diagnose, fix, rerun; record results and limitations here. Keep #89 draft until review.

### P2 follow-up from PR head `aea7a755`

- The transport fixture uses plain JSON and compares the exact completion body across five attempts. The load verifier, crash-recovery smoke, k6 workloads and recovery analyzers read camel-case `snapshot.data`.
- Go interoperability CI runs on P2 pushes and stacked PRs targeting the portable branches. The Go dependencies are pinned with `go.sum`. The shared fixture covers exact large integers, case-sensitive keys, inert metadata, date-like strings and a Go activity result.
- Local Release build, all 296 PostgreSQL tests on a freshly migrated database, 68 upstream unit tests, 46 upstream integration tests, Go race tests, and the forced Hub and Provisioner restart smoke passed. An earlier PostgreSQL run had 12 disk-space failures. The Go worker completed 16 standalone activities through one Hub's public mTLS gRPC listener, each with one durable attempt. The two-Hub Compose lab ran out of disk space at container creation. P2.4 requires separate verification of the full golden topology and CI.
- Both local 1,000-workflow jobs accepted all starts and reached the 360-second CI timeout. The legacy job had 0 completions and the candidate job had 28 at the final sample. Resuming the candidate workload from its durable database verified 1,000 completions, zero failures, ten sampled histories and 4,000 expected activities. A 12-workflow legacy run passed the updated verifier, including ten sampled histories and 48 expected activities. Controlled benchmark evidence remains pending.

### P2 GitHub Actions follow-up

- At `db0be4f8`, [Distributed runtime](https://github.com/thanhhaictld/workflow-core/actions/runs/49331736595) passed all 296 PostgreSQL tests and both 1,000-workflow jobs. [Go interoperability](https://github.com/thanhhaictld/workflow-core/actions/runs/49331712370), [SSE end-to-end](https://github.com/thanhhaictld/workflow-core/actions/runs/49331736379), and [candidate observability](https://github.com/thanhhaictld/workflow-core/actions/runs/49331736302) passed.
- The separate crash-recovery smoke received HTTP 401 when opening the SSE-mode Hub on port 5102. The gateway now selects the worker token on port 5102 only in distributed mode. The same managed-host smoke command passed locally on port 5102 after the fix. Fresh GitHub Actions verification is pending.

## 6. Remaining implementation plan

Each phase should have its own stacked PR, concise design decisions, tests and CI evidence. Do not begin expensive downstream engine work before P2 is green. The following are proposed implementation details, not completed changes.

### P3 — mixed .NET and Go workflow (real end-to-end)
- [x] Define version 1 of the portable activity contract. Versioned registrations reject changes to the input/output shape or partition count for the same identity.
- [x] Separate external step declarations from local activity execution and advertised worker capabilities. The .NET processor publishes the declaration and applies the mapped outputs.
- [x] Extend the Go lab worker to execute workflow-associated activities and return portable results while preserving dispatch identity.
- [x] Real CI against PostgreSQL + golden gRPC Hub + separate .NET and Go workers: .NET step -> Go step -> .NET step consumes Go output -> complete; assert only Go executed the remote capability, exact final data, durable history and empty inbox. Validate error/retry and duplicate result behavior. Include a Go-only worker with no private DB/network access. Keep standalone P1 regression.

The local one-Hub mTLS gRPC smoke passed both mixed workflows. A configured failed
Go attempt triggered a distinct durable dispatch. All three dispatches completed
once and acknowledged an identical replay. The verifier checked the final state,
ordered history, activity identity, attempt counts and empty inbox. The 16
standalone activity regression, Go race tests and 14 focused PostgreSQL tests
passed. The GitHub Actions job also exercises a Go container attached only to
the worker network of the two-Hub lab.

### P4 — portable protocol and Go-native workflow runtime
- [ ] Freeze a versioned language-neutral definition/state/effects specification before implementing a second interpreter. Arbitrary C# fluent expressions, delegates and inline steps cannot be translated automatically. Decide between a portable declarative DSL/IR with standardized expressions or language-specific registered code definitions with a distinct runtime kind. For true interchangeable workflow execution, implement the common IR in both runtimes. Keep native runtime-kind capability matching separate until conformance proves compatibility.
- [ ] Specify deterministic step IDs, statuses, branching, joins, retry, timers, external events, cancellation, compensation, state/data/persistence, error representation, numeric/date semantics, schema IDs and revision rules. Distinguish application JSON from runtime-owned state.
- [ ] Replace generic JSON Frame envelopes with typed Protobuf transport messages for handshake, capability, topology, grants, leases, heartbeat, completion/failure, runtime/commit and retirement. JSON remains application data; use explicit message/oneof fields for control. Generate .NET and Go bindings from one schema, pin tooling. Break old protocol if useful; coordinate all workers and tests in disposable environments.
- [ ] Implement Go workflow executor reading runtime/inbox, producing atomic snapshot/effects commit with expected revision and fencing; first sequential/activity/timer/event, then branch/parallel/saga. No direct DB or local-only durable state. Define runtime/definition compatibility in registration and scheduler. Preserve durable wake-ups and direct continuation only where compatible slots are reserved.
- [x] Sequential acceptance: a Go-defined workflow completes through the Hub with a .NET activity, a persisted timer across process restart, and a durable event subscription. Matching pins the Go definition identity.

### P5 — cross-language conformance
- [ ] Publish canonical JSON/proto fixtures and shared state-transition vectors for .NET/Go. Check semantic equality rather than incidental JSON key order. Verify null/missing distinction, numbers/precision, enums, ISO dates/time zones, opaque user fields, untrusted metadata, schema mismatches and runtime routing.
- [ ] Verify equal effects and final state for supported IR in both engines, including parallel joins, loops, external events, retries, timers, cancellation and saga compensation. Compare observed history/attempts, not random GUIDs or wall-clock timestamps.
- [ ] Test mixed worker versions/definition contracts; reject unsupported protocol/runtime rather than silently misroute. If cross-runtime takeover is not supported for a definition, explicitly reject it.

### P6 — recovery, scaling and security
- [x] Importable Go worker SDK with activity and native workflow registries, cooperative cancellation, and continuous heartbeat. See the [SDK README](README.md) for embedding and building the demo.
- [ ] Expand activity and workflow concurrency beyond the current shared single credit.
- [x] The single-credit Go worker reconnects both streams together, checks exact grant retirement, and replays frozen fenced requests on a lost reply. Expanded concurrency, direct continuation and production operations remain open.
- [ ] Exercise hub crash/graceful shutdown, worker crash/graceful shutdown, remote-admission lost response, completion lost response, lease expiry/renewal, duplicate/stale completion, owner takeover, partition routing and concurrency/affinity. Use real DB fault windows and existing connectivity/failover harnesses where suitable. Ensure direct continuation fallback correct.
- [ ] Integrate authorization with existing OAuth2/OIDC provider (owner prefers existing solution), mTLS if applicable; scope worker capabilities and workflow/tenant access by authenticated identity, not self-asserted hubId. Validate tenant isolation, revocation, token rotation, no admin/private peer access, limits on payload/snapshot size and safe telemetry. Lab shared bearer token/certs are not production security.

### P7 — performance and integration
- [ ] Run matched baseline vs portable protocol/codec using the same machine/runner, PostgreSQL, partitions, processor counts, activity count and workload. Record workflow/s, activity/s, p50/p95/p99, backlog, claim/commit latency, CPU/RSS, DB connections/waits, lease retries and errors. Use multiple runs, warmup and 4/16 processor scale tests; include 1k/16k/20k workload where practical. Historical ~125 workflows/s fast-path observation is context, not a controlled comparison.
- [ ] Benchmark .NET-only vs mixed vs Go-only where equivalent, isolate serialization/protocol overhead, document regressions and optimization tradeoffs. Agree acceptable threshold with owner; no fabricated benchmark target or results.
- [ ] Reconcile the diverged golden experiment with latest master via a reviewed integration PR. Preserve affinity, tenant isolation, AOT-related constraints if applicable, heartbeat resilience, fast path, ordering and existing tests. Update GitHub Pages developer guide, architecture, portable contract/spec, local Compose and CI docs. Keep stack reviewable; owner decides merge order/approval.

## 7. How to resume

Start by reading PR #89 and this file, then check current branch heads/statuses/Actions. Checkout experiment/portable-execution-contracts (not master). Make the P2.1/P2.2 fixes, enable P2 Go CI and run relevant suites before P3. Use a clean disposable Compose project / test DB due to breaking data format. Existing lab commands: make ups-4; make obs-test-light; make obs-clean. Set explicit unique OWNER_PROJECT, OBS_ENV_FILE=scaling/observability/.env.example and OWNER_RESULTS for CI or isolated local work; inspect Makefile and golden.mk for actual overrides. For Go builds follow generate.sh and CI workflow, which installs protoc/plugins, runs go mod tidy, go test -race ./... and builds. Do not commit generated lab certs, tokens or sensitive artifacts.

For every phase report: branch/PR and commit SHA; files changed; tests actually executed; CI run URLs and conclusions; measured evidence; open issues and next action. Update this progress checklist, preserve history and do not mark a phase done merely because code is committed. If tool access prevents a test or action, say so. Do not merge, reset shared databases, or change unrelated branches without approval.

**20 December update.** [PR 90 interoperability](https://github.com/thanhhaictld/workflow-core/actions/runs/49335895379/job/151817493794) passed at 4330bf6b. See the [review](REVIEW.md) for local changes after that run, merge conflicts and remaining verification. This supersedes the earlier P2 and P3 resume instructions.

## 20 December implementation follow-up

The working branch is `experiment/portable-execution-mixed-go` at `4330bf6b` with
local changes. The affinity port uses the runtime, migrations and tests from
master `8d598239`. gRPC control verifies topology at ingress and forwards the
verified session topology through the existing peer channel. Schema deployment
paths install migrations 041�043 in order.

The Go processor now renews work through HTTPS, handles transient renewal errors
within its current deadline, and cancels the handler context on lease loss.
It reconnects both streams and waits for exact grant retirement before issuing
new credit after an uncertain delivery. It replays a frozen completion or
native commit over HTTPS when the gRPC response is uncertain.

The P4 slice uses an explicit Go definition and snapshot format with the existing
generic native runtime/commit transport. `verify_portable.py` stops Go after the
timer is durable, waits for the Hub to fire it, restarts Go, and verifies the .NET
activity, release event, final revision 4, history, and empty inbox.
`verify_affinity.py` checks an ineligible worker, live renewal, matching-owner
failure and stale mutations in a disposable lab. The result files and current
suite outcomes are listed in the [review](REVIEW.md).

Shared IR, interchangeable Go/.NET workflow execution, typed protobuf control
messages, wider workflow semantics, and the production authorization and
performance gates remain open. The Go worker uses cooperative cancellation and
retains one credit. External activities require idempotency across lease loss.
