# Processor portability review · 20 December 2026

**The branch supports .NET workflows calling Go activities and a Go sequence calling a .NET activity.** The Go sequence owns its versioned state and resumes from the Hub after a process restart. Workflow processor eligibility is scoped to the exact definition identity.

## Comparison

The reviewed head is `experiment/portable-execution-mixed-go` at `4330bf6b`. Local and remote master both pointed to `8d598239`. The common ancestor is `909e62dc`. [PR 90](https://github.com/thanhhaictld/workflow-core/pull/90) targets the portable execution contracts branch.

| Comparison before local edits | Result | Interpretation |
| --- | --- | --- |
| Branch since the common ancestor | 26 commits, 126 files, +7,260 / −1,570 lines | Includes the gRPC transport stack and documentation |
| Master since the common ancestor | 39 commits | Includes processor placement and failover changes |
| Direct comparison of tips | 162 files, +6,298 / −4,241 lines | Includes changes absent from this branch |
| Three-way merge preview | 14 conflicting paths | One runtime source file plus documentation, publishing and dashboard files |

The review concentrated on registration, dispatch, wire values, lease handling and mixed execution. Counts come from Git diff, rev-list and merge-tree. No merge was performed.

## What crosses the language boundary

| Responsibility | Implementation and limit |
| --- | --- |
| Hub and PostgreSQL | Store registrations, durable tasks, leases, history and timers. Application code stays in processors. |
| .NET processor | Builds the workflow, maps typed properties, dispatches the external step and handles its result or retry. External declarations are excluded from locally executable capabilities. |
| Go worker | Publishes versioned activities and optionally a Go workflow definition over HTTPS. It offers one credit at a time over public mTLS gRPC. Heartbeat and completion recovery use HTTPS. |
| Wire format | Protobuf frames carry JSON. The portable contract describes ordered fields and coarse shapes. It does not encode an executable workflow definition. |

In the mixed sample a seed of 20 becomes 21 in .NET, 42 in Go and 43 in .NET. A workflow retry issues a new dispatch key. A transport retry resends the frozen completion under the same lease. External effects still require idempotency across lease loss.

## Findings by priority

1. **High � Implemented locally � placement and fencing.** Ported master migrations 041�043, candidate and fallback placement checks, topology authorization, and native dispatch placement. The gRPC ingress passes only verified topology to the logical matching owner through the authenticated peer channel. The external declaration filter and portable .NET registration shapes remain in place.
2. **High � Implemented locally � recovery for long work.** The Go worker renews while a handler is running, retries transient heartbeat failures within the current local lease window, and cancels on confirmed lease loss or deadline. The two streams reconnect together. Uncertain grants retain the one credit until durable retirement. Uncertain completion replays the exact frozen request under its original fence. Handler cancellation is cooperative and external effects require idempotency across lease transfers.
3. **High · Fixed locally — wrong value or worker exit.** Go struct decoding accepted differently cased keys and converted absent standalone values to zero. Invalid mixed input types could terminate the process. The handlers now read exact application keys. With a validated dispatch context malformed mixed inputs return a correlated error for workflow policy. Invalid context still stops execution. A permanent input error can still repeat under the sample’s retry policy.
4. **Medium · Fixed locally — mismatched registration shapes.** Binary data was advertised as an array despite base64 serialization. Date-only and time-only values were advertised as objects. JSON trees can contain scalars. Updated the .NET type mapping and added a regression test. Existing immutable registrations affected by a shape change require a new activity version. The mixed sample’s integer, boolean and string contract is unchanged.
5. **Medium · Fixed locally — capability drift.** [registry.go](registry.go) now drives publication, advertisement and dispatch from the same bindings. It rejects duplicate identities before publication and enforces Hub, activity name, version and workflow association at dispatch.
6. **Medium · Open — compatibility.** Existing CLR snapshots require their original reader. Keep existing runs on compatible workers. The branch also adds JSON token conversion in the upstream MemberMapParameter. Check legacy mapping behavior before integration. This follow-up leaves the upstream mapping implementation unchanged and exercised the upstream test suites on installed frameworks.

## Verification

- Local Release solution build succeeded with four warnings and zero errors. All 24 tests in HubRegistrationTests, HubNativeExecutionTests and HubSnapshotContractReuseTests passed with WFC_TEST_PG set to an isolated PostgreSQL 17 container. The container was removed after the run.
- Go build, unit tests, vet and module tidy check passed. The race suite passed in Linux Docker with Go 1.25. Local Git attributes keep the module files and generation script on LF for Windows checkouts.
- All ten reported PR checks passed at the reviewed commit, including the [mixed interoperability job](https://github.com/thanhhaictld/workflow-core/actions/runs/49335895379/job/151817493794). This evidence predates the local edits. The two-Hub mTLS workflow and the full integration suite were not rerun locally.

## P4 sequence

The Go worker uses the existing native runtime and commit operations for
`go-portable-sequence` v1. Each decision derives from the Hub snapshot and inbox.
The Go process can restart while the Hub owns the scheduled timer. After the
wake-up, the workflow dispatches a .NET activity and consumes a Hub event before
its final fenced commit. The [contract](PORTABLE-CONTRACTS.md) specifies the
supported state and effects. Shared IR execution, typed protobuf control, broader
workflow constructs and production authorization remain open.

## Local follow-up evidence

- The two-Hub lab completed 16 standalone Go tasks and both mixed .NET
  workflows. The retry used a new durable dispatch and all three Go
  completions acknowledged an identical replay. The separate .NET workload
  completed all 100 workflows with 100 activity attempts.
- The Go sequence completed at revision 4 after the Go container stopped
  during the timer wait. The Hub fired the timer while Go was down. The
  resumed workflow consumed the .NET activity result and the release event.
  Its final inbox was empty and history recorded steps 0, 1 and 2 once each.
- In the affinity lab, an unverified worker left the constrained task at
  epoch 0. An eligible Go worker acquired epoch 1 and renewed while its
  handler was active. After that worker and the partition's matching Hub
  stopped, an eligible successor on the surviving Hub completed at epoch 2.
  The Hub returned HTTP 409 for the original epoch's heartbeat and completion.
  The Go worker also reattached both streams after the public proxy restarted.
- The Go race tests cover transient heartbeat retry, deadline expiry,
  confirmed cancellation, retirement proof, and frozen completion replay
  with simulated response loss before and after a commit. These response-loss
  cases use a test HTTP server. The PostgreSQL suite exercises real admission
  response loss and fenced commit replay.
- Local evidence is under `artifacts/go-worker/`, including `results.json`,
  `mixed-results.json`, `portable-results.json`, `affinity-results.json`
  and PostgreSQL suite logs. The new CI steps were exercised locally.
- The final Release solution build passed. Go build, race tests, vet, and
  module tidy verification passed.
- The complete PostgreSQL suite ran against disposable PostgreSQL 17
  with WFC_TEST_PG configured. It passed 332 of 334 tests. Both failures
  reproduced separately on the untouched `4330bf6b` source against the same lab
  schema. The multiplexed multiple-grant test returned an empty assignment,
  and the native delayed-dispatch test found the delayed task in its
  pre-deadline candidate read. The two baseline reruns are in
  `postgres-baseline-mux.log` and `postgres-baseline-delayed.log`.
- Upstream unit tests passed on .NET 8 and .NET 10 with 68 cases each.
  The 46 upstream integration cases passed on .NET 10. The .NET 6 unit
  target could not run because its runtime is absent.
