# Direct continuation — the fast path

[![Fast-path waterfall: matching, activity completion, direct continuation and fallback](../../assets/architecture/fast-path-waterfall.png)](../../assets/architecture/fast-path-waterfall.png)

## What changes?

In the ordinary activity-completion path, the Hub persists the activity result and inbox, makes a native workflow task ready, then waits for another matching/claim/delivery cycle. Direct continuation removes that extra cycle when a suitable processor workflow slot is already reserved.

| Ordinary path | Direct continuation |
| --- | --- |
| Commit activity result and ordinary wake | Commit result, inbox and newly leased next task together |
| Match another free workflow credit | Validate existing reserved workflow capacity |
| Claim ready task | Return the committed lease in completion ACK |
| Deliver via control RPC | Deliver via execution RPC ACK |
| Execute next workflow turn | Execute next workflow turn |

The same native workflow executor and fenced snapshot commit are used in both cases. This is not a bypass of PostgreSQL or a promise that all workflow turns can be fused.

## Eligibility and ownership

The processor reserves a workflow slot before offering a continuation in a frozen activity-result request. The Hub validates the active activity grant/session, matching-owner epoch, capability and native definition/version; the database checks durable task eligibility. A new continuation lease is inserted only if there is no conflicting active native task. A remote owner receives the completion through shared private peer gRPC. If direct admission is not available or the workflow cannot resume, the ordinary durable wake path remains.

The reservation ID becomes the continuation task identity; the lease owner uses the direct reservation identity. Concurrent activity results must not create multiple active native workflow turns.

## Lost ACK and recovery

A successful database commit can precede a lost completion ACK. Do not re-execute the activity body merely because delivery failed. Retry the exact frozen result through the existing fenced REST fallback or prove retirement. An uncertain slot remains reserved until the activity/continuation lease state proves it safe to release. If a leased continuation was never executed, natural lease expiry permits the same task to be recovered at a higher epoch. Stale heartbeat/commit requests are rejected.

## Configuration and evidence

`WFC_HUB_EXPERIMENTAL_DIRECT_CONTINUATION=true` is a golden default despite the historical flag name. `WFC_HUB_COMPLETION_FAST_PATH_ENABLED` is a separate pre-existing completion optimization; do not confuse it with direct continuation.

Observe direct offers/outcomes, received direct grants, REST fallback and workflow latency. Compare against the same workload with the direct continuation flag false; see [batching tutorial](../tutorials/day-2-batching.md). Correctness and fault-window tests have passed; the full 16k comparative performance claim remains unmeasured in the golden evidence.

[Original implementation report](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/scaling/docs/native-direct-continuation-experiment.md) · [Connectivity](connectivity.md)
