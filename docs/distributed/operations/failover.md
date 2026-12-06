# Durability and lifecycle failover

[Latest verified runtime CI](https://github.com/thanhhaictld/workflow-core/actions/runs/47668157066) (9/9 jobs passed), including the [corrected direct-SIGKILL suite](https://github.com/thanhhaictld/workflow-core/actions/runs/47667045451).

The matrix validates the 4- and 16-processor isolated runtime configurations, plus six destructive scenarios on independent 16-processor stacks. All tests exercise real containers, natural durable lease recovery and PostgreSQL audits.

| Scenario | Fault window | Expected recovery |
| --- | --- | --- |
| Hub crash | After direct completion commits, before ACK | Surviving owner, same continuation at newer epoch |
| Hub graceful stop | Same window, SIGTERM | Release ownership, reconcile durable continuation |
| Worker crash | After direct ACK, before execution | Same leased task reclaimed after expiry |
| Worker graceful stop | Same window, SIGTERM | Cooperative cancellation and fenced recovery |
| Gateway crash | Remote admission committed, before delivery | Undelivered lease recovered while remote owner survives |
| Gateway graceful stop | Same remote admission window | Clean session stop; recover committed lease |

Abrupt tests use `docker kill --signal SIGKILL` and require exit 137 without graceful cleanup. Graceful tests use `docker stop --signal SIGTERM --time 45`, exit 0 and shutdown evidence. Zero-grace Docker stop was replaced because SIGTERM could race the forced kill.

## Correctness gates

The victim stays stopped until the cohort completes on survivors. Recovered task epochs must increase; stale heartbeat and (in direct tests) stale commit must be rejected. Previously committed activity results are preserved, duplicate durable result/completion events are rejected, and no active tasks or unconsumed activity inbox records remain at the end. The tests do not force lease expiry via SQL.

Graceful shutdown releases matching ownership quickly but does not necessarily release outstanding task leases. Cooperative cancellation is not a full activity drain or an immediate task handoff. Historical observed recovery was about 51–68 seconds including lease expiry; those older measurements used zero-grace stop for crash injection and are not a strict SIGKILL latency SLO. Check the current CI artifacts for exact timings.

## Reproduce a dedicated lifecycle scenario

Do not run destructive tests against your ordinary lab or production. Stop any existing stack using the same ports. The script requires an explicitly named dedicated project, two Hubs and 16 processors. Bash example:

```bash
export OWNER_PROJECT=wfc-direct-fault-local
export OBS_ENV_FILE=scaling/observability/.env
export OWNER_PYTHON=python3
export WFC_HUB_DIRECT_TEST_FAULT_WINDOW=hub-before-ack
make obs-setup
make ups-16
python3 scaling/observability/benchmark/direct_continuation_failover.py \
  --project "$OWNER_PROJECT" --env-file "$OBS_ENV_FILE" \
  --window "$WFC_HUB_DIRECT_TEST_FAULT_WINDOW" \
  --transport grpc --connectivity distributed --stop-mode graceful \
  --output artifacts/lifecycle-local
# Deliberately delete this dedicated test lab only:
make obs-clean
unset WFC_HUB_DIRECT_TEST_FAULT_WINDOW OWNER_PROJECT
```

Change window to `processor-after-ack` for a worker test, or stop mode to `crash` for true SIGKILL. Recreate the dedicated stack for each scenario. The remote-admission cases use [connectivity_admission_failover.py](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/scaling/observability/benchmark/connectivity_admission_failover.py) with a `wfc-connectivity-fault-*` project and `WFC_HUB_CONNECTIVITY_TEST_FAULT_WINDOW=remote-after-admit`. The [CI matrix](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/.github/workflows/distributed-connectivity-experiment.yml) is the authoritative reproduction recipe.

## Remaining production validation

Database HA/failover, HA ingress, sustained-load faults, network partitions and independent external side-effect idempotency require separate tests. Passing these six lifecycle scenarios does not establish exactly-once external effects.
