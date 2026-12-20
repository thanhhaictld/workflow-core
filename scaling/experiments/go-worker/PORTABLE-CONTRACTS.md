# Portable execution contracts (P2)

Use a fresh disposable lab database for this experimental format. Existing CLR snapshots require the worker build that wrote them.

- Workflow data is plain JSON; the .NET runtime chooses its local type using the registered hub/definition/version.
- Workflow pointers use explicit persistenceKind (json/control/iterator/schedule) and eventKind (json/activity-reply/activity-result) discriminators. Untyped complex application values are JSON trees, not arbitrary CLR objects.
- Activity inputs are plain top-level JSON with __hubContext reserved for dispatch identity and portable pointer context. __hubValues is removed. Outputs and activityData are plain JSON; result is a portable execution-result object (e.g. {"proceed":true}). A local typed property is bound using the registration, not a wire type name.
- Primitive event and activity mapping use the local declared output type. Use explicit JSON or declared typed mappings for complex values. Untyped integers use the smallest applicable representation among int32, int64 and arbitrary-precision integers. Untyped fractions use binary64. Use explicit domain types or strings when fractional precision matters.
- Application JSON keys remain case-sensitive and retain their spelling. Date-like strings stay strings in untyped slots. The .NET and Go tests share examples under `testdata/`.
- No assembly name, CLR full name or module version ID is published by the new definition/activity metadata.
- This is a first portable JSON contract, not a full portable definition interpreter or final typed protobuf protocol. Activity registrations currently describe coarse JSON types, not full JSON Schema. The Go sequence and lease recovery are described below. Cross-runtime conformance and performance tests remain later phases.

## External activities

A .NET processor declares a typed workflow step with `AddExternalActivity<TStep>`.
The processor publishes the contract and uses the step properties for input and
output mappings. Only a worker with an implementation advertises the activity's
capability. The Go lab offers `go-experiment/workflow-double` version 1 when
`WFC_GO_MIXED_WORKFLOW=true`.

The identity is `hubId`, `activityType` and `version`. Registrations with
`portableContractVersion: 1` bind that identity to the partition count and
ordered named input and output fields. Identical publications are repeatable.
Changing a field or partition count requires a new activity version. Field types
describe JSON shapes. Local properties supply more specific types.

```json
{
  "portableContractVersion": 1,
  "inputs": [
    {"name": "value", "type": "integer"},
    {"name": "failFirst", "type": "boolean"}
  ],
  "outputs": [
    {"name": "doubled", "type": "integer"},
    {"name": "runtime", "type": "string"}
  ]
}
```

The Hub dispatches the named inputs with a reserved `__hubContext` object.
It provides the dispatch key, workflow ID, definition ID and version, and a
portable pointer with `retryCount`. The first workflow attempt has retry count
zero. A workflow retry creates a new dispatch key. A transport retry uses the
same task ID, owner, epoch and frozen reply.

```json
{
  "dispatchKey": "pointer-id:dispatch-id",
  "outputs": {"doubled": 42, "runtime": "go"},
  "result": {"proceed": true},
  "error": null
}
```

For a business failure, return the same dispatch key, a nonempty error message,
and null outputs and result. The .NET workflow applies its configured step error
policy. The durable retry follows normal Hub scheduling. This contract permits
one successful continuation. The workflow processor retains control over waits,
timers, and pointer state.

## Go sequence runtime v1

`go-experiment/go-portable-sequence` version 1 opts into the Go processor with
`WFC_GO_PORTABLE_WORKFLOW=true`. The definition is registered as a native Hub
workflow with the metadata marker `runtimeKind: "go-sequence/v1"`. Matching
uses the exact Hub, definition, and version capability. Deploy a new
definition version when changing the workflow or the meaning of its state.

The input is an exact-key JSON object with an integer `value` in
`[-2^60, 2^60)` and an integer `waitSeconds` from 1 through 300. The snapshot
contains `format`, `step`, UTC timestamps `wakeAt` and `eventAsOf`, and
application `data`. It is encoded independently of CLR types.

| Step | Decision and durable effects |
| --- | --- |
| 0 | Persist the delay deadline. When the Hub wakes the workflow at or after that deadline, dispatch `dotnet-increment` v1 with pointer `increment` and dispatch key `increment:1`. |
| 1 | Consume the correlated activity inbox entry. On success store its integer `value` and `runtime: "dotnet"`, then subscribe to the `release` event keyed by workflow ID. On an activity business error, record step failure and terminate. |
| 2 | Consume the matching event inbox entry and store its JSON payload as `data.release`. Commit `Complete` with step 3 in the snapshot. |

The normal path commits at revisions 1 (timer), 2 (dispatch), 3 (event
subscription), and 4 (complete). The Hub advances revisions atomically with
consumed inbox IDs, history, and effects. A transport retry replays the exact
commit for the same task ID, epoch, lease owner, and expected revision.
Suspension and termination use the Hub's native workflow status endpoints.

The public worker gRPC service verifies optional processor topology credentials
on the control stream. Hub peers propagate the verified topology to the
matching owner over the existing peer transport. Set `WFC_PROCESSOR_REGION`
and `WFC_PROCESSOR_TOPOLOGY_KEY` to advertise region affinity, plus node, zone
or labels when required by the configured topology. Go labels use the JSON
object in `WFC_PROCESSOR_LABELS`. The Hub's lab rollout switches control policy
admission. Work can move to another eligible processor when its lease expires.
External effects are at least once across actual lease changes.

The versioned Go definition exercises the shared native runtime, activity JSON
and effect contracts. A shared definition interpreter, typed protobuf control
messages, broader workflow constructs, and cross-runtime workflow takeover
remain open.
