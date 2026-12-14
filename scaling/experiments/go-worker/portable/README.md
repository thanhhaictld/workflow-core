# Portable workflow runtime

The portable runtime runs versioned JSON definitions with deterministic data
bindings. A definition is identified by its Hub, definition ID, and version.
Version 1 reserves definition IDs prefixed with `portable-`. A worker advertises
only the exact identities it can run. Current .NET code-defined workflows keep
their existing identities and capabilities.

## Definition and state

A definition has `formatVersion: 1`, an ID, a version, and an ordered `steps`
array. The runtime supports activities, timers, external events, and boolean
branches. A step's index is its durable ID and remains stable within a
definition version.

- An activity names a registered activity and version in the same Hub. An
  input binding maps a declared activity field to a workflow data key. An
  output binding maps an activity output to a workflow data key.
- A timer specifies a positive delay in milliseconds. The first decision
  stores an absolute UTC deadline. A resumed decision retains that deadline.
- An event specifies a name, correlation key, and destination data key. The
  decision subscribes using the stable step identity. It copies the JSON
  payload to the destination key when the Hub delivers the matching event.
- A branch specifies a data `key` and the step indexes `ifTrue` and `ifFalse`.
  Both targets must follow the branch. An index equal to the step count
  completes the workflow. The branch commits the chosen index with no
  external effects. Missing values, null, strings, and numbers fail the
  workflow because the field must contain a JSON boolean.

The definition and activity contracts remain immutable for an advertised
version. Unsupported versions, step kinds, or contract mismatches fail
validation before a worker advertises the definition. The runtime has no
expression evaluator in the initial slice.

A snapshot stores its format, step index, current wait state, durable activity
dispatch identity or timer deadline, and an application data object. JSON
keys are case-sensitive. Raw JSON values retain nulls and exact integers.
An absent required input or output is an error. Runtime state uses typed fields.

## Durable decisions

A processor reads the Hub's persisted snapshot and inbox with the lease epoch
and workflow revision. Its decision names the inbox entries it consumed and the
activities, subscriptions, timer changes and history to commit. Initialization,
waiting and completion are persisted as fenced Hub commits. A commit applies
only for the live owner and epoch and the expected revision. Replaying an
accepted commit uses the original acknowledgement.

Each activity dispatch has a stable ID derived from the workflow and step
identity. Losing a transport acknowledgement preserves that ID. A future
workflow-level retry creates a new dispatch identity with a higher logical
attempt. A completed task can be acknowledged more than once for the same
owner, epoch, and result. External effects remain at least once across lease loss.

Forward branches retain stable activity IDs across retries of a decision.
Loops, parallel joins, workflow-level retries, cancellation, and compensation
need transition semantics and cross-runtime vectors.

## Implementation status

The Go and .NET decisions share fixtures for initialization, activity output,
timer resume, external event delivery, and both branch paths. The Go worker uses v2 gRPC
to register capabilities, receive leases, read runtime state, and commit a
fenced decision. Set `WFC_GO_PORTABLE_WORKFLOW=true` to publish and offer the
`portable-double` workflow and its activity capability. The smoke exercises
the activity, a durable timer, and event delivery after a worker restart.

[`worker_v2.proto`](../../../src/WorkflowCore.Hub.Grpc/worker_v2.proto) defines
typed control and execution messages. Both toolchains generate its bindings.
The public v2 endpoint uses the same mTLS listener and fencing logic as v1.
The smoke replays the typed commits through REST and verifies their durable
acknowledgements. The .NET sample can run the same definition over its v1
connection with `WFC_DOTNET_PORTABLE_WORKFLOW=true`. Both workers publish the
same embedded definition and can resume a waiting snapshot from the other
runtime. Direct continuation over v2 remains pending.
