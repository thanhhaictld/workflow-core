# Workflow definitions and runtime compatibility

The Hub-native .NET processor registers code-first workflow definitions and typed activities in the processor process. The Hub stores opaque snapshots and routes durable work; it does not load workflow assemblies or evaluate DSL expressions.

## Hub-native processor support

The current remote execution slice is sequential workflow execution with registered Activity steps and durable Delay steps. Ordinary steps and activity bodies execute in the processor. A workflow delay commits a wake deadline and releases the workflow slot; the Hub scheduler later makes the workflow eligible for matching. See the [native authoring contract](../../runtime/hub-native-fluent-runtime.md) for the registered builder API and persistence behavior.

Branches, parallel joins, signals, subworkflows and other constructs are not part of this supported remote slice. Do not infer that a primitive is Hub-compatible because it exists in Workflow Core or the standalone DSL. The Hub API may expose independent event and status operations; those API contracts do not add workflow constructs to processor execution.

| Topic | Reference |
| --- | --- |
| Register workflow and typed activities | [Authoring guide](authoring.md) |
| Activity inputs, outputs and routing | [Activities](../../activities.md) and [native authoring contract](../../runtime/hub-native-fluent-runtime.md) |
| Durable workflow delay and scheduling | [Task scheduling](scheduling.md) |
| Snapshot versions and durable compatibility | [Workflow state](../architecture/state.md) |
| Hub clients and runtime configuration | [API and configuration](../../runtime/api-and-configuration.md) |

## Standalone DSL boundary

The JSON/YAML loader remains available as the separate `WorkflowCore.DSL` package. It is not automatically loaded by the Hub or by `AddHubWorkflowRuntime`. A standalone DSL feature does not imply a corresponding remote processor feature, and the Go SDK does not promise the same workflow authoring surface. Use explicit, versioned processor registration for Hub-native workflows.

## Transport qualification

The default source development profile uses the gRPC worker transport. The existing SSE transport is a separate distributed mode. Processor-affinity examples and guarantees are qualified for the tested SSE path; do not transfer them to gRPC unless the relevant transport-specific tests establish that behavior.
