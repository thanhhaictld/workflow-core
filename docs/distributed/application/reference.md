# Workflow reference and runtime compatibility

This section documents Workflow Core primitives and the boundary between the embedded host and the native Hub adapter.

| Topic | Reference |
| --- | --- |
| Workflow identity, steps, data mappings | [Workflow definitions](../../getting-started.md) |
| Activities | [Activity workers](../../activities.md) |
| Branches, parallelism, loops, delays and recurrence | [Control structures](../../control-structures.md) |
| Event waits | [External events](../../external-events.md) |
| Retry, suspend, terminate | [Error handling](../../error-handling.md) |
| Compensation | [Saga transactions](../../sagas.md) |
| Declarative definitions | [JSON / YAML](../../json-yaml.md) |
| Embedded providers | [Persistence](../../persistence.md) |

The original reference examples use the embedded host unless stated otherwise. The native Hub supports code-first definitions and reuses implemented upstream executor semantics for tested scenarios, but its registration, activity routing and client APIs differ. Do not assume embedded JSON/YAML loaders, activity polling APIs, persistence providers or plugins work unchanged in the Hub. Check the [native authoring contract](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/scaling/docs/hub-native-fluent-runtime.md) and [native authoring guide](authoring.md).

The golden gRPC and master/SSE tracks are separate; consult [architecture](../architecture/index.md) and [master affinity](../architecture/processor-affinity.md) for their documented qualification.
