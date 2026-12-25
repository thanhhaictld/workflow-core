# Application development

This guide is for developers writing business workflows, not implementing the scheduler or matcher.

1. [Author a workflow and activity](authoring.md).
2. [Choose immediate, delayed or recurring work](scheduling.md).
3. [Model an approval or human task](human-tasks.md).
4. [Design retry-safe activities](reliability.md) and [handle business errors](errors.md).
5. [Authorize callers and processors](authorization.md) and [protect persisted state](integrity.md).

Use the [workflow reference](reference.md) for primitive syntax. The Hub's code-first adapter reuses Workflow Core's fluent builder and execution semantics, but not its embedded host lifecycle. Use the [golden lab](quick-start.md) for gRPC examples; [master/SSE affinity](../tutorials/processor-affinity.md) is qualified separately.
