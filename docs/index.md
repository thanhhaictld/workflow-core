# OutPost.Framework distributed workflows

OutPost.Framework applications submit workflows to the Hub. The Hub stores durable state in PostgreSQL, schedules timers, matches work to processors, and commits fenced leases. Processors contain the fluent workflow definitions and activity handlers. The Monitor reads Hub APIs and shows backend errors and missing data as reported.

```mermaid
flowchart LR
    A[Application] -->|Hub client| H[Hub]
    P[Remote processor] <-->|workflow turns and activities| H
    H <-->|snapshots, tasks, timers, history| DB[(PostgreSQL)]
    M[Monitor] -->|Hub APIs| H
```

## Getting started

| Goal | Guide |
| --- | --- |
| Start the local source lab | [Quick start](distributed/application/quick-start.md) |
| Build and submit a workflow | [Day 1](distributed/tutorials/day-1-first-workflow.md) |
| Understand durable state and leases | [Architecture](distributed/architecture/index.md) |
| Deploy and inspect the lab | [Operations](distributed/operations/deployment.md) |
| Use published images | [Preview Compose](../deploy/preview/README.md) |

The source development lab uses the current gRPC development profile. Preview images are released separately. A workflow delay persists a wake deadline through the Hub; the scheduler later makes the workflow runnable. Task eligibility does not promise immediate execution.

## Application development

The .NET processor keeps the Workflow Core fluent builder and executor in the processor process. Workflow registration is explicit. The Hub does not load application assemblies or evaluate workflow expressions. Use the [authoring guide](distributed/application/authoring.md) and [native compatibility reference](distributed/application/reference.md) to check supported runtime and SDK behavior.

The standalone JSON/YAML DSL remains a separate package. Its availability does not cause Hub definitions to load automatically or guarantee that the Go SDK supports the same workflow constructs. See [workflow definitions](distributed/application/reference.md) for the boundary.

## Runtime contracts and evidence

The [runtime index](runtime/README.md) links current contracts, operating guides, and distributed reports. Design proposals, superseded experiments, and benchmark reports remain in the repository for history and are labeled there as historical evidence; they do not define current behavior.

## Project links

- [Preview releases](release-preview.md)
- [Distributed samples](../samples/README.md)
- [Mixed-language sample](../samples/multi-language/README.md)
- [Distributed-only migration and breaking changes](runtime/distributed-only-migration.md)
- [MIT license and attribution](../LICENSE.md)
