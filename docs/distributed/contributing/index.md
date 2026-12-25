# Contributing to Workflow Core

This is the entry point for developers changing the embedded engine or native distributed runtime.

## Day 1: understand and reproduce

Read [architecture](../architecture/index.md), [workflow state](../architecture/state.md), [scheduling](../architecture/scheduling.md) and [matching/admission](../architecture/matching-and-leases.md). Run the [golden learning path](../learning-path.md) on its documented branch. For master/SSE use the [master developer guide](https://github.com/thanhhaictld/workflow-core/blob/master/scaling/docs/developer-guide.md), which maps source modules and data structures.

| Area | Source |
| --- | --- |
| Embedded engine and primitives | [src](https://github.com/thanhhaictld/workflow-core/tree/master/src) |
| Hub, gateway, scheduler and remote execution | [scaling/src](https://github.com/thanhhaictld/workflow-core/tree/master/scaling/src) |
| Durable schema | [scaling/sql](https://github.com/thanhhaictld/workflow-core/tree/master/scaling/sql) |
| Distributed integration tests | [scaling/tests](https://github.com/thanhhaictld/workflow-core/tree/master/scaling/tests) |
| Local runtime and telemetry | [scaling/observability](https://github.com/thanhhaictld/workflow-core/tree/master/scaling/observability) |

## Day 2: make a safe change

Branch from the intended runtime baseline. Locate the affected invariant and add a regression test before changing behavior. Run unit and real PostgreSQL integration tests using an isolated database; tests that skip database execution do not establish durable correctness. Reproduce applicable failover cases and use the [benchmark worksheet](../tutorials/benchmark-worksheet.md) for performance changes.

Keep migrations forward-compatible, state transition fencing intact, and workflow and activity capacity independent. Record rationale, alternatives, compatibility, failure behavior and evidence in a design note or PR; link relevant [engineering decisions and reports](../reference/engineering-archive.md).

## Documentation conventions

One sidebar, six audience-oriented sections. Put procedural application guidance in Application Development, primitive syntax in Workflow Reference, deployment guidance in Operations, and implementation explanations in Architecture & Internals. Cross-link instead of repeating authoritative contracts. Qualify branch-specific features; mark unimplemented features as planned.

Preserve existing URLs where possible. Follow [documentation validation and publishing](../operations/github-pages.md) before opening a PR.
