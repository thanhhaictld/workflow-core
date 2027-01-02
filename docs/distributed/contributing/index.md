# Contributing to OutPost.Framework

This is the entry point for developers changing the distributed runtime, processor engine or SDKs.

## Day 1: understand and reproduce

Read [architecture](../architecture/index.md), [workflow state](../architecture/state.md), [scheduling](../architecture/scheduling.md) and [matching/admission](../architecture/matching-and-leases.md). Run the [golden learning path](../learning-path.md) on the documented gRPC profile. Processor-affinity claims are qualified for the separately tested SSE path.

| Area | Source |
| --- | --- |
| Processor engine and standalone extensions | [src/core](../../../src/core) and [remote execution SDK](../../../sdk/dotnet/src/WorkflowCore.RemoteExecution) |
| Hub, gateway and scheduler | [src/runtime](../../../src/runtime) |
| Durable schema | [migrations](../../../migrations) |
| Distributed integration tests | [tests/runtime](../../../tests/runtime) |
| Local runtime and telemetry | [deploy/observability](../../../deploy/observability/README.md) |

## Day 2: make a safe change

Branch from the intended runtime baseline. Locate the affected invariant and add a regression test before changing behavior. Run unit and real PostgreSQL integration tests using an isolated database; tests that skip database execution do not establish durable correctness. Reproduce applicable failover cases and use the [benchmark worksheet](../tutorials/benchmark-worksheet.md) for performance changes.

Use the [runtime CI contract](../../runtime/ci-primary-architecture.md) to identify required checks and test ownership.

Keep migrations forward-compatible, state transition fencing intact, and workflow and activity capacity independent. Record rationale, alternatives, compatibility, failure behavior and evidence in a design note or PR; link relevant [engineering decisions and reports](../reference/engineering-archive.md).

## Documentation conventions

One sidebar, six audience-oriented sections. Put procedural application guidance in Application Development, primitive syntax in Workflow Reference, deployment guidance in Operations, and implementation explanations in Architecture & Internals. Cross-link instead of repeating authoritative contracts. Qualify transport-specific features; mark unimplemented features as planned.

Preserve existing URLs where possible. Follow [documentation validation and publishing](../operations/github-pages.md) before opening a PR.
