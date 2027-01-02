# OutPost.Framework

OutPost.Framework is a distributed workflow platform built from the Workflow Core engine. The Hub owns durable workflow state, scheduling, matching and leases in PostgreSQL. Remote processors keep workflow definitions and activity code, evaluate workflow turns, and report results through the Hub. The Monitor reads Hub APIs.

```mermaid
flowchart LR
    A[Application] -->|submit, events, status| H[Hub]
    P[Remote processors] <-->|definitions, activities, results| H
    H <-->|durable snapshots, leases, timers, history| DB[(PostgreSQL)]
    M[Monitor] -->|Hub APIs| H
```

Applications and processors do not connect directly to the workflow database. A processor uses the fluent builder and executor in its own process. The Hub persists each committed snapshot and its related work atomically, fences task leases, and recovers expired work. External activity effects are at least once and need downstream idempotency or reconciliation.

## Start here

- [Documentation site](https://thanhhaictld.github.io/outpost-oss/)
- [Distributed quick start](docs/distributed/application/quick-start.md)
- [Your first workflow](docs/distributed/tutorials/day-1-first-workflow.md)
- [Architecture and execution state](docs/distributed/architecture/index.md)
- [Deployment and operations](docs/distributed/operations/deployment.md)
- [Current runtime contracts and evidence](docs/runtime/README.md)
- [Preview Compose bundle](deploy/preview/README.md)
- [Published releases](https://github.com/thanhhaictld/outpost-oss/releases)

For the source development lab, use the commands in the [quick start](docs/distributed/application/quick-start.md). For versioned Hub and Monitor images, follow the [preview instructions](deploy/preview/README.md). The source lab and preview images have separate release and configuration lifecycles.

## SDKs and samples

The preview publishes the [.NET Hub client](https://www.nuget.org/packages/OutPost.Framework.Hub.Client) and the Go SDK module `github.com/thanhhaictld/outpost-oss/sdk/go` (Go 1.23 or later). The .NET remote processor engine and fluent workflow registration are in `sdk/dotnet/src/WorkflowCore.RemoteExecution` in this repository.

Distributed examples live in the [sample index](samples/README.md), including onboarding, offboarding, and the [mixed-language sample](samples/multi-language/README.md). A workflow can use only the features implemented by the processor and protocol version it targets. The standalone JSON/YAML DSL remains available as a separate package; the Hub does not automatically load DSL definitions, and DSL availability does not imply identical capabilities in the Go SDK.

## Breaking architecture change

This release line has one execution model: applications submit and manage work through Hub APIs, and processors execute remotely. Embedded host startup, embedded persistence providers, direct PostgreSQL workers, and Monitor's local database APIs are retired. Existing database data and migrations are preserved; the migration does not convert legacy instances into Hub workflows. See the [migration guide](docs/distributed/migration.md) for affected surfaces and application steps, and the [implementation tracker](docs/runtime/distributed-only-migration.md) for phase evidence.

## Releasing the next preview

1. Use [Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/) for commit subjects and PR titles, such as `fix(hub): renew worker leases`. Squash merge into `master` using the PR title.
2. Release Please opens or updates a release PR for releasable changes. Review the proposed [version](VERSION) and [changelog](CHANGELOG.md), then merge the release PR when ready.
3. Pause other merges to `master`. After validation passes, a reviewer approves the `release` deployment in [Publish OutPost](https://github.com/thanhhaictld/outpost-oss/actions/workflows/release.yml). Resume merges once publishing finishes.

The release workflow creates both Git tags and publishes the Go SDK, NuGet client, Docker images and GitHub release. No manual tagging is needed. See the [release guide](docs/release-preview.md) for version examples, verification and recovery.

## Credits and license

OutPost.Framework retains the upstream Workflow Core MIT attribution in [LICENSE.md](LICENSE.md). Original Workflow Core contributors include:

- **Daniel Gerlag** — initial work
- **Jackie Ja**
- **Aaron Scribner**
- **Roberto Paterlini**

This project is licensed under the MIT License. See [LICENSE.md](LICENSE.md).
