# Distributed-only runtime migration

OutPost.Framework will support one execution architecture. Applications submit work to the Hub. The Hub persists state in PostgreSQL, matches work to processors, commits leases and schedules wakeups. Remote processors evaluate workflows and execute activities. Monitor reads Hub APIs. The .NET processor keeps the fluent builder and executor.

This page tracks implementation. The baseline is `origin/master` at `0571111d`. Check the evidence below before treating any removal as shipped.

## Progress

| Phase | Result required | Status | Evidence or commit |
| --- | --- | --- | --- |
| 0 | Inventory, baseline and tracking | Complete | `44b7ebb9` |
| 1 | Distributed-only README and documentation | Complete (Cairo PNG render pending) | `76b3628f` |
| 2 | Processor engine independent of embedded hosting | Complete | `9c7372be` |
| 3 | Hub-only Monitor and development stack | Complete | `03e5cd04`; live Hub smoke completed in phase 6 |
| 4 | Legacy runtime, providers and host code deleted | Complete | `8ba018e1` |
| 5 | Solution, packaging, tests and CI aligned | Complete | `3c5575db` |
| 6 | Distributed behavior verified | Complete | `4e05ec97` test stabilization; results below |
| 7 | Final audit and migration notes | Complete | `61072cf1`; final audit below |

Update the table and checkboxes as work lands. Record each phase's commit in the next update, commands, outcomes, test counts and remaining blockers. Mark unverified work explicitly. Keep credentials, raw environment dumps and generated artifacts out of this page.

## 0. Inventory and baseline

- [x] Trace the server, SDK, Monitor and test project dependencies on the starting revision.
- [x] Verify the initial documentation navigation and repository link checks.
- [x] Record the pre-change solution build, test baseline and available prerequisites. Distinguish pre-existing failures from regressions.

Baseline environment: branch `refactor/distributed-only-runtime`, starting commit `8a7daf7a`, .NET SDK `10.0.100`, `WFC_TEST_PG` unset, and .NET 6 runtime unavailable. No source edits were made before these checks.

| Baseline check | Outcome |
| --- | --- |
| `dotnet build WorkflowCore.slnx -c Release` | Passed; 76 projects restored, 0 errors. Existing warnings include unsupported .NET 6 targets, analyzer warnings and vulnerable `System.Text.Json` transitive dependencies. |
| `dotnet test tests/core/WorkflowCore.UnitTests/WorkflowCore.UnitTests.csproj -c Release --no-build` | .NET 8: 68/68 passed; .NET 10: 68/68 passed; .NET 6 testhost could not start because runtime 6.0.0 is not installed. |
| `dotnet test tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/WorkflowCore.Scaling.PostgreSQL.Tests.csproj -c Release --no-build` | 338 total: 251 passed, 87 failed. DB-backed tests failed at prerequisite checks because `WFC_TEST_PG` is unset. `HubPushProcessorTransportTests.TwoWorkersOnSameHostDoNotShareAProcessJournalOrIdentity` also failed (expected 2, got 1); this is a baseline failure to recheck after code changes. |
| Initial docs navigation and repository link checks | `python -B scripts/check_docs_site.py` passed; `python -B scripts/test_docs_repo_links.py` passed (1 test), as recorded for baseline `0571111d`. |

| Baseline dependency | Required change |
| --- | --- |
| Hub Server → Gateway, Telemetry, Scheduling → Hub → Npgsql | Keep the Hub store, scheduler and protocol intact. |
| .NET RemoteExecution → WorkflowCore | Keep engine semantics. Replace the embedded service registration. |
| Monitor API → Hub.Management, Scaling.PostgreSQL, Scaling.Samples | Remove the local execution and database paths. Preserve Hub-backed views. |
| Scaling.PostgreSQL → Core PostgreSQL and Entity Framework providers | Remove the direct worker path and its consumers before deleting both providers. |
| Runtime tests → Scaling.PostgreSQL and Hub projects | Remove direct-worker tests and the old project reference. Preserve Hub integration coverage. |
| DSL, AI, Azure Foundry, Users, WebAPI and test helpers | Keep independent loaders, steps, builders and tests. Remove embedded integrations. |

## 1. Documentation

- [x] Lead the README and site with Hub ownership, submission, matching, lease, execution, timer, result and recovery flows. Preserve releases, preview instructions, SDK availability, distributed samples, credits and MIT attribution.
- [x] Use the existing MkDocs section structure. Remove embedded tutorials, provider lists, old samples, obsolete WIP and orphaned assets from the tree and search. Git history retains them. Rewrite references from maintained pages. Keep distributed reports and evidence in place, clearly labeled as historical in the runtime index. Link this tracker there.
- [x] Align current launch instructions with master and the gRPC development profile. Qualify SSE and affinity claims by tested transport. Keep the source lab distinct from preview images. Remove obsolete branch instructions and repair the missing batch SSE plan link.
- [x] Verify native syntax against registration code and tests. Remove obsolete resource and strict FIFO settings. Explain that standalone DSL availability does not imply automatic Hub loading or identical SDK capabilities.

| Documentation check | Outcome |
| --- | --- |
| `python -B scripts/check_docs_site.py` | Passed: navigation and curated relative links valid. |
| `python -B scripts/test_docs_repo_links.py` | Passed: 1 test. |
| `.venv/Scripts/mkdocs.exe build --clean` | Passed after installing the isolated `docs/requirements.txt` environment; no unlisted pages. |
| `python scripts/render_architecture_png.py` and `python scripts/check_mermaid_output.py` | Blocked: Cairo native library (`libcairo-2.dll`) is not installed, so static PNGs were not generated and the diagram check reports missing PNGs. Checked-in SVG references remain present. |

Use the onboarding timer v4 sample in the Provisioner for the delay example. The default policy lab registers different definitions. Show processor → Hub → PostgreSQL for every snapshot commit. A workflow delay persists a wake deadline and releases the slot. The Hub scheduler wakes a due workflow. Separately, a native dispatch can carry `NotBefore`, which sets task `due_at` for discovery and admission. Eligibility does not guarantee immediate execution. Avoid inventing a fluent dispatch option.

## 2. Isolate the processor engine

- [x] In `HubWorkflowRegistration.cs`, replace `AddWorkflow` followed by consumer removal with engine-only registration through the existing `AddHubWorkflowRuntime` entry point. Preserve registration-only behavior, concurrency options and error intervals.
- [x] Keep the registry, builders, primitives, pointer factory, step and workflow executors, scopes, clock, middleware, cancellation, result processing, error policies and native lifecycle reporting. Strip legacy factories from engine options.
- [x] Remove the host lookup and `Host.ReportStepError` dependency from `WorkflowExecutor`. Preserve exception logging, execution errors, policy handling and native history. Detach `ILifeCycleEventPublisher` from background consumption and adapt the native publisher.
- [x] Test dependency resolution, workflow registration, routed activities, throwing steps, retry, suspend, compensation, cancellation and event handling without an embedded host or provider. Preserve snapshot discriminators, assembly identities and protocol contracts.

| Engine check | Outcome |
| --- | --- |
| `dotnet build WorkflowCore.slnx -c Release --no-restore` | Passed; 0 errors (174 warnings on the final phase 2 run). |
| `dotnet test tests/core/WorkflowCore.UnitTests/WorkflowCore.UnitTests.csproj -c Release --no-build --framework net10.0` | Passed: 68/68. |
| `dotnet test tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/WorkflowCore.Scaling.PostgreSQL.Tests.csproj -c Release --framework net10.0 --filter FullyQualifiedName~HubNativeExecutionTests` | Passed: 21/21. These tests use in-memory native snapshots; no PostgreSQL was configured or exercised. |

## 3. Hub-only Monitor and development tooling

- [x] Promote the existing monitor-only startup path to the sole path. Retain routing, SPA, workflow feed, Hub workflow detail, definitions, affinity, overview, operations and real backend error states. Preserve UI topology behavior. Remove legacy EF startup, registrations, catalog reconciliation, local API routes and dependency references.
- [x] Keep Hub Server separate. Configure Monitor with `WORKFLOW_HUB_URL` and `WORKFLOW_HUB_TOKEN`. Confirm that Monitor and processors run without database credentials. Replace database readiness checks with appropriate service checks and test failure behavior.
- [x] Retire direct worker and EF commands in `scripts/dev.ps1`. Keep useful Hub, provisioner, Monitor, UI and SQL migration workflows. Correct Compose, Docker, Make, smoke scripts and CI in the same change. Check both preview and observability deployments.
- [x] In distributed-runtime CI, start the Hub before checking Monitor and register sample definitions before asserting on Hub data. Replace the local overview and definition archive checks. Keep crash recovery coverage.

| Monitor check | Outcome |
| --- | --- |
| `dotnet build WorkflowCore.slnx -c Release --no-restore` | Passed; 0 errors, 174 existing warnings. |
| `dotnet build monitor/api/WorkflowCore.Monitor.Api.csproj -c Release` | Passed; 0 warnings, 0 errors. |
| `corepack pnpm run check-types` (from `monitor/`) | Passed. |
| `corepack pnpm run test:topology` (from `monitor/`) | Passed: 17/17. |
| `corepack pnpm run build` (from `monitor/`) | Passed. |
| `pwsh -NoProfile -File ./scripts/dev.ps1 help` and `check-tools -SkipDocker` | Passed. |
| Monitor readiness with no `WORKFLOW_HUB_URL`, token or `WFC_PG` | Passed: `/health/ready` returned HTTP 503 with the missing-Hub configuration message. |
| `docker compose -f deploy/compose.monitor.yaml config --quiet`, observability overlays and preview Compose config | Passed. No deployment services were started. |
| Live Hub Monitor/processor integration | Passed in phase 6 against an isolated PostgreSQL database: Hub had the database connection; processor and Monitor ran without `WFC_PG`; Monitor showed a completed Hub workflow. Stopping the Hub made Monitor readiness return HTTP 503. |

## 4. Delete retired code

- [x] Remove Scaling.Worker, legacy Scaling.Samples, obsolete Hub.Management and Scaling.PostgreSQL including DistributedWorkPump after moving or removing consumers. Preserve Hub native, remote and existing Hub-managed execution modes.
- [x] Physically delete all of `src/core/providers/`, including storage, lock, queue and cloud projects. Delete embedded host, controllers, consumers, pollers, synchronous host runner, default memory providers, host-only interfaces, factories, samples and tests. Remove obsolete infrastructure without compatibility stubs.
- [x] Keep the standalone DSL loader and host-independent AI, Azure Foundry and Users functionality. Remove Users host extensions, embedded WebAPI controllers and host-dependent testing helpers. Adapt retained AI and core tests that currently depend on WorkflowCore.Testing or shared fixtures. Preserve meaningful coverage.
- [x] Keep distributed onboarding, offboarding, mixed-language samples and both SDKs. Preserve the database migration baseline and all existing data. No table drops, schema resets or automatic conversion of old instances.

| Phase 4 check | Outcome |
| --- | --- |
| `dotnet build src/core/WorkflowCore/WorkflowCore.csproj -c Release` | Passed; 0 warnings, 0 errors. |
| `dotnet test tests/core/WorkflowCore.UnitTests/WorkflowCore.UnitTests.csproj -c Release --framework net10.0` | Passed: 50/50. Host and provider-specific tests were removed with their retired surfaces. |
| `dotnet test tests/core/WorkflowCore.AI.Tests/WorkflowCore.AI.Tests.csproj -c Release --framework net10.0` | Passed: 6/6 using direct engine execution. Restore reported two existing `System.Text.Json` vulnerability advisories. |
| `dotnet test tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/WorkflowCore.Scaling.PostgreSQL.Tests.csproj -c Release --framework net10.0 --filter FullyQualifiedName~HubNativeExecutionTests` | Passed: 21/21. In-memory Hub-native snapshots only; no PostgreSQL configured or exercised. |
| `dotnet build WorkflowCore.slnx -c Release --no-restore` | Passed; 0 errors, 17 warnings (unused test package references, unsupported .NET 6 target warnings, and the existing AI dependency advisories). |
| Removed tree audit | Confirmed `src/core/providers`, `WorkflowCore.Scaling.PostgreSQL`, `WorkflowCore.Hub.Management`, `WorkflowCore.Testing`, embedded WebAPI, old core samples, and Scaling Worker/Samples directories are absent, including ignored build output. |

## 5. Build, test and release integration

- [x] Update project references, solution, test assets, package dependencies, build contexts, CI matrices, release validation, contributor instructions and AGENTS.md. Group related edits with deletions so each checkpoint builds.
- [x] Keep the existing runtime test project and its Hub tests even though its name contains Scaling.PostgreSQL. Separate the direct-worker tests in `DistributedRuntimeTests.cs`. Audit CI filters and Docker test runners.
- [x] Add an automated check for retired dependency references in active code and project files. Extend documentation checks to reject links to removed guides and embedded setup in maintained onboarding. Exclude historical records and migration notes.

| Phase 5 check | Outcome |
| --- | --- |
| `python -B scripts/check_distributed_only.py` | Passed: active source, project references, CI, deployment and development inputs contain no retired embedded runtime references. |
| `python -B scripts/check_docs_site.py` and `python -B scripts/test_docs_repo_links.py` | Passed: maintained docs and onboarding links valid, removed guide targets rejected, no embedded hosting or direct database setup in maintained onboarding; repository-link test 1/1. |
| `dotnet test tests/core/WorkflowCore.AI.AzureFoundry.Tests/WorkflowCore.AI.AzureFoundry.Tests.csproj -c Release --framework net8.0` | Passed: 14/14. |
| `.venv/Scripts/mkdocs.exe build --clean` | Passed. Static diagram PNG rendering remains separately blocked on this host by missing Cairo, as recorded in phase 1. |
| Edited workflow and composite action YAML | Parsed successfully: .NET, release, docs-pages and build-docs action. GitHub hosted workflow execution is not available locally. |

## 6. Verification

Run from the repository root unless indicated. Use an isolated PostgreSQL database provisioned with the current ordered migrations. Never reset an existing database. Record whether `WFC_TEST_PG` was actually configured. Some tests return early without it.

| Check | Command or scenario | Outcome |
| --- | --- | --- |
| Release build | `dotnet build WorkflowCore.slnx -c Release` | Passed; 0 errors, 22 warnings (existing package advisories, unused test package references, and .NET 6 diagnostic package warnings). |
| Engine and extensions | Unit, AI, and Azure Foundry test projects on supported local targets | Passed: Unit 50/50 on net8.0 and net10.0; AI 6/6 on net8.0 and net10.0; Azure Foundry 14/14 on net8.0. Go offboarding extension sample also passed. |
| PostgreSQL | Full runtime test project on isolated PostgreSQL 17 with current `001_initial_schema.up.sql` applied | Passed twice: 329/329 each run, with `WFC_TEST_PG` explicitly set to the temporary database. First parallel run exposed process-global `WFC_HUB_*` test interference; after disabling xUnit collection parallelization, both the serialized run and the normal CI-shaped invocation passed. The new assembly setting is committed as `4e05ec97`. Both test containers were removed after use. |
| Developer tools | `pwsh -NoProfile -File ./scripts/dev.ps1 help`, `check-tools -SkipDocker`, and native host restart smoke | Passed. Native onboarding v5 and timer v4 mappings, idempotent starts, durable wait, pointer/attempt history, and process restart were confirmed against an isolated database. |
| Monitor | In `monitor/`, `corepack pnpm run check-types`, `corepack pnpm run test:topology`, and `corepack pnpm run build` | Passed: type check and build; topology 17/17. Live Hub/processor/Monitor smoke passed; stopping Hub produced Monitor readiness HTTP 503. |
| Go | `go test ./...` in `sdk/go` and `samples/offboarding/go` | Passed in both directories. |
| Documentation | `python -B scripts/check_distributed_only.py`, `python -B scripts/check_docs_site.py`, `python -B scripts/test_docs_repo_links.py`, and `.venv/Scripts/mkdocs.exe build --clean` | Passed: architecture guard, curated docs checks, repository links 1/1, and MkDocs build. Static diagram PNG rendering remains blocked because Cairo (`libcairo-2.dll`) is unavailable on this host; GitHub-hosted CI was not run locally. |
| Distributed lab | Isolated four-processor deployment, `make ups-4`, `make obs-test-light OBS_PROCESSOR_COUNT=4`, then `make obs-down` | Passed with a unique Compose project and port base 26000. Durable audit: 100 submitted, 100 completed, 0 failed, 100 activity attempts, 0 extra attempts, 100 durable completions and results. Only this lab's containers were stopped and removed; its volume was retained. |

- [x] Verify submission, capability and version matching, independent slot limits, committed assignments, snapshot fencing, inbox results and direct continuation with normal matching fallback. The 329-test PostgreSQL suite passed with real database coverage; the four-processor audit also reported all durable results and no extra activity attempts.
- [x] Verify a due timer across restart, concurrent scanners, deferred activity eligibility, event-before-subscription, retry, cancellation and preservation of compatible snapshots. The runtime suite and native restart smoke passed against isolated PostgreSQL.
- [x] Verify lease expiry, worker crash, stale completion rejection and Hub ownership recovery. The runtime suite and four-processor durable audit passed. Business side effects remain at least once and require idempotency.
- [x] Exercise Monitor against live Hub data, missing data and unavailable backends. The live workflow appeared as completed; missing configuration and stopped Hub returned readiness HTTP 503. No fabricated data was observed.

## 7. Breaking changes and final audit

| Retired surface | Migration |
| --- | --- |
| Embedded host start, persistence and provider configuration | Register workflow and activity code in processors. Submit, publish events and manage status through Hub clients. |
| Direct database workers and local EF bootstrap | Use Hub Server, ordered SQL provisioning and remote processors. Keep legacy data intact and plan any historical migration separately. |
| Monitor local workflow, event, management, definition archive and database monitor routes | Use Hub APIs and Hub-backed Monitor views. Record removed routes without claiming one-to-one replacements. |
| Legacy worker switches and developer commands | List final removals and tested replacement commands before closing. |

- [x] Audit tracked source, documentation, packages and automation for stale dependencies. Confirm that archived documents and original attribution remain accessible. The distributed-only guard passed; historical runtime records remain explicitly marked archival; `LICENSE.md` remains tracked.
- [x] Record final project inventory, exact breaking changes, validation evidence and unresolved limitations. Check the branch diff against the baseline. Leave versioning, changelog, tags and publication to the release workflows.

| Final audit | Outcome |
| --- | --- |
| Active .NET solution | 24 projects remain across Hub runtime/server/gateway/scheduling/telemetry, processor SDKs and client, protocol, core engine/DSL/extensions, Monitor, distributed samples and retained tests. `dotnet sln WorkflowCore.slnx list` passed. |
| Retired trees | Confirmed absent: `src/core/providers`, direct PostgreSQL worker runtime, obsolete Hub Management, embedded Testing and WebAPI, old core samples, Scaling Worker and Scaling Samples. |
| Stale-reference guard | `python -B scripts/check_distributed_only.py` passed across active code, projects, CI, deployment and development inputs. Maintained docs and navigation checks also passed; archived runtime notes remain accessible and labeled archival. |
| Attribution and release metadata | `LICENSE.md` remains tracked. No `VERSION` or `CHANGELOG.md` changes; no release or tag changes were made. |
| Remaining local verification gaps | Static diagram PNG rendering needs Cairo (`libcairo-2.dll`); .NET 6 runtime is unavailable; GitHub-hosted CI was not run locally. The current full solution build passed with 22 warnings. |

## Evidence log

- Baseline `0571111d` — `python -B scripts/check_docs_site.py` passed and `python -B scripts/test_docs_repo_links.py` passed one test. These checks did not detect the mixed architecture guidance.
- Baseline build and tests at `8a7daf7a` — see the Phase 0 table. PostgreSQL tests did not have database coverage; 87 failures were primarily missing-connection prerequisite failures, with one processor transport failure.
- Phase 1 `76b3628f` — distributed-only README and current guide rewrite, embedded/provider/sample/WIP guide deletion, compatibility corrections, timer v4 documentation and navigation checks. Curated links, repository links and MkDocs build passed. Cairo-native PNG rendering is unavailable on this host; the diagram check consequently reports the expected missing rendered PNGs.
- Phase 2 `9c7372be` — added `AddWorkflowEngine` and `WorkflowEngineOptions`, moved executor and error policy dependencies off legacy `WorkflowOptions`, removed the executor's host lookup and `ReportStepError` call, and made Hub processor registration host/provider-free. Build, core unit tests and the focused native execution suite passed; the focused suite did not exercise PostgreSQL.
- Phase 3 `03e5cd04` — deleted Monitor's local workflow, event, management, EF inspection and definition archive routes, project references and startup branch; renamed the host to `WorkflowCore.Monitor.Api`; made readiness check authenticated Hub diagnostics; retired local worker/EF/reset commands; and updated both deployments and CI. Build, Monitor checks, docs checks, Compose validation and the missing-Hub 503 probe passed. Phase 6 later verified the live Hub path locally with isolated PostgreSQL.
- Phase 4 `8ba018e1` — removed the legacy direct-worker runtime and consumers, the entire core provider tree, embedded host and APIs, local samples, host-dependent test helpers and provider suites. Kept the engine, DSL and host-independent extensions, Hub runtime and test project, remote SDKs, distributed samples and migrations. Core build, 50 core unit tests, 6 AI tests, 21 Hub-native tests and the full solution build passed. No PostgreSQL was configured or exercised in these checks.
- Phase 5 `3c5575db` — aligned AGENTS.md, the .NET suite matrix, release validation and Docker build context; added an active-code/project-reference guard and extended maintained documentation/onboarding link checks. The guard, documentation checks, MkDocs build, YAML parsing and Azure Foundry tests passed locally. GitHub-hosted CI was not run from this worktree.
- Phase 6 `4e05ec97` — serialized the environment-sensitive runtime integration suite after an initial parallel run exposed `WFC_HUB_*` cross-test interference. The full suite then passed twice, 329/329, with real coverage on two isolated PostgreSQL 17 databases provisioned from the current migration. Full solution build, supported .NET suites, Go SDK and sample, Monitor checks, native restart smoke, live Hub-backed Monitor smoke, and an isolated four-processor 100-workflow durable audit passed. Cairo PNG rendering and GitHub-hosted workflow execution remain unavailable locally.
- Phase 7 `61072cf1` — added the maintained [distributed migration guide](../distributed/migration.md), linked it from the README, and added it to MkDocs navigation. The guide documents processor registration, Hub-owned PostgreSQL, Hub-backed Monitor changes, retired development commands, preserved contracts and migration limits. Final project inventory, stale-reference checks, attribution, release metadata, and diff against `8a7daf7a` were audited. No version, changelog, release, or tag changes were made.
