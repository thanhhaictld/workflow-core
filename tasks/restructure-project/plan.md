# Repository restructuring plan

Status — implementation complete. Verification limits and follow-up checks are recorded below.

## Execution record

The repository now follows the destination map, with one root `WorkflowCore.slnx` containing 80 projects. The Core and runtime source ownership is explicit, the remote SDKs and protocol are at root-level product boundaries, and the old `scaling/` and `test/` tracked paths are retired. The Go module path changed to `github.com/thanhhaictld/workflow-core/sdk/go`; no compatibility tag or package release was created.

The package publishing workflow still packs the same 22 NuGet package IDs captured at baseline. The local package verifier passes against both baseline and final pack outputs. Compose project and volume identities were checked, and SQL migration files were preserved byte-for-byte.

Verification completed:

- `dotnet build WorkflowCore.slnx -c Release` passed with 97 warnings and 0 errors. The warnings are existing framework, package metadata and analyzer warnings.
- Core unit tests passed 68/68 on .NET 8 and 68/68 on .NET 10. .NET 6 runtime is not installed, so its target could not execute.
- The PostgreSQL integration suite passed 335/335 against the isolated PostgreSQL stack after the moved golden-file path assertion was corrected.
- `go test ./...` passed in `sdk/go` and `samples/offboarding/go`.
- The monitor type check, topology tests (17/17) and production build passed.
- All three maintained standalone performance harnesses under `tools/perf/` and the standalone WebApiSample built. The one-off batch-admission prototype project was retired while its report and captured evidence were preserved.
- Supported Compose overlay combinations and the monitor Compose file rendered successfully. An isolated PostgreSQL stack applied migrations and ran configured runtime tests.
- `python scripts/check_docs_site.py` and `python -m mkdocs build --strict` passed. Runtime engineering notes remain in `docs/runtime/` for repository browsing and are excluded from the curated MkDocs site because they link directly to source files and archived experiment artifacts outside `docs/`.
- Root and runtime solution project membership was consolidated, and `scripts/dev.ps1 help` plus `make help` passed.

Follow-up verification remains:

- The baseline checkout did not receive the full test and Compose matrix.
- Go code generation was not rerun because `protoc` is unavailable and the Bash environment could not find Go. Existing generated bindings and portable fixture tests remain in place.
- The complete mixed-language runtime walkthrough and production image builds were not run. The Go and .NET modules, samples, benchmark projects and Compose configurations were checked independently.
- The local repository had no Go module tags or tracked external imports. External consumers are unknown and need migration notice before the first release using the new module path.

The benchmark boundary was tightened after the initial move. `benchmarks/` now contains reports and captured evidence only. Maintained runners used by CI, Make, or current guides live in `tools/perf/`. One-off experiment harnesses and SQL prototypes were removed from the active tree; their original source remains reachable from baseline revision `ac7983251d0bfd7946ecab95677759351d4a7706`.

## Goal and scope

Make the distributed workflow platform the primary repository layout. Core owns workflow data structures, DSL and evaluation. Runtime owns distributed orchestration, durable state, scheduling and remote work delivery. SDKs support application authors and workers. Upstream directory compatibility is no longer a goal.

Keep this migration mechanical. Preserve namespaces, assembly names, NuGet IDs, protocol semantics, workflow identifiers, database contents and operational defaults. Leave the existing Core hosting code, Hub.Client reference to Hub and monitor API reference to onboarding in place. Evaluate those dependencies separately after the move.

## Destination map

Paths are relative to the repository root. Apply the specific exceptions before moving their parent directories.

| Current | Destination | Detail |
| --- | --- | --- |
| `src/samples/` | `samples/core/` | Include the standalone WebApiSample solution and Docker files |
| `src/{WorkflowCore,WorkflowCore.DSL,WorkflowCore.Testing,extensions,providers}/` | `src/core/` | Preserve each directory name and its contents |
| `test/` | `tests/core/` | Include provider tests, assets and test helpers |
| `scaling/src/` | `src/runtime/` | All seven Hub and PostgreSQL projects |
| `scaling/protocol/worker.proto` | `src/protocol/proto/worker.proto` | Keep the compiler input name `worker.proto` |
| `scaling/protocol/{README.md,portable-contract.json}` | `src/protocol/` | One shared fixture for Go and .NET |
| `scaling/sdk/dotnet/src/WorkflowCore.Hub.Grpc/` | `src/protocol/dotnet/WorkflowCore.Hub.Grpc/` | Shared Gateway and worker bindings |
| Remaining `scaling/sdk/dotnet/src/` | `sdk/dotnet/src/` | Hub.Client and RemoteExecution |
| `scaling/sdk/go/` | `sdk/go/` | Include generated bindings and Go tests |
| `scaling/sample/onboarding/` | `samples/onboarding/dotnet/` | Keep all five projects together, including load tooling |
| `scaling/sample/offboarding/WorkflowCore.Offboarding.Processor/` | `samples/offboarding/dotnet/WorkflowCore.Offboarding.Processor/` | Preserve project name |
| `scaling/sample/offboarding/go/` | `samples/offboarding/go/` | Separate Go module |
| `scaling/samples/multi-language/` | `samples/multi-language/` | Retain the mixed-worker walkthrough |
| `scaling/tests/` | `tests/runtime/` | Keep the PostgreSQL suite intact |
| `scaling/monitor/` | `monitor/` | Include the monitor API host |
| `scaling/benchmarks/` | `benchmarks/reports/` | Keep reports and captured evidence; move only maintained reusable runners to `tools/perf/` and retire one-off harness source from the active tree |
| `scaling/sql/` | `migrations/` | Preserve names, order and file bytes |
| `scaling/observability/` | `deploy/observability/` | Move Compose overlays, dashboards and build context rules together |
| `scaling/compose.monitor.yaml` | `deploy/compose.monitor.yaml` | Recalculate paths from the Compose base file |
| `scaling/docs/` | `docs/runtime/` | Keep existing `docs/distributed/` URLs working |
| `scaling/README.md` | `docs/runtime/overview.md` | Keep the runtime docs index distinct and link both from root |
| `WorkflowCore.sln` and `scaling/WorkflowCore.Scaling.slnx` | `WorkflowCore.slnx` | One root solution, grouped by destination |

Keep `scripts/`, `Makefile`, existing documentation and repository metadata at root. Add short scope READMEs in `sdk/dotnet/tests/` and `tests/e2e/` identifying existing test commands and future ownership. Avoid creating empty test projects or implying new coverage.

## Execution sequence

Use one branch with the following reviewable commits. Update every affected consumer in the same commit as its move, including CI and active docs. Keep both existing solution files usable until step 5.

### 1. Establish the baseline and protect releases

- [x] Record the starting revision, working tree changes, solution membership, project references, package IDs produced by the current release workflow, and ordered migration filenames and hashes. Record existing failures separately.
- [ ] Run the verification matrix below against the original paths. Capture Compose project and volume names, service names, ports and effective mounts without recording secrets.
- [x] Change `.github/workflows/nuget-publish.yml` to pack only the previously published project set. Use a clean output directory, compare package IDs with the baseline and fail on additions or omissions before the push step. Perform a local pack dry run only.
- [x] Check Go release tags and known consumers. Plan the import change as breaking for any existing consumers. Document old and new imports, module tag prefix and release timing before publishing. A local replace directive cannot migrate external consumers.

**Exit** — package selection is independent of solution membership and the baseline is reproducible.

### 2. Move Core, its samples and tests

- [x] Move the explicitly listed Core directories, samples and test tree. Preserve the nested WebApiSample solution. Update both solution references where applicable, project references, linked files, package assets, `global.json`, test assets and working-directory assumptions.
- [x] Repair references from the PostgreSQL runtime and RemoteExecution to Core. Check Docker COPY directives, ignore rules, CI test paths and source links.

**Exit** — build both solutions, run Core unit and configured provider tests, and verify the standalone sample resolves its references.

### 3. Move the runtime, protocol, SDKs and distributed samples together

- [x] Apply the runtime, protocol, SDK, sample and runtime test rows. Update solution entries, project references, fixture discovery, monitor API references and benchmark paths. Preserve the Gateway and RemoteExecution references to the relocated gRPC project.
- [ ] Update the .NET Protobuf include and Go generator include root. Keep the same schema and portable fixture. Regenerate with the pinned tools and review generated diffs for path-only changes.
- [x] Change the Go SDK module from `github.com/thanhhaictld/workflow-core/scaling/sdk/go` to `github.com/thanhhaictld/workflow-core/sdk/go`. Update imports, the sample module name, require and replace directives, Docker build steps and release docs. Verify the sample's relative replacement resolves to the relocated SDK.
- [x] Update scripts, Make targets, CI working directories and container build inputs for both languages. Check runtime tests for paths discovered by walking up to a solution or repository marker.

**Exit** — both solutions build, both Go modules pass tests independently, protocol checks pass in both languages, and the PostgreSQL suite runs against a configured schema.

### 4. Move operations, monitor, benchmarks and migrations

- [x] Move the remaining operational trees per the map. Update `scripts/dev.ps1`, benchmark launchers, Make includes, Compose overlays, Dockerfiles, ignore files, workflow triggers, caches and artifact paths.
- [x] Keep local secrets, certificates, build outputs and dependencies untracked. Document how to reuse existing ignored environment files at the new locations. Preserve existing Compose project and volume identities explicitly where defaults would change.
- [x] Verify all migration consumers, including schema provisioning, test fixtures and container mounts. Compare the full ordered manifest with step 1. Exercise provisioning on an isolated database and startup against an already provisioned schema. Never reset existing data.
- [x] Check the maintained standalone performance harnesses and their launcher paths under `tools/perf/`. Preserve historical result files as reports/evidence.

**Exit** — Compose configurations resolve, images build, monitor checks pass, and the isolated smoke tests below succeed with the original service topology.

### 5. Consolidate the solution and finish the cutover

- [x] Create `WorkflowCore.slnx` from the union of both solution project lists with mapped paths. Preserve build configurations and solution items. Review `WorkflowCore.sln.DotSettings` for migration. Keep the standalone WebApiSample and maintained `tools/perf/` projects outside the root solution.
- [x] Compare project membership by mapped path, then retire the two old main solutions. Update root build commands, SDK setup in CI, package jobs, solution discovery and scripts. Keep targeted jobs scoped to their existing projects where possible.
- [x] Move runtime docs and overview. Update root README, AGENTS.md, relevant local skill paths, MkDocs navigation, diagrams, sample guides and links. Check the existing docs site for broken links and duplicate pages.
- [x] Search tracked files for old paths with both slash styles, old solution names, Go module imports and relative traversal. Classify intentional historical references separately. Verify no tracked files remain under `scaling/` or `test/`. Leave unrelated local files untouched.

**Exit** — a fresh checkout passes the matrix and package comparison, and all remaining historical references are documented.

## Verification matrix

Use .NET SDK 10 plus the target runtimes required by existing tests, Go 1.23 or newer, Node 22 or newer, PowerShell 7 and Docker Compose. Use the original path column above for baseline runs.

| Area | Final check |
| --- | --- |
| Solution | `dotnet build WorkflowCore.slnx -c Release`, compare membership and dry-run the restricted package list |
| Core | `dotnet test tests/core/WorkflowCore.UnitTests -c Release`, then integration and provider jobs with their existing service prerequisites |
| Runtime | `pwsh -NoProfile -File ./scripts/dev.ps1 help` and `pwsh -NoProfile -File ./scripts/dev.ps1 test` against an isolated stack. Confirm `WFC_TEST_PG` is populated in the test process and database-backed cases actually execute |
| SDK and protocol | Run `go test ./...` in both `sdk/go` and `samples/offboarding/go` with workspace mode disabled. Rerun `sdk/go/generate.sh` and check for a clean diff. Run .NET portable fixture tests in the runtime suite |
| Monitor | In `monitor/` run `corepack pnpm run check-types`, `corepack pnpm run test:topology` and `corepack pnpm run build` after installing locked dependencies |
| Deployment | Render each supported Compose combination with its existing launcher and compare normalized service, volume and port settings. Build app, Go worker and monitor images |
| End to end | Run onboarding, .NET offboarding, Go offboarding and the mixed .NET-to-Go activity example. Isolate the two offboarding implementations because they can claim the same definition. Verify terminal state and durable history |
| Documentation and CI | Run repository docs validation, inspect changed workflow filters and verify each referenced path in a clean checkout on a case-sensitive filesystem |

Record skipped or blocked checks with their prerequisites. A passing test process with database cases bypassed does not satisfy the runtime check.

## Rollback

Before release, revert affected migration commits in reverse order and rerun the corresponding baseline checks. Restore launcher paths and local environment file locations without deleting volumes or reversing migrations. After a Go module release, keep released tags intact and coordinate any corrective release with consumer migration guidance.
