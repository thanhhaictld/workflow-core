# Retire the direct-PostgreSQL distributed runtime

## Decision and scope

The direct-database runtime (DistributedWorkPump, FencedWorkQueue, DistributedWorkflowEngine and its history service) predates the Hub-native design. It is removed from active master builds rather than maintained as a second execution architecture. The standalone Hub, matcher, admission/claim store, scheduler, native executor and Hub-native monitoring API remain unchanged. The separate legacy **Hub** activity worker and Hub compatibility tests are retained: those are not the direct-database implementation.

## Phase 1 — Decouple

The Next.js UI already uses Hub endpoints. The obsolete EF-backed monitor API, management reader/catalog and direct sample registration are retired. Local development starts a Hub and native Provisioner; the compatibility activity worker requires WFC_HUB_URL and does not start a database-backed engine. Old demo API and seed/approve commands are intentionally removed. For new runs use the native authoring API or the observability workload.

## Phase 2 — Remove

Remove the old runtime project, its sample definitions and tests specific to it. Keep the upstream PostgreSQL persistence provider and all Hub-native tests. Keep the integration test project name for script compatibility. Update solution references, bootstrap, CI and documentation. The CI guard prevents reintroducing direct-runtime project references and core symbols.

## Phase 3 — Validate before merge

- Build the complete scaling solution and Next.js dashboard.
- Run PostgreSQL-backed Hub integration tests, native recovery and local Hub smoke.
- Run matching owner failover and processor transport recovery suites.
- Run the existing 1,000-workflow CI harness, record throughput and p95; compare with a baseline on the same workload, database state, flags and processor count. Record p99 from a comparable stress run if available.
- Verify the monitor uses only Hub APIs and Prometheus, and processor processes are started without WFC_PG.
- Confirm all active scripts and build references are clean. Historical documents are not executable instructions.

## Phase 4 — Database retirement (follow-up; not in this PR)

Do not drop tables, rewrite old migration files or delete customer state during source cleanup. Migrations 002–006 create both historical tables and shared schema prerequisites; the later Hub migration chain still uses wfc_scale. Keep migration replay intact. The SQL-only bootstrap no longer creates upstream EF tables for new Hub-only development databases.

Before upgrading a deployment that still has old runs, inventory old worker instances, work_item and workflow_gate state, signal_event / signal_delivery, execution_history, request dedupe and definition catalog data, and the upstream EF workflow records. Determine whether any live legacy execution remains; drain or export it using the prior compatible release, with a backup and a documented rollback plan. No live migration from the old runtime into native snapshots is provided.

A separate database PR must demonstrate dependencies using PostgreSQL catalog queries, define retention and operator approval, test a clean database and upgrade from an existing database, and use explicit forward-only migrations. Never drop the shared wfc_scale schema. This source PR does not modify database data or SQL migration files.

## Rollback

Before merge, revert the retirement commit if compatibility is needed. After rollout, restore the prior application release only if its database and EF schema requirements are satisfied. Existing legacy data is left untouched; rollback does not transform Hub-native runs into legacy executions.
