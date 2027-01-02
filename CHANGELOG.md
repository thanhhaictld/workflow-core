# Changelog

## [1.0.0-preview.2](https://github.com/thanhhaictld/outpost-oss/compare/v0.1.0-preview.2...v1.0.0-preview.2) (2027-01-02)


### ⚠ BREAKING CHANGES

* **core:** Remove IWorkflowHost, workflow start/event management APIs, provider registrations, WorkflowCore.Testing, and the local WebAPI extension. Register processor code with AddWorkflowEngine and submit or manage durable workflows through Hub APIs. Historical databases are left intact; no schema migration or data conversion is performed.
* **monitor:** The Monitor no longer connects to PostgreSQL or exposes local workflow start, event publication, management, EF monitoring, or definition archive routes. Configure WORKFLOW_HUB_URL and WORKFLOW_HUB_TOKEN on the Monitor server and use Hub APIs and SDKs for workflow operations. Replace the retired dev.ps1 api, worker, remote-worker, db-ef and db-reset tasks with hub, processor, monitor and ui; set WFC_TEST_PG explicitly for isolated runtime tests.
* retire embedded host, provider, and direct worker guidance. Applications submit and manage work through Hub APIs; processors own fluent workflow definitions and execution. Existing database data and migrations are retained, but legacy instances are not automatically converted.

### Bug Fixes

* **docs:** align Mermaid output checks with updated diagrams ([90ba534](https://github.com/thanhhaictld/outpost-oss/commit/90ba5344f372714a3bce11b9ca9073b12680d449))


### Documentation

* document the distributed-only runtime ([5679999](https://github.com/thanhhaictld/outpost-oss/commit/5679999aa86caa8d7c4f854e689849de4a01ed70))


### Code Refactoring

* **core:** remove embedded runtime and providers ([f20a816](https://github.com/thanhhaictld/outpost-oss/commit/f20a8162768442945cbbbf7eba98d4712b868364))
* **monitor:** make Hub the sole Monitor backend ([fd2d5ca](https://github.com/thanhhaictld/outpost-oss/commit/fd2d5ca9aa4ae6a5d5a0a5436378842aebda8e54))

## [0.1.0-preview.2](https://github.com/thanhhaictld/outpost-oss/compare/v0.1.0-preview.1...v0.1.0-preview.2) (2027-01-02)


### Bug Fixes

* automate coordinated releases and build Linux images without emulation ([#105](https://github.com/thanhhaictld/outpost-oss/issues/105)) ([250f633](https://github.com/thanhhaictld/outpost-oss/commit/250f63391b8046debd3efe18b24b47b1be614ff7))
