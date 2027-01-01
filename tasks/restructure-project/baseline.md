# Restructure baseline

Captured from revision `ac7983251d0bfd7946ecab95677759351d4a7706`.

- The only pre-existing worktree change was the untracked restructure plan created in this session.
- `WorkflowCore.sln` contained 62 projects.
- `scaling/WorkflowCore.Scaling.slnx` contained 18 projects.
- A Release pack of `WorkflowCore.sln` completed with .NET SDK 10.0.100 and produced 22 packages. Their IDs are pinned in `scripts/verify-nuget-package-set.py`. The verifier passes against the captured pack output at `artifacts/restructure-baseline-pack/`.
- No Go SDK module import outside this repository was found in tracked files. No Git tags were present in the local checkout. External consumers and release tags still need to be handled by the eventual SDK release owner.
- `scaling/compose.monitor.yaml` explicitly names project `workflow-core-monitor` and volume `monitor_postgres_data`. Keep both stable.
- `scaling/observability/compose.yaml` derives its project from `WFC_OBSERVABILITY_PROJECT`, falling back to a CI-run-specific name. Keep the variables and service definitions stable.

The current checkout has only two tracked files in `scaling/sql/`. Preserve both byte-for-byte:

| File | SHA-256 |
| --- | --- |
| `001_initial_schema.down.sql` | `42D1C6C06F6659C946633D5C0AC6B04F19F270203607192D95C60EEB67AE178F` |
| `001_initial_schema.up.sql` | `D5AA808FB5C308FE79E2A04F1151D45BD78C215DE705D9764732D8B2E64D921C` |

Baseline pack had existing .NET framework deprecation and NuGet metadata warnings. It completed successfully.
