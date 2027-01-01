# Report archive

Each folder records one experiment or a related set of CI results. Report files
describe the workload, revision, findings, uncertainty, and evidence retained.
Generated per-run output belongs under ignored `artifacts/perf/`.

One-off harnesses and experimental SQL were removed from the working tree.
Their original source remains reachable at baseline revision
`ac7983251d0bfd7946ecab95677759351d4a7706`. Reusable runners still called by
Make, scripts, or GitHub Actions are maintained in `tools/perf/`.
