# Publish and maintain the golden documentation

The GitHub Pages website uses MkDocs Material. The unified sidebar organizes content by audience rather than runtime; the Distributed Hub guides describe the validated runtime on `experiment/distributed-connectivity`; the original engine reference documents upstream embedded Workflow Core. The publishing branch is master. Separately qualified master-only features such as [processor affinity](../architecture/processor-affinity.md) are explicitly labelled rather than presented as golden gRPC capabilities. A docs-only merge does not promote runtime code.

## Build and preview

```bash
python -m venv .venv
# Activate the virtual environment.
python -m pip install -r docs/requirements.txt
python scripts/render_architecture_png.py
python scripts/check_docs_site.py
mkdocs build --clean
python scripts/check_mermaid_output.py
mkdocs serve
```

CairoSVG requires Cairo on some local platforms. The generated golden topology and fast-path waterfall are static PNGs from versioned SVG sources under `docs/assets/architecture/`; they are clickable at full resolution. Mermaid remains supported for secondary explanatory diagrams. Do not commit the generated site directory.

## Publish

1. Set repository Settings → Pages → Source to GitHub Actions.
2. Open a documentation PR to `master`. The **Documentation validation** workflow builds the site, checks navigation and links, and verifies PNG and Mermaid output.
3. Merge after the required checks pass. The **Documentation (GitHub Pages)** workflow builds and deploys on pushes to `master` that affect the docs. To publish manually, select `master` when dispatching the workflow.
4. Confirm the deployment succeeded, then open [the published site](https://thanhhaictld.github.io/workflow-core/).

The [golden runtime CI](https://github.com/thanhhaictld/workflow-core/actions/runs/47668157066) is separate from documentation deployment. Keep current guides aligned with the validated branch and canonical profile. Preserve historical reports in scaling/docs and link them from the engineering archive.

[Architecture](../architecture/index.md) · [Configuration](../reference/configuration.md)

## Navigation governance

Keep one primary sidebar: Getting Started, Application Development, Workflow Reference, Deployment & Operations, Architecture & Internals, and Contributing. Do not re-enable top-level navigation tabs or automatically expanded navigation sections. Keep historical page paths and use cross-links instead of duplicating content. Label compatibility and planned features explicitly. See the [contributor guide](../contributing/index.md).
