# Publish and maintain the golden documentation

The GitHub Pages website uses MkDocs Material. The Distributed Hub track describes the validated runtime on `experiment/distributed-connectivity`; the original engine track documents upstream embedded Workflow Core. The publishing branch is master. A docs-only merge does not promote runtime code.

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

CairoSVG requires Cairo on some local platforms. The site embeds the versioned golden topology and fast-path waterfall SVGs under `docs/assets/architecture/`. The build also renders full-resolution PNGs. Mermaid remains supported for secondary explanatory diagrams. Do not commit the generated site directory.

## Publish

1. Set repository Settings → Pages → Source to GitHub Actions.
2. Open a documentation PR to master. The docs workflow builds the site and verifies navigation, links, SVG references, rendered PNGs and historical Mermaid.
3. Merge only after required checks. The master push runs the build and deploy jobs.
4. Confirm the deployment succeeded, then open [the published site](https://thanhhaictld.github.io/workflow-core/).

The [golden runtime CI](https://github.com/thanhhaictld/workflow-core/actions/runs/47668157066) is separate from documentation deployment. Keep current guides aligned with the validated branch and canonical profile. Preserve historical reports in docs/runtime and link them from the engineering archive.

[Architecture](../architecture/index.md) · [Configuration](../reference/configuration.md)

## Navigation governance

Keep one primary sidebar organized by audience. Preserve historical page paths and use cross-links instead of duplicating content. Label compatibility and planned features explicitly. See the [contributor guide](../contributing/index.md).
