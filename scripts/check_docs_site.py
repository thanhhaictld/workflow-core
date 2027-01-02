#!/usr/bin/env python3
"""Validate curated MkDocs nav and local Distributed Hub links before Pages publishing."""
from pathlib import Path
import re
import sys
import urllib.parse
import yaml

ROOT = Path(__file__).resolve().parent.parent
DOCS = ROOT / "docs"
CONFIG = ROOT / "mkdocs.yml"
errors = []

# MkDocs accepts the Python-name YAML tag for custom Mermaid superfences.
# SafeLoader does not, so use a narrow constructor for config *inspection*.
class ConfigLoader(yaml.SafeLoader):
    pass

ConfigLoader.add_multi_constructor(
    "tag:yaml.org,2002:python/name:",
    lambda loader, suffix, node: suffix,
)
config = yaml.load(CONFIG.read_text(encoding="utf-8"), Loader=ConfigLoader)

def check_nav(tree):
    if isinstance(tree, list):
        for child in tree:
            check_nav(child)
    elif isinstance(tree, dict):
        for child in tree.values():
            check_nav(child)
    elif isinstance(tree, str) and tree.endswith(".md"):
        path = DOCS / tree
        if not path.is_file():
            errors.append(f"mkdocs.yml nav missing: {tree}")

nav = config.get("nav", [])
check_nav(nav)

expected_sections = [
    "Home", "Getting Started", "Application Development", "Workflow Reference",
    "Deployment & Operations", "Architecture & Internals", "Contributing",
]
actual_sections = [next(iter(item)) for item in nav if isinstance(item, dict)]
if actual_sections != expected_sections:
    errors.append(f"Unexpected primary navigation: {actual_sections}")

features = config.get("theme", {}).get("features", [])
for feature in ("navigation.tabs", "navigation.sections", "navigation.expand"):
    if feature in features:
        errors.append(f"Single collapsible sidebar must not enable {feature}")

def nav_paths(tree):
    if isinstance(tree, list):
        for child in tree:
            yield from nav_paths(child)
    elif isinstance(tree, dict):
        for child in tree.values():
            yield from nav_paths(child)
    elif isinstance(tree, str) and tree.endswith(".md"):
        yield tree

from collections import Counter
for path, count in Counter(nav_paths(nav)).items():
    if count > 1:
        errors.append(f"Duplicate navigation target: {path}")
for path in sorted((DOCS / "distributed").rglob("*.md")):
    if path.relative_to(DOCS).as_posix() not in set(nav_paths(nav)):
        errors.append(f"Distributed guide missing from navigation: {path.relative_to(DOCS)}")

# Inspect maintained public guidance and sample onboarding. The runtime archive
# and migration records remain historical and have separate cross-link context.
maintained_docs = [
    ROOT / "README.md",
    DOCS / "index.md",
    ROOT / "samples" / "README.md",
    *sorted((DOCS / "distributed").rglob("*.md")),
]
for sample_root in (
    ROOT / "samples" / "onboarding",
    ROOT / "samples" / "offboarding",
    ROOT / "samples" / "multi-language",
):
    maintained_docs.extend(sorted(sample_root.rglob("*.md")))

retired_link_targets = (
    "src/core/providers/",
    "src/core/WorkflowCore.Testing/",
    "src/core/extensions/WorkflowCore.WebAPI/",
    "src/runtime/WorkflowCore.Hub.Management/",
    "src/runtime/WorkflowCore.Scaling.PostgreSQL/",
    "samples/core/",
    "samples/onboarding/dotnet/WorkflowCore.Scaling.Worker/",
    "samples/onboarding/dotnet/WorkflowCore.Scaling.Samples/",
)
embedded_onboarding = (
    ("IWorkflowHost", re.compile(r"\bIWorkflowHost\b")),
    ("legacy AddWorkflow registration", re.compile(r"\bAddWorkflow\s*\(")),
    ("WorkflowCore.Testing", re.compile(r"WorkflowCore\.Testing", re.I)),
    ("WorkflowCore.Persistence", re.compile(r"WorkflowCore\.Persistence", re.I)),
    ("WFC_PG", re.compile(r"\bWFC_PG\b", re.I)),
    ("retired embedded samples", re.compile(r"WorkflowCore\.(?:Scaling\.(?:Worker|Samples)|Sample\d+)", re.I)),
)

onboarding_roots = (
    ROOT / "samples" / "onboarding",
    ROOT / "samples" / "offboarding",
    ROOT / "samples" / "multi-language",
)
for path in maintained_docs:
    if not path.exists():
        continue
    text = path.read_text(encoding="utf-8")
    normalized = text.replace("\\", "/").lower()
    for retired in retired_link_targets:
        if retired.lower() in normalized:
            errors.append(f"{path.relative_to(ROOT)}: retired guide or sample reference {retired}")

    if any(path.is_relative_to(root) for root in onboarding_roots):
        for label, pattern in embedded_onboarding:
            if pattern.search(text):
                errors.append(f"{path.relative_to(ROOT)}: embedded onboarding reference {label}")

    inside_fence = False
    for lineno, line in enumerate(text.splitlines(), 1):
        stripped = line.strip()
        if stripped.startswith("```") or stripped.startswith("~~~"):
            inside_fence = not inside_fence
            continue
        if inside_fence:
            continue
        link_line = re.sub(r"`+[^`]*`+", "", line)
        for match in re.finditer(r"(?<!!)\[[^\]]+\]\(([^\s)]+)(?:\s+[^)]*)?\)", link_line):
            url = match.group(1)
            if url.startswith(("http://", "https://", "mailto:", "#", "data:", "/")):
                continue
            relative = urllib.parse.unquote(url.split("#", 1)[0].split("?", 1)[0])
            if not relative:
                continue
            target = (path.parent / relative).resolve()
            if not target.is_relative_to(ROOT.resolve()) or not target.exists():
                errors.append(f"{path.relative_to(ROOT)}:{lineno} -> {url}")

# The maintained Distributed Hub track must use the merged master checkout and
# canonical gRPC development profile. Do not revive runtime branch switching.
for path in sorted((DOCS / "distributed").rglob("*.md")):
    text = path.read_text(encoding="utf-8")
    if "thanhhaictld/hub-memory-candidates-luna" in text:
        errors.append(f"{path.relative_to(ROOT)}: obsolete primary-runtime source branch")
    if "git switch master" in text or "git fetch origin" in text:
        errors.append(f"{path.relative_to(ROOT)}: obsolete branch update instructions")
for name in ("tutorials/day-1-first-workflow.md", "operations/deployment.md"):
    path = DOCS / "distributed" / name
    text = path.read_text(encoding="utf-8")
    for required in ("git clone --branch master --single-branch", "make ups-4", "make obs-test-light"):
        if required not in text:
            errors.append(f"{name}: missing golden startup instruction {required}")

if errors:
    print("Documentation validation failed:")
    for error in errors:
        print(" -", error)
    sys.exit(1)

print("Documentation navigation and curated relative links: OK")
