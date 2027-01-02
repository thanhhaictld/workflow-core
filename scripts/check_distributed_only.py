#!/usr/bin/env python3
"""Reject retired embedded-runtime references in active code and build inputs."""

from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parent.parent
IGNORED = {".git", "bin", "obj", "node_modules", "site", ".next"}
PROJECT_SUFFIXES = {".csproj", ".slnx", ".props", ".targets"}
SOURCE_SUFFIXES = {".cs"}
CONFIG_SUFFIXES = {".yml", ".yaml", ".ps1", ".sh", ".dockerignore"}
errors: list[str] = []


def files_under(roots: tuple[str, ...], suffixes: set[str]):
    for relative_root in roots:
        root = ROOT / relative_root
        if not root.exists():
            continue
        for path in root.rglob("*"):
            if not path.is_file() or path.suffix.lower() not in suffixes:
                continue
            if any(part in IGNORED for part in path.relative_to(ROOT).parts):
                continue
            yield path


def inspect(paths, patterns: tuple[tuple[str, re.Pattern[str]], ...]):
    for path in paths:
        text = path.read_text(encoding="utf-8", errors="replace").replace("\\", "/")
        for label, pattern in patterns:
            if pattern.search(text):
                errors.append(f"{path.relative_to(ROOT)}: retired reference {label}")


def literal_pattern(value: str) -> re.Pattern[str]:
    return re.compile(re.escape(value), re.IGNORECASE)


# Project references must not pull any retired assembly or provider family back
# into the processor, Hub, samples or tests.
project_patterns = tuple(
    (value, literal_pattern(value))
    for value in (
        "WorkflowCore.Testing",
        "WorkflowCore.WebAPI",
        "WorkflowCore.Hub.Management",
        "WorkflowCore.Persistence.",
        "WorkflowCore.LockProviders.",
        "WorkflowCore.Providers.",
        "src/core/providers/",
        "src/runtime/WorkflowCore.Scaling.PostgreSQL/",
        "src/runtime/WorkflowCore.Hub.Management/",
    )
)
inspect(
    files_under(("src", "sdk", "samples", "tests", "monitor"), PROJECT_SUFFIXES),
    project_patterns,
)

# The shared engine may run in processors, but legacy host and persistence APIs
# are not part of active source or retained tests.
source_patterns = tuple(
    (label, re.compile(expression))
    for label, expression in (
        ("IWorkflowHost", r"\bIWorkflowHost\b"),
        ("IBackgroundTask", r"\bIBackgroundTask\b"),
        ("IDistributedLockProvider", r"\bIDistributedLockProvider\b"),
        ("IPersistenceProvider", r"\bIPersistenceProvider\b"),
        ("WorkflowOptions", r"\bWorkflowOptions\b"),
        ("legacy AddWorkflow", r"\bAddWorkflow\s*\("),
        ("DistributedWorkPump", r"\bDistributedWorkPump\b"),
        ("AddDistributedWorkflowCore", r"\bAddDistributedWorkflowCore\b"),
    )
)
inspect(
    files_under(("src", "sdk", "samples", "tests", "monitor"), SOURCE_SUFFIXES),
    source_patterns,
)

# CI and Docker/development inputs must not invoke removed projects or suites.
config_patterns = tuple(
    (value, literal_pattern(value))
    for value in (
        "WorkflowCore.IntegrationTests",
        "WorkflowCore.Tests.MongoDB",
        "WorkflowCore.Tests.MySQL",
        "WorkflowCore.Tests.PostgreSQL",
        "WorkflowCore.Tests.Redis",
        "WorkflowCore.Tests.SqlServer",
        "WorkflowCore.Tests.Sqlite",
        "WorkflowCore.Tests.Azure",
        "WorkflowCore.Tests.DynamoDB",
        "WorkflowCore.Tests.QueueProviders.RabbitMQ",
        "src/core/providers/",
        "src/runtime/WorkflowCore.Scaling.PostgreSQL/",
        "src/runtime/WorkflowCore.Hub.Management/",
        "src/core/WorkflowCore.Testing/",
        "src/core/extensions/WorkflowCore.WebAPI/",
        "samples/core/",
        "samples/onboarding/dotnet/WorkflowCore.Scaling.Worker/",
        "samples/onboarding/dotnet/WorkflowCore.Scaling.Samples/",
    )
)
config_files = list(files_under((".github", "deploy", "scripts"), CONFIG_SUFFIXES))
config_files = [path for path in config_files if path != Path(__file__)]
inspect(config_files, config_patterns)

if errors:
    print("Distributed-only architecture check failed:")
    for error in errors:
        print(f" - {error}")
    sys.exit(1)

print("Active code, project references and build inputs are distributed-only: OK")
