#!/usr/bin/env python3
"""Fail a NuGet publish job when the packed package ID set changes."""

from __future__ import annotations

import sys
import zipfile
from pathlib import Path
from xml.etree import ElementTree

EXPECTED_IDS = {
    "WorkflowCore",
    "WorkflowCore.AI",
    "WorkflowCore.AI.AzureFoundry",
    "WorkflowCore.DSL",
    "WorkflowCore.LockProviders.SqlServer",
    "WorkflowCore.Persistence.EntityFramework",
    "WorkflowCore.Persistence.MongoDB",
    "WorkflowCore.Persistence.MySQL",
    "WorkflowCore.Persistence.Oracle",
    "WorkflowCore.Persistence.PostgreSQL",
    "WorkflowCore.Persistence.RavenDB",
    "WorkflowCore.Persistence.Sqlite",
    "WorkflowCore.Persistence.SqlServer",
    "WorkflowCore.Providers.AWS",
    "WorkflowCore.Providers.Azure",
    "WorkflowCore.Providers.Elasticsearch",
    "WorkflowCore.Providers.Redis",
    "WorkflowCore.QueueProviders.RabbitMQ",
    "WorkflowCore.QueueProviders.SqlServer",
    "WorkflowCore.Testing",
    "WorkflowCore.Users",
    "WorkflowCore.WebAPI",
}


def package_id(package_path: Path) -> str:
    with zipfile.ZipFile(package_path) as package:
        nuspec = next(name for name in package.namelist() if name.lower().endswith(".nuspec"))
        root = ElementTree.fromstring(package.read(nuspec))
    element = root.find(".//{*}metadata/{*}id")
    if element is None or not element.text:
        raise ValueError(f"Package {package_path.name} has no nuspec package ID")
    return element.text


def main() -> int:
    if len(sys.argv) != 2:
        print(f"usage: {Path(sys.argv[0]).name} <package-directory>", file=sys.stderr)
        return 2

    directory = Path(sys.argv[1])
    packages = sorted(directory.glob("*.nupkg"))
    actual_ids = {package_id(path) for path in packages}
    missing = EXPECTED_IDS - actual_ids
    unexpected = actual_ids - EXPECTED_IDS
    if missing or unexpected or len(packages) != len(EXPECTED_IDS):
        print("NuGet package set does not match the release baseline.", file=sys.stderr)
        if missing:
            print(f"Missing IDs: {', '.join(sorted(missing))}", file=sys.stderr)
        if unexpected:
            print(f"Unexpected IDs: {', '.join(sorted(unexpected))}", file=sys.stderr)
        if len(packages) != len(EXPECTED_IDS):
            print(
                f"Expected {len(EXPECTED_IDS)} package files, found {len(packages)}.",
                file=sys.stderr,
            )
        return 1

    print(f"Verified the expected set of {len(EXPECTED_IDS)} NuGet packages.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
