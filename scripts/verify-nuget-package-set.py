#!/usr/bin/env python3
"""Fail a NuGet publish job when the packed package ID set changes."""

from __future__ import annotations

import sys
import zipfile
from pathlib import Path
from xml.etree import ElementTree

EXPECTED_IDS = {"OutPost.Framework.Hub.Client"}
EXPECTED_VERSION = (Path(__file__).resolve().parents[1] / "VERSION").read_text().strip()


def package_id(package_path: Path) -> str:
    with zipfile.ZipFile(package_path) as package:
        nuspec = next(name for name in package.namelist() if name.lower().endswith(".nuspec"))
        root = ElementTree.fromstring(package.read(nuspec))
        assemblies = [name for name in package.namelist() if name.lower().endswith(".dll")]
        if assemblies != ["lib/net10.0/WorkflowCore.Hub.Client.dll"]:
            raise ValueError(f"Unexpected client package assemblies: {assemblies}")
        if "LICENSE.md" not in package.namelist():
            raise ValueError(f"Package {package_path.name} lacks the MIT notice")
    element = root.find(".//{*}metadata/{*}id")
    if element is None or not element.text:
        raise ValueError(f"Package {package_path.name} has no nuspec package ID")
    version = root.find(".//{*}metadata/{*}version")
    if version is None or version.text != EXPECTED_VERSION:
        raise ValueError(f"Unexpected version in {package_path.name}")
    for dependency in root.findall(".//{*}dependencies//{*}dependency"):
        dep_id = dependency.get("id", "").lower()
        if dep_id.startswith(("workflowcore", "outpost.framework")):
            raise ValueError(f"Internal package dependency {dep_id} in {package_path.name}")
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
