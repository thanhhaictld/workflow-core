#!/usr/bin/env python3
"""Guard active build and source files against direct-PostgreSQL runtime dependencies."""
from pathlib import Path
import re
import sys

root = Path(__file__).resolve().parents[1]
retired = [
    "scaling/src/WorkflowCore.Scaling.PostgreSQL",
    "scaling/src/WorkflowCore.Hub.Management",
    "scaling/monitor/api",
    "scaling/sample/onboarding/WorkflowCore.Scaling.Samples",
]
errors = [f"Retired project exists: {p}" for p in retired if (root / p).exists()]
pattern = re.compile(
    r"WorkflowCore\.Scaling\.PostgreSQL[/\\]|WorkflowCore\.Hub\.Management[/\\]"
    r"|WorkflowCore\.Scaling\.Samples[/\\]|WorkflowCore\.Scaling\.Api\.csproj"
    r"|\b(?:AddDistributedWorkflowCore|DistributedWorkPump|DistributedWorkflowEngine|FencedWorkQueue|ExecutionHistoryStore)\b"
)
for directory in ("scaling/src", "scaling/sample", "scaling/tests", "scaling/benchmarks"):
    for file in (root / directory).rglob("*"):
        if file.suffix not in (".cs", ".csproj", ".slnx") or not file.is_file():
            continue
        if any(part in ("bin", "obj") for part in file.parts):
            continue
        for number, line in enumerate(file.read_text(encoding="utf-8-sig").splitlines(), 1):
            if pattern.search(line):
                errors.append(f"{file.relative_to(root)}:{number}: {line.strip()}")
solution = root / "scaling/WorkflowCore.Scaling.slnx"
if pattern.search(solution.read_text()):
    errors.append("Retired reference in scaling solution")
if errors:
    print("\n".join(errors), file=sys.stderr)
    sys.exit(1)
print("No direct-PostgreSQL runtime references in active scaling source/projects.")
