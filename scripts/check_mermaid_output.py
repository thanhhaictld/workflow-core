#!/usr/bin/env python3
"""Check actual static PNG references in the built site; retain Mermaid control."""
from html.parser import HTMLParser
from pathlib import Path
import sys

site = Path(__file__).resolve().parent.parent / "site"
expected = {
    "distributed/index.html": ["golden-topology.png"],
    "index.html": ["golden-topology.png"],
    "distributed/architecture/fast-path/index.html": ["fast-path-waterfall.png"],
    "distributed/architecture/connectivity/index.html": ["golden-topology.png"],
    "distributed/tutorials/day-1-first-workflow/index.html": ["fast-path-waterfall.png"],
    "distributed/tutorials/day-2-multi-hub/index.html": ["golden-topology.png"],
    "distributed/architecture/index.html": ["golden-topology.png", "fast-path-waterfall.png"],
    "distributed/architecture/matching-and-leases/index.html": ["fast-path-waterfall.png"],
}
class Diagrams(HTMLParser):
    def __init__(self):
        super().__init__()
        self.images = []
        self.mermaid = 0
    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "img" and attrs.get("src"):
            self.images.append(attrs["src"])
        if tag in ("pre", "div") and "mermaid" in attrs.get("class", "").split():
            self.mermaid += 1

errors = []
for rel, names in expected.items():
    page = site / rel
    if not page.exists():
        errors.append(f"Missing page: {rel}")
        continue
    parser = Diagrams()
    parser.feed(page.read_text(encoding="utf-8"))
    for name in names:
        refs = [src for src in parser.images if src.endswith("/" + name)]
        if not refs:
            errors.append(f"{rel}: missing PNG reference {name}")
            continue
        for src in refs:
            path = (page.parent / src).resolve()
            if not path.is_file():
                errors.append(f"{rel}: missing PNG file {src}")
                continue
            data = path.read_bytes()
            if data[:8] != b"\x89PNG\r\n\x1a\n" or min(int.from_bytes(data[16:20],"big"),int.from_bytes(data[20:24],"big")) < 1000:
                errors.append(f"{rel}: invalid or undersized PNG {src}")
    if rel == "distributed/architecture/index.html" and not parser.mermaid:
        errors.append(f"{rel}: secondary Mermaid diagram missing")
if errors:
    sys.exit("\n".join(errors))
print("Architecture PNG assets and historical Mermaid control verified.")
