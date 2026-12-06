#!/usr/bin/env python3
"""Render the versioned architecture SVGs into high-resolution static PNGs."""
from pathlib import Path
import cairosvg

root = Path(__file__).resolve().parent.parent / "docs" / "assets" / "architecture"
for name in ("golden-topology", "fast-path-waterfall"):
    svg = root / f"{name}.svg"
    png = root / f"{name}.png"
    cairosvg.svg2png(url=str(svg), write_to=str(png))
    data = png.read_bytes()
    assert data[:8] == b"\x89PNG\r\n\x1a\n", png
    print(f"Rendered {png.name}: {int.from_bytes(data[16:20], 'big')} x {int.from_bytes(data[20:24], 'big')}")
