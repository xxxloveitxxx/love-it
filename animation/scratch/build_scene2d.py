#!/usr/bin/env python3
"""Render a 2D stick-figure explainer scene from a choreography plan.

The scene is deterministic SVG drawn by scene2d.html: a rigged stick figure,
a few props (door, phone, speech bubble, arrow) and a fixed verb vocabulary.
The plan says who does what and when; it never writes renderer code.

    python3 build_scene2d.py <spec.json> [--snap 1.5,3.2]
"""
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "kit"))
import anim  # noqa: E402

TEMPLATE = HERE / "scene2d.html"
DEFAULTS = {
    "duration": 4.0, "plan": {}, "accent": "#f3c56b", "ink": "#111111",
    "headline": "", "studioCharacters": True,
}


def main() -> int:
    snapshot = "--snap" in sys.argv
    defaults = {**DEFAULTS, "studioCharacters": not snapshot}
    anim.build(TEMPLATE, defaults, duration=lambda spec: float(spec.get("duration", 4.0)), three=False)
    if snapshot:
        return 0

    spec_path = Path(sys.argv[1]).resolve()
    spec = json.loads(spec_path.read_text(encoding="utf-8"))
    out = Path(spec["out"]) if spec.get("out") else spec_path.with_suffix(".mp4")
    if not out.is_absolute():
        out = spec_path.parent / out
    repo = Path(__file__).resolve().parents[2]
    sys.path.insert(0, str(repo / "scripts"))
    from stickman_studio_render import render_layer  # noqa: E402

    render_layer(spec, out)
    anim.sheet(out, out.with_suffix(".sheet.jpg"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
