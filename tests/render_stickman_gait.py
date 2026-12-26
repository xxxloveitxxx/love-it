#!/usr/bin/env python3
"""Render a deterministic walk cycle used to visually regression-test the 2D rig."""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
KIT = ROOT / "animation" / "kit"
sys.path.insert(0, str(KIT))
import anim  # noqa: E402

TEMPLATE = ROOT / "animation" / "scratch" / "scene2d.html"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", default="physics-walk.mp4")
    parser.add_argument("--rig", choices=("native", "third-party"), default="native")
    parser.add_argument("--action", choices=("walk", "jump"), default="walk")
    args = parser.parse_args()

    out = Path(args.out).resolve()
    out.parent.mkdir(parents=True, exist_ok=True)
    duration = 4.5
    title = "WALK CYCLE" if args.action == "walk" else "PROCEDURAL JUMP"
    action = {"t": 0.25, "actor": "you", "action": args.action}
    if args.action == "walk":
        action["x"] = 0.70
    spec = {
        "duration": duration,
        "actorRig": args.rig,
        "headline": title,
        "ink": "#f4ead8",
        "accent": "#f3c56b",
        "muted": "#9fb0c4",
        "plan": {
            "headline": title,
            "actors": [{"id": "you", "x": 0.30, "scale": 1.42}],
            "props": [{"id": "door", "type": "door", "x": 0.78}],
            "steps": [action],
            "labels": [],
        },
    }
    work = out.parent / ".physics-walk-work"
    anim.prepare(TEMPLATE, spec, duration, work)
    anim.render(work, out)
    sheet = out.with_suffix(".sheet.jpg")
    anim.sheet(out, sheet, 6)
    print(f"walk regression render: {out}")
    print(f"walk regression sheet:  {sheet}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
