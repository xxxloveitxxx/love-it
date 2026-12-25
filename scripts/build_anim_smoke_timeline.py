#!/usr/bin/env python3
"""Build a deterministic timeline that exercises every animation-skill mapping.

Unlike the Three.js smoke timeline this needs no voice or source media: it is
just the `graphic_takeover` scenes the adapter reads, one per skill, with the
grounded values each skill needs. It is the CI fixture for scripts/anim_skills.py.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path


def segments() -> list[dict]:
    return [
        {   # map-route: geographic scene with explicit route facts
            "id": "anim_map", "start": 0.0, "end": 4.4,
            "type": "graphic_takeover", "graphic": "map3d",
            "payload": {
                "type": "map3d", "kicker": "MAP 3D",
                "title": "A route across the city",
                "title_lines": ["A route across", "the city"],
                "destination": "Iron Yard Gym", "minutes": 9, "distance": 2.8, "unit": "km",
                "steps": [{"text": "Home", "at": 0.8}, {"text": "Iron Yard Gym", "at": 2.6}],
            },
            "pip": None,
        },
        {   # vox: investigative scene (paper-collage map)
            "id": "anim_noir", "start": 4.4, "end": 9.0,
            "type": "graphic_takeover", "graphic": "noir3d",
            "payload": {
                "type": "noir3d", "kicker": "INVESTIGATION",
                "title": "The leaked evidence",
                "title_lines": ["The leaked", "evidence"],
                "steps": [{"text": "server logs", "at": 5.0}, {"text": "document trail", "at": 7.0}],
            },
            "pip": None,
        },
        {   # kurzgesagt: concept / model scene
            "id": "anim_concept", "start": 9.0, "end": 13.4,
            "type": "graphic_takeover", "graphic": "stat",
            "payload": {
                "type": "model", "kicker": "MINDSET",
                "title": "Complex tasks feel attainable",
                "title_lines": ["Complex tasks feel", "attainable"],
            },
            "pip": None,
        },
        {   # minimalistic-graphics: ordered process (flow)
            "id": "anim_flow", "start": 13.4, "end": 18.2,
            "type": "graphic_takeover", "graphic": "flowchart",
            "payload": {
                "type": "flow", "kicker": "THE ROUTINE", "title": "The routine",
                "steps": [{"text": "Two days", "at": 13.6}, {"text": "Fully focused", "at": 15.0},
                          {"text": "Every morning", "at": 16.6}],
            },
            "pip": None,
        },
        {   # graph: grounded numeric bars
            "id": "anim_bars", "start": 18.2, "end": 22.4,
            "type": "graphic_takeover", "graphic": "stat",
            "payload": {
                "type": "bars", "kicker": "HOURS", "title": "Hours focused", "unit": "h",
                "items": [{"text": "Day one", "at": 18.4, "value": 10, "max": 20},
                          {"text": "Day two", "at": 20.0, "value": 20, "max": 20}],
            },
            "pip": None,
        },
    ]


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", default="anim-smoke-timeline.json")
    args = ap.parse_args()

    timeline = {
        "canvas": {"w": 1080, "h": 1920, "fps": 30, "duration_s": 22.4},
        "explainer_profile": {
            "requested": "auto", "recommended": "map3d", "treatment": "cinematic",
            "rendered": "map3d", "reason": "animation-skill render coverage fixture",
        },
        "fonts": {
            "headline_sans": {"family": "Inter", "src": "fonts/Inter-Bold.ttf", "tracking": -1},
            "headline_hand": {"family": "Caveat", "src": "fonts/Caveat.ttf", "scale": 1.0},
            "caption": {"family": "Inter", "src": "fonts/Inter-Bold.ttf", "size": 72,
                        "outline": 3, "margin_v": 480, "wrap_chars": 22},
        },
        "audio": {"voice": "", "music": None, "sfx": False},
        "segments": segments(),
        "captions": [],
        "cards": [],
        "proofreader_log": [],
    }
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(timeline, indent=2), encoding="utf-8")
    print(f"wrote {out}")


if __name__ == "__main__":
    main()
