#!/usr/bin/env python3
"""Build a deterministic 11-second timeline covering map, model-blueprint and noir scenes."""
from __future__ import annotations
import argparse
import json
from pathlib import Path

def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--voice", required=True, help="Silent or narration audio file to mux")
    parser.add_argument("--out", default="three-smoke-timeline.json")
    args = parser.parse_args()

    font = {
        "family": "Inter", "src": "fonts/Inter-Bold.ttf",
        "tracking": -1, "font_scale": 1, "size": 72, "outline": 3,
        "margin_v": 480, "wrap_chars": 22,
        "shadow": {"depth": 2, "color": "#000000"},
    }
    hand = {"family": "Caveat", "src": "fonts/Caveat.ttf", "scale": 1.0}
    timeline = {
        "canvas": {"w": 1080, "h": 1920, "fps": 30, "duration_s": 11.0},
        "explainer_profile": {
            "requested": "map3d", "recommended": "map3d",
            "treatment": "cinematic", "rendered": "map3d",
            "reason": "CI scene-renderer smoke test",
        },
        "fonts": {"headline_sans": font, "headline_hand": hand, "caption": font},
        "audio": {"voice": args.voice, "music": {"src": "", "gain_db": None, "duck": True}, "sfx": False},
        "segments": [
            {
                "id": "smoke_map", "start": 0.0, "end": 3.7,
                "type": "graphic_takeover", "graphic": "map3d",
                "payload": {
                    "type": "map3d", "kicker": "MAP 3D // RENDER TEST",
                    "title": "A route across raised terrain",
                    "title_lines": ["A route across", "raised terrain"],
                    "treatment": "cinematic",
                    "steps": [
                        {"text": "ORIGIN // PORT", "at": 0.8, "icon": "map-pin"},
                        {"text": "DESTINATION // ISLAND", "at": 2.5, "icon": "flag"},
                    ],
                },
                "pip": None,
            },
            {
                "id": "smoke_vehicle_blueprint", "start": 3.7, "end": 7.4,
                "type": "graphic_takeover", "graphic": "map3d",
                "payload": {
                    "type": "map3d", "kicker": "VEHICLE BLUEPRINT // RENDER TEST",
                    "title": "A tornado lifts a trailer",
                    "title_lines": ["A tornado lifts", "a trailer"],
                    "treatment": "cinematic",
                    "steps": [
                        {"text": "TORNADO", "at": 4.0, "icon": "wind"},
                        {"text": "TRAILER", "at": 4.7, "icon": "truck"},
                        {"text": "FLYING AIR", "at": 5.5, "icon": "arrow"},
                    ],
                    "visual_scene": {
                        "objects": [
                            {"id": "tornado", "kind": "tornado", "label": "tornado", "side": "left", "at": 4.0},
                            {"id": "trailer", "kind": "trailer", "label": "semi-truck trailer", "side": "center", "at": 4.7},
                            {"id": "air", "kind": "wind", "label": "air", "side": "right", "at": 5.5},
                        ],
                        "connections": [
                            {"from": "trailer", "to": "air", "relation": "moves_to"},
                        ],
                        "actions": [
                            {"at": 4.2, "target": "tornado", "action": "rotate"},
                            {"at": 5.5, "target": "trailer", "action": "rise"},
                        ],
                    },
                },
                "pip": None,
            },
            {
                "id": "smoke_noir", "start": 7.4, "end": 11.0,
                "type": "graphic_takeover", "graphic": "noir3d",
                "payload": {
                    "type": "noir3d", "kicker": "NOIR 3D // RENDER TEST",
                    "title": "The evidence room",
                    "title_lines": ["The evidence room"],
                    "treatment": "noir",
                    "steps": [
                        {"text": "SERVER LOGS", "at": 7.8, "icon": "eye"},
                        {"text": "DOCUMENT TRAIL", "at": 9.2, "icon": "file"},
                    ],
                },
                "pip": None,
            },
        ],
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
