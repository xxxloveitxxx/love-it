#!/usr/bin/env python3
"""Handoff from make_short.sh to emit_timeline.py.

make_short.sh exports the geometry and paths it used while producing the
pre-rendered talking-head clips; this script snapshots them next to those
clips as pipeline.json. emit_timeline.py is then a plain Python step that
turns words + graphics plan + this geometry into timeline.json.
"""
from __future__ import annotations

import hashlib
import json
import os
import sys
from pathlib import Path

E = os.environ.get

_HAND_FONTS = {"caveat": "Caveat", "marker": "Permanent Marker",
               "permanent marker": "Permanent Marker"}


def num(name: str, default: float = 0.0) -> float:
    try:
        return float(E(name, "") or default)
    except ValueError:
        return default


def file_fingerprint(value: str) -> dict | None:
    if not value:
        return None
    path = Path(value).resolve()
    if not path.is_file():
        return None
    stat = path.stat()
    return {"path": str(path), "size": stat.st_size, "mtime_ns": stat.st_mtime_ns}


def sha256_file(value: str) -> str | None:
    if not value or not Path(value).is_file():
        return None
    digest = hashlib.sha256()
    with open(value, "rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def main() -> None:
    duration = num("DUR")
    input_source = E("INPUT_SOURCE", "")
    input_words = E("INPUT_WORDS", "")
    payload = {
        "input": {
            "source": file_fingerprint(input_source),
            "start": num("INPUT_START"),
            "end": num("INPUT_END"),
            "words": file_fingerprint(input_words),
            "words_sha256": sha256_file(input_words),
        },
        "renderer": E("RENDERER", "ffmpeg"),
        "source": E("SRC_PATH", ""),
        "start": num("START"),
        "duration": round(duration, 3),
        "canvas": {"w": int(num("OUT_W", 1080)), "h": int(num("OUT_H", 1920)),
                   "fps": num("FPS", 30), "duration_s": round(duration, 3)},
        "crop": {
            "box_x": int(num("BOX_X")), "box_y": int(num("BOX_Y")),
            "box_w": int(num("BOX_W")), "box_h": int(num("BOX_H")),
            "crop_w": int(num("CROP_W")), "crop_h": int(num("CROP_H")),
            "crop_y": int(num("CROP_Y")), "max_x": int(num("MAX_X")),
        },
        "manifest": E("MANIFEST", ""),
        "graphics_plan": E("GRAPHICS_PLAN_PATH", ""),
        "words": E("WORDS_PATH", ""),
        "captions_ass": E("ASS_PATH", ""),
        "faces": E("FACES_PATH", ""),
        "shots": E("SHOTS_PATH", ""),
        "fonts": {
            "headline_sans": {"family": E("HEADLINE_FONT_SANS", "Inter"),
                              "src": "fonts/Inter-Bold.ttf",
                              "tracking": int(num("HEADLINE_TRACKING", -2)),
                              "font_scale": 0.828},
            "headline_hand": {"family": _HAND_FONTS.get(E("HEADLINE_HAND_FONT", "caveat").lower(), "Caveat"),
                              "src": "fonts/Caveat.ttf",
                              "scale": num("HEADLINE_HAND_SCALE", 1.28)},
            "caption": {"family": E("CAPTION_FONT", "DejaVu Sans"),
                        "src": "fonts/Inter-Bold.ttf",
                        "tracking": int(num("CAPTION_TRACKING", -1)),
                        "font_scale": 0.828,
                        "size": int(num("CAPTION_SIZE", 64)),
                        "outline": int(num("CAPTION_OUTLINE", 5)),
                        "margin_v": int(num("CAPTION_MARGIN_V", 225)),
                        "wrap_chars": int(num("WORD_MAX_CHARS", 24)),
                        "shadow": {"depth": int(num("CAPTION_SHADOW", 2)),
                                   "color": "#000000"}},
        },
        "headline": {
            "keyword": E("HEADLINE_KEYWORD", "auto"),
            "shadow": {"depth": int(num("HEADLINE_SHADOW", 2)),
                       "outline": int(num("HEADLINE_OUTLINE", 1)),
                       "color": "#000000"},
            "size": int(num("HEADLINE_SIZE", 64)),
            "color": E("HEADLINE_COLOR", "#FFFFFF"),
            "emphasis_color": E("HEADLINE_KEYWORD_COLOR", "#FFE100"),
        },
        "caption_grouping": {
            "max_words": int(num("WORDS_PER_PHRASE", 6)),
            "max_chars": int(num("WORD_MAX_CHARS", 24)),
            "pause": num("PHRASE_PAUSE", 0.35),
        },
        "emphasis": {"enabled": E("EMPHASIS", "0") == "1",
                     "punch": num("EMPHASIS_PUNCH", 0.08)},
        "audio": {
            "voice": os.path.join(E("CLIPS_DIR", "clips"), "voice.mp4"),
            "music": {"src": E("MUSIC_FILE", "") or "",
                      "gain_db": (-26 if E("MUSIC", "off") == "low" else -18)
                      if E("MUSIC", "off") in ("low", "normal") else None,
                      "duck": True},
            "sfx": E("SFX", "off") == "on",
        },
        "explain": {"enabled": E("EXPLAIN", "0") == "1",
                    "path": E("EXPLAIN_OUT", "explain.json")},
        "fonts_dir": E("FONT_DIR", "fonts"),
        "output": E("TIMELINE_OUT", "timeline.json"),
    }
    dst = E("PIPELINE_OUT", os.path.join(E("CLIPS_DIR", "clips"), "pipeline.json"))
    with open(dst, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, indent=1)
    print(f"pipeline manifest: {dst}", file=sys.stderr)


if __name__ == "__main__":
    main()
