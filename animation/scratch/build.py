#!/usr/bin/env python3
"""/scratch: render a generated scene spec to a 1080x1920 mp4 (HyperFrames).

No topical template: the animation is described by the spec (elements, layout,
motion, timing) and drawn by runtime.html. Specs come from scripts/gen_scene_specs.py
(NVIDIA NIM, or a deterministic fallback), so each beat is authored for its content.

    python3 build.py <spec.json> [--snap 1.5,3.2]
"""
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "kit"))
import anim  # noqa: E402

DEFAULTS = {"duration": 4.0, "bg": "#0a0a0f", "accent": "#ffd400", "elements": []}
TYPES = {"text", "rect", "bar", "circle", "dot", "line"}
ANIMS = {"fade", "rise", "drop", "slide", "scale", "wipe", "grow", "draw", "pop"}
MAX_ELEMENTS = 16
MAX_TEXT = 90


def _is_color(v) -> bool:
    return isinstance(v, str) and (v.startswith("#") or v.startswith("rgb") or v in ("none", "white", "black"))


def validate(spec: dict) -> list[str]:
    """Return a list of human-readable problems (empty = valid)."""
    errs: list[str] = []
    dur = spec.get("duration")
    if not isinstance(dur, (int, float)) or not 0.5 <= float(dur) <= 12:
        errs.append("duration must be a number from 0.5 to 12")
    bg = spec.get("bg")
    if isinstance(bg, dict):
        if not (_is_color(bg.get("from")) and _is_color(bg.get("to", bg.get("from")))):
            errs.append("bg.from/bg.to must be colours")
    elif not _is_color(bg):
        errs.append("bg must be a colour or {from,to}")
    if not _is_color(spec.get("accent", "#ffd400")):
        errs.append("accent must be a colour")
    els = spec.get("elements")
    if not isinstance(els, list) or not 1 <= len(els) <= MAX_ELEMENTS:
        errs.append(f"elements must be a list of 1..{MAX_ELEMENTS}")
        return errs
    for i, e in enumerate(els):
        if not isinstance(e, dict):
            errs.append(f"element {i} is not an object")
            continue
        if e.get("type") not in TYPES:
            errs.append(f"element {i}: type must be one of {sorted(TYPES)}")
        if "anim" in e and e["anim"] not in ANIMS:
            errs.append(f"element {i}: anim must be one of {sorted(ANIMS)}")
        if e.get("type") == "text":
            text = e.get("text")
            lines = text if isinstance(text, list) else str(text or "").split("\n")
            if not lines or not any(str(x).strip() for x in lines):
                errs.append(f"element {i}: text is empty")
            joined = " ".join(str(x) for x in lines)
            if len(joined) > MAX_TEXT:
                errs.append(f"element {i}: text is longer than {MAX_TEXT} characters")
        for key in ("x", "y", "x1", "y1", "x2", "y2", "w", "h", "r", "radius", "size",
                    "weight", "delay", "dur", "sw", "tracking"):
            if key in e and not isinstance(e[key], (int, float)):
                errs.append(f"element {i}: {key} must be a number")
        if "color" in e and not _is_color(e["color"]):
            errs.append(f"element {i}: color must be a colour")
    return errs


def check(spec: dict) -> None:
    errs = validate(spec)
    if errs:
        sys.exit("spec: " + "; ".join(errs))


if __name__ == "__main__":
    anim.build(HERE / "runtime.html", DEFAULTS,
               duration=lambda s: float(s.get("duration", 4.0)), check=check)
