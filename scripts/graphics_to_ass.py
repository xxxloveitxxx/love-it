#!/usr/bin/env python3
"""Compile a graphics plan into ASS drawing events.

Usage: graphics_to_ass.py captions.ass plan.json out.ass

Graphics are plain libass vector drawings, so they ride along in the same
subtitle burn as the captions: no extra pass, no extra encode. They are
inserted before the caption events, so a caption always wins an overlap.

Plan format is whatever graphics_plan.py wrote: slots in output pixels plus
items with type/start/end/slot/text/color/motion.
"""
from __future__ import annotations

import json
import re
import sys

TYPES = ("stat", "callout", "arrow", "progress", "title")


def ass_time(sec: float) -> str:
    cs = int(round(max(sec, 0.0) * 100))
    h, cs = divmod(cs, 360000)
    m, cs = divmod(cs, 6000)
    s, cs = divmod(cs, 100)
    return f"{h}:{m:02}:{s:02}.{cs:02}"


def ass_color(hex_color: str) -> str:
    """#RRGGBB -> &HBBGGRR& (ASS stores colours as BGR)."""
    m = re.fullmatch(r"#?([0-9a-fA-F]{6})", hex_color or "")
    if not m:
        return "&HFFFFFF&"
    r, g, b = m.group(1)[0:2], m.group(1)[2:4], m.group(1)[4:6]
    return f"&H{b}{g}{r}&".upper()


def text_size(text: str, w: int, h: int, fill: float) -> int:
    """Rough fit: bold sans glyphs average ~0.55em wide."""
    n = max(1, len(text))
    return max(18, int(min(h * fill, (w * 0.88) / (0.55 * n))))


def wrap(text: str, max_chars: int) -> list[str]:
    lines, cur = [], ""
    for word in text.split():
        trial = f"{cur} {word}".strip()
        if cur and len(trial) > max_chars:
            lines.append(cur)
            cur = word
        else:
            cur = trial
    if cur:
        lines.append(cur)
    return lines or [""]


def motion(kind: str, x: int, y: int, w: int, h: int) -> str:
    if kind == "slide-left":
        return f"\\move({x + w + 80},{y},{x},{y},0,220)"
    if kind == "slide-right":
        return f"\\move({x - w - 80},{y},{x},{y},0,220)"
    if kind == "fade":
        return "\\fad(150,150)"
    cx, cy = x + w // 2, y + h // 2
    return f"\\org({cx},{cy})\\fscx20\\fscy20\\t(0,160,\\fscx100\\fscy100)"


def rect(x: int, y: int, w: int, h: int) -> str:
    return f"m 0 0 l {w} 0 {w} {h} 0 {h}"


def arrow_shape(length: int, thick: int, head: int) -> str:
    """Horizontal arrow, tail at 0, tip at length."""
    t, hs = thick / 2, head / 2
    shaft = length - head
    return (f"m 0 {-t:.1f} l {shaft} {-t:.1f} l {shaft} {-hs:.1f} l {length} 0 "
            f"l {shaft} {hs:.1f} l {shaft} {t:.1f} l 0 {t:.1f}")


def events(plan: dict) -> list[str]:
    slots = plan.get("slots", {})
    dur = float(plan.get("duration", 0))
    out: list[str] = []

    def emit(start: float, end: float, tags: str, text: str) -> None:
        out.append(f"Dialogue: 0,{ass_time(start)},{ass_time(end)},Default,,0,0,0,,{{{tags}}}{text}")

    for it in plan.get("items", []):
        kind = it.get("type")
        if kind not in TYPES:
            continue
        try:
            start, end = float(it["start"]), float(it["end"])
        except (KeyError, TypeError, ValueError):
            continue
        if end <= start:
            continue
        slot = it.get("slot")
        move = motion(it.get("motion", "pop"), *slots.get(slot, [0, 0, 0, 0])) \
            if slot in slots else ""

        if kind == "progress":
            width = slots.get("top-right", [0, 0, 1080, 0])
            w = width[0] + width[2] if width[2] else 1080
            fill = ass_color(it.get("color", "#FFD400"))
            emit(0, max(dur, end),
                 f"\\an7\\pos(0,0)\\org(0,0)\\p1\\bord0\\shad0\\1c{fill}\\1a&H30&"
                 f"\\fscx0\\t(0,{int(dur * 1000)},\\fscx100)",
                 rect(0, 0, w, max(6, 1920 // 200)))
            continue

        if slot not in slots:
            continue
        x, y, w, h = slots[slot]

        if kind == "arrow":
            fill = ass_color(it.get("color", "#FFD400"))
            side = "right" if x + w // 2 < 1080 // 2 else "left"
            length = max(60, int(w * 0.45))
            thick, head = max(10, h // 8), max(24, h // 3)
            if side == "right":
                ax, ay = x + w + 20, y + h // 2
                shape = arrow_shape(length, thick, head)
            else:
                ax, ay = x - 20 - length, y + h // 2
                shape = arrow_shape(length, thick, head)
            emit(start, end,
                 f"\\an7\\pos({ax},{ay})\\p1\\bord0\\shad0\\1c{fill}{move}",
                 shape)
            continue

        if kind == "title":
            # A dark band with the hook on it, above the speaker's head.
            emit(start, end,
                 f"\\an7\\pos({x},{y})\\p1\\bord0\\shad0\\1c&H000000&\\1a&H50&{move}",
                 rect(0, 0, w, h))
            pad = max(24, w // 20)
            size = 64
            while size > 34:
                lines = wrap(it.get("text", ""), int((w - 2 * pad) / (0.55 * size)))
                if len(lines) <= 2:
                    break
                size -= 4
            emit(start, end,
                 f"\\an5\\pos({x + w // 2},{y + h // 2})\\fs{size}\\b1\\bord0\\shad0"
                 f"\\1c&HFFFFFF&\\q2{move}",
                 "\\N".join(lines))
            continue

        if kind == "stat":
            fill = ass_color(it.get("color", "#FFD400"))
            size = text_size(it.get("text", ""), w, h, 0.72)
            emit(start, end,
                 f"\\an7\\pos({x},{y})\\p1\\bord0\\shad0\\1c{fill}{move}",
                 rect(0, 0, w, h))
            emit(start, end,
                 f"\\an5\\pos({x + w // 2},{y + h // 2})\\fs{size}\\b1\\bord0\\shad0"
                 f"\\1c&H000000&{move}",
                 it.get("text", ""))
            continue

        if kind == "callout":
            bg = ass_color(it.get("bg", "#101010"))
            accent = ass_color(it.get("accent", "#FF3B30"))
            text_color = ass_color(it.get("color", "#FFFFFF"))
            pad = max(16, h // 5)
            emit(start, end,
                 f"\\an7\\pos({x},{y})\\p1\\bord0\\shad0\\1c{bg}\\1a&H20&{move}",
                 rect(0, 0, w, h))
            emit(start, end,
                 f"\\an7\\pos({x},{y})\\p1\\bord0\\shad0\\1c{accent}{move}",
                 rect(0, 0, max(8, h // 8), h))
            size = text_size(it.get("text", ""), w - 2 * pad, h, 0.56)
            emit(start, end,
                 f"\\an4\\pos({x + pad + max(8, h // 8)},{y + h // 2})\\fs{size}\\b1"
                 f"\\bord0\\shad0\\1c{text_color}{move}",
                 it.get("text", ""))

    return out


def merge(captions: str, graphic_events: list[str], dst: str) -> None:
    with open(captions, encoding="utf-8", errors="replace") as fh:
        lines = fh.read().splitlines()
    at = None
    in_events = False
    for i, line in enumerate(lines):
        if line.strip().lower() == "[events]":
            in_events = True
            continue
        if in_events and line.lower().startswith("format:"):
            at = i + 1
    if at is None:
        lines.extend(["[Events]",
                      "Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text"])
        at = len(lines)
    lines[at:at] = graphic_events
    with open(dst, "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines) + "\n")


def main() -> None:
    captions, plan_path, dst = sys.argv[1], sys.argv[2], sys.argv[3]
    with open(plan_path, encoding="utf-8") as fh:
        plan = json.load(fh)
    evs = events(plan)
    merge(captions, evs, dst)
    print(f"graphics: {len(plan.get('items', []))} items, {len(evs)} ASS events",
          file=sys.stderr)


if __name__ == "__main__":
    main()
