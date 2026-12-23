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
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import caption_text as ct  # noqa: E402  (same directory, no package here)

TYPES = ("stat", "callout", "arrow", "progress", "title")

E = os.environ.get


def f(name: str, default: str) -> str:
    v = E(name)
    return default if v is None or v == "" else v


# The headline is drawn as one sans line with a single handwritten, yellow
# word. Defaults are the Phase-0 look; emit_timeline.py copies the same values
# into timeline.json so the Remotion canvas matches this frame.
FONT_SANS = f("HEADLINE_FONT_SANS", "Inter")
_HAND_FONTS = {"caveat": "Caveat", "marker": "Permanent Marker",
               "permanent marker": "Permanent Marker"}
HAND_FONT = _HAND_FONTS.get(f("HEADLINE_HAND_FONT", "caveat").strip().lower(),
                            "Caveat")
HEADLINE_KEYWORD = f("HEADLINE_KEYWORD", "auto").strip().lower()
TRACKING = int(f("HEADLINE_TRACKING", "-2") or -2)
SHADOW = int(f("HEADLINE_SHADOW", "2") or 0)
OUTLINE = int(f("HEADLINE_OUTLINE", "1") or 0)
HEADLINE_COLOR = f("HEADLINE_COLOR", "#FFFFFF")
HEADLINE_KEYWORD_COLOR = f("HEADLINE_KEYWORD_COLOR", "#FFE100")
HEADLINE_SIZE = int(f("HEADLINE_SIZE", "64") or 64)
# Caveat has a smaller x-height than Inter: nudge the hand run so the one
# emphasised word reads at the same optical size as the sans line.
HAND_SCALE = float(f("HEADLINE_HAND_SCALE", "1.28") or 1.28)

HEADLINE_STYLE = "Headline"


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


def headline_style_line() -> str:
    """The Headline style: outline + shadow, never the BorderStyle=3 box."""
    return (f"Style: {HEADLINE_STYLE},{FONT_SANS},{HEADLINE_SIZE},"
            f"&H00FFFFFF,&H000000FF,&H00000000,&H00000000,"
            f"-1,0,0,0,100,100,{TRACKING},0,1,{OUTLINE},{SHADOW},5,0,0,0,1")


def _norm_word(word: str) -> str:
    return word.strip(".,;:!?\"'()").lower()


def headline_runs(line: str, emphasis: str, default_color: str,
                  emphasis_color: str, size: int) -> str:
    """One wrapped line, with the emphasis word switched to hand + yellow."""
    hand_size = max(1, int(round(size * HAND_SCALE)))
    out: list[str] = []
    for word in line.split():
        if emphasis and _norm_word(word) == _norm_word(emphasis):
            out.append(
                f"{{\\fn{HAND_FONT}\\b0\\fsp0\\fs{hand_size}\\c{emphasis_color}}}{word}"
                f"{{\\fn{FONT_SANS}\\b1\\fsp{TRACKING}\\fs{size}\\c{default_color}}}")
        else:
            out.append(word)
    return " ".join(out)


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

    def emit(start: float, end: float, tags: str, text: str,
             style: str = "Default") -> None:
        out.append(f"Dialogue: 0,{ass_time(start)},{ass_time(end)},{style},,0,0,0,,{{{tags}}}{text}")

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
        x, y, w, h = it.get("rect") or slots[slot]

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
            # A floating annotation: sans base, one handwritten yellow word,
            # no filled box. Layered shadows keep it legible over video.
            text = it.get("text", "")
            emphasis = it.get("emphasis_word")
            if emphasis is None:
                emphasis = "" if HEADLINE_KEYWORD == "off" else ct.emphasis_word(text)
            color = ass_color(it.get("color") or HEADLINE_COLOR)
            emph_color = ass_color(it.get("emphasis_color") or HEADLINE_KEYWORD_COLOR)
            pad = max(24, w // 20)
            size = int(it.get("size") or HEADLINE_SIZE)
            while size > 34:
                lines = wrap(text, int((w - 2 * pad) / (0.55 * size)))
                if len(lines) <= 2:
                    break
                size -= 4
            body = "\\N".join(
                headline_runs(line, emphasis, color, emph_color, size)
                for line in lines)
            shade = "\\N".join(
                headline_runs(line, emphasis, "&H000000&", "&H000000&", size)
                for line in lines)
            cx, cy = x + w // 2, y + h // 2
            common = f"\\an5\\fn{FONT_SANS}\\fs{size}\\b1\\fsp{TRACKING}\\q2"
            if SHADOW >= 2:
                emit(start, end,
                     f"\\pos({cx + 6},{cy + 9}){common}\\bord0\\shad0"
                     f"\\1c&H000000&\\alpha&H78&\\blur10{move}", shade,
                     HEADLINE_STYLE)
            if SHADOW >= 1:
                emit(start, end,
                     f"\\pos({cx + 3},{cy + 4}){common}\\bord0\\shad0"
                     f"\\1c&H000000&\\alpha&H55&\\blur4{move}", shade,
                     HEADLINE_STYLE)
            emit(start, end,
                 f"\\pos({cx},{cy}){common}\\bord{OUTLINE}\\shad{SHADOW}"
                 f"\\4c&H000000&\\1c{color}{move}", body, HEADLINE_STYLE)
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


def merge(captions: str, graphic_events: list[str], dst: str,
          extra_styles: tuple[str, ...] = ()) -> None:
    with open(captions, encoding="utf-8", errors="replace") as fh:
        lines = fh.read().splitlines()
    at = None
    style_at = None
    in_events = False
    in_styles = False
    for i, line in enumerate(lines):
        low = line.strip().lower()
        if low == "[events]":
            in_events = True
            in_styles = False
            continue
        if low == "[v4+ styles]":
            in_styles = True
            continue
        if in_styles and low.startswith("format:"):
            style_at = i + 1
            in_styles = False
        if in_events and line.lower().startswith("format:"):
            at = i + 1
    if at is None:
        lines.extend(["[Events]",
                      "Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text"])
        at = len(lines)
    if style_at is not None:
        lines[style_at:style_at] = list(extra_styles)
        at += len(extra_styles)
    lines[at:at] = graphic_events
    with open(dst, "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines) + "\n")


def main() -> None:
    captions, plan_path, dst = sys.argv[1], sys.argv[2], sys.argv[3]
    with open(plan_path, encoding="utf-8") as fh:
        plan = json.load(fh)
    evs = events(plan)
    merge(captions, evs, dst, extra_styles=(headline_style_line(),))
    print(f"graphics: {len(plan.get('items', []))} items, {len(evs)} ASS events",
          file=sys.stderr)


if __name__ == "__main__":
    main()
