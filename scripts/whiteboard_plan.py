#!/usr/bin/env python3
"""Turn an existing explainer scene into a whiteboard takeover payload.

The scene is the one `explain_plan.py` already produced: its rows carry the
absolute `at` seconds taken from the Whisper word boundaries. This module
only chooses geometry and ink; it never invents a second timing source.

TAKEOVER_STYLE:
  auto       whiteboard for a comparison/argument/2x2 matrix (tree, bars),
             flowchart for a sequence (flow), gauge for a fill
  whiteboard force a whiteboard for tree/flow/bars (fill falls back to gauge)
  flowchart  keep the existing flowchart mapping
  gauge      keep the existing gauge mapping for a fill, flowchart otherwise
"""
from __future__ import annotations

import math
import os

INK = "#1C1C1C"
ACCENTS = ("#2563EB", "#EA580C", "#16A34A", "#DC2626", "#FACC15")
TOP, BOTTOM = 500, 1230


def _f(name: str, default: str) -> str:
    v = os.environ.get(name)
    return default if v is None or v == "" else v


def style() -> str:
    value = _f("TAKEOVER_STYLE", "auto").strip().lower()
    return value if value in ("auto", "flowchart", "gauge", "whiteboard") else "auto"


def _box(x: float, y: float, w: float, h: float, seed: int = 0, r: float = 14) -> str:
    """A slightly imperfect rounded rectangle, in 1080x1920 units."""
    wob = math.sin(seed * 1.7) * 1.8
    x, y, w, h = x + wob, y - wob, w, h
    r = min(r, w / 4, h / 4)
    return (
        f"M {x + r:.1f} {y:.1f} L {x + w - r:.1f} {y + wob:.1f} "
        f"Q {x + w:.1f} {y:.1f} {x + w:.1f} {y + r:.1f} "
        f"L {x + w - wob:.1f} {y + h - r:.1f} "
        f"Q {x + w:.1f} {y + h:.1f} {x + w - r:.1f} {y + h:.1f} "
        f"L {x + r:.1f} {y + h - wob:.1f} "
        f"Q {x:.1f} {y + h:.1f} {x:.1f} {y + h - r:.1f} "
        f"L {x + wob:.1f} {y + r:.1f} "
        f"Q {x:.1f} {y:.1f} {x + r:.1f} {y:.1f} Z"
    )


def _line(x1: float, y1: float, x2: float, y2: float, seed: int = 0) -> str:
    mx, my = (x1 + x2) / 2, (y1 + y2) / 2
    bow = math.sin(seed * 2.1) * 3.0
    return f"M {x1:.1f} {y1:.1f} Q {mx + bow:.1f} {my - bow:.1f} {x2:.1f} {y2:.1f}"


def _arrow(x1: float, y1: float, x2: float, y2: float, seed: int = 0) -> str:
    line = _line(x1, y1, x2, y2, seed)
    # Two short strokes make the arrowhead part of the same drawPath.
    ang = math.atan2(y2 - y1, x2 - x1)
    a = 0.55
    l = 20
    ax1, ay1 = x2 - l * math.cos(ang - a), y2 - l * math.sin(ang - a)
    ax2, ay2 = x2 - l * math.cos(ang + a), y2 - l * math.sin(ang + a)
    return f"{line} M {ax1:.1f} {ay1:.1f} L {x2:.1f} {y2:.1f} L {ax2:.1f} {ay2:.1f}"


def _clamp(v: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, v))


def _at(value, span_start: float, span_end: float, offset: float = 0.0) -> float:
    try:
        t = float(value)
    except (TypeError, ValueError):
        t = span_start
    t = t + offset if t > 0 else span_start + offset
    return round(_clamp(t, span_start + 0.05, max(span_start + 0.05, span_end - 0.25)), 3)


def _path(d: str, at: float, draw: float = 0.65, label: str = "") -> dict:
    item = {"d": d, "stroke": INK, "width": 6, "at": _clamp(at, 0, 10_000),
            "draw_dur": max(0.2, min(1.4, draw))}
    if label:
        item["label"] = label
    return item


def _cutout(x: float, y: float, w: float, h: float, text: str, at: float) -> dict:
    return {"rect": [int(round(x)), int(round(y)), int(round(w)), int(round(h))],
            "text": str(text or ""), "at": round(at, 3)}


def _title_paths(span_start: float, span_end: float, on: bool) -> list[dict]:
    if not on:
        return []
    # A quick underline under the handwritten title.
    return [_path("M 84 372 C 240 360 460 364 650 370", _at(span_start, span_start, span_end, 0.12), 0.45)]


def _flow(scene: dict, span_start: float, span_end: float) -> dict:
    rows = [r for r in (scene.get("steps") or []) if isinstance(r, dict)][:4]
    if len(rows) < 2:
        return {}
    n = len(rows)
    gap = 34 if n > 2 else 50
    h = min(158, (BOTTOM - TOP - (n - 1) * gap) / n)
    paths, accents, cutouts = [], [], []
    for i, row in enumerate(rows):
        y = TOP + i * (h + gap)
        at = _at(row.get("at"), span_start, span_end)
        color = ACCENTS[i % len(ACCENTS)]
        paths.append(_path(_box(132, y, 816, h, i), _at(at, span_start, span_end, -0.18), 0.62))
        cutouts.append(_cutout(174, y + 22, 732, h - 44,
                               str(row.get("text", "") or ""), _at(at, span_start, span_end, 0.18)))
        accents.append({"d": f"M 174 {y + h - 22:.1f} L {300 + (i % 2) * 26} {y + h - 22:.1f}",
                        "color": color, "at": _at(at, span_start, span_end, 0.55)})
        if i:
            py = TOP + (i - 1) * (h + gap) + h
            accents.append({"d": _arrow(540, py + 6, 540, y - 10, i),
                            "color": color, "at": _at(at, span_start, span_end, -0.38)})
    return {"paths": paths, "accents": accents, "cutouts": cutouts}


def _tree(scene: dict, span_start: float, span_end: float) -> dict:
    nodes = [r for r in (scene.get("nodes") or []) if isinstance(r, dict)][:4]
    if len(nodes) < 2:
        return {}
    paths, accents, cutouts = [], [], []
    center = str(scene.get("center", "") or scene.get("title", "") or "the idea")
    cx0, cy0, cw, ch = 340, 540, 400, 112
    paths.append(_path(_box(cx0, cy0, cw, ch, 7), _at(span_start, span_start, span_end, 0.25), 0.6))
    cutouts.append(_cutout(cx0 + 24, cy0 + 20, cw - 48, ch - 40, center,
                            _at(span_start, span_start, span_end, 0.45)))
    # Two columns, two rows at most: a 2x2 argument matrix.
    slots = [(110, 790), (610, 790), (110, 1010), (610, 1010)]
    for i, row in enumerate(nodes):
        at = _at(row.get("at"), span_start, span_end)
        x, y = slots[i]
        w, h = 360, 190
        color = ACCENTS[i % len(ACCENTS)]
        # Connector: centre bottom to a point above the node.
        accents.append({"d": _arrow(540, cy0 + ch + 4, x + w / 2, y - 10, i + 2),
                        "color": color, "at": _at(at, span_start, span_end, -0.4)})
        paths.append(_path(_box(x, y, w, h, i + 11), at, 0.58))
        cutouts.append(_cutout(x + 20, y + 20, w - 40, h - 40,
                               str(row.get("text", "") or ""), _at(at, span_start, span_end, 0.16)))
        accents.append({"d": f"M {x + 24} {y + h - 18:.1f} L {x + 110 + (i % 2) * 20} {y + h - 18:.1f}",
                        "color": color, "at": _at(at, span_start, span_end, 0.55)})
    return {"paths": paths, "accents": accents, "cutouts": cutouts}


def _bars(scene: dict, span_start: float, span_end: float) -> dict:
    items = [r for r in (scene.get("items") or []) if isinstance(r, dict)][:4]
    if len(items) < 2:
        return {}
    n = len(items)
    gap = 34
    h = min(210, (BOTTOM - 560 - (n - 1) * gap) / n)
    paths, accents, cutouts = [], [], []
    top = 560
    for i, row in enumerate(items):
        y = top + i * (h + gap)
        at = _at(row.get("at"), span_start, span_end)
        color = ACCENTS[i % len(ACCENTS)]
        try:
            value = float(row.get("value", 0) or 0)
            topv = float(row.get("max", value) or value or 1)
        except (TypeError, ValueError):
            value, topv = 0, 1
        label = str(row.get("text", "") or "")
        if value:
            label = f"{label}  {value:g}"
        paths.append(_path(_box(110, y, 860, h, i + 17), _at(at, span_start, span_end, -0.18), 0.58))
        cutouts.append(_cutout(148, y + 16, 784, h - 62, label,
                               _at(at, span_start, span_end, 0.16)))
        # A hand-drawn comparison bar under the label.
        frac = _clamp(value / topv if topv else 0, 0, 1)
        accents.append({"d": _line(170, y + h - 28, 170 + 620 * frac, y + h - 28, i),
                        "color": color, "at": _at(at, span_start, span_end, 0.5)})
    return {"paths": paths, "accents": accents, "cutouts": cutouts}


def build_payload(scene: dict, span_start: float, span_end: float) -> dict | None:
    kind = str(scene.get("type", "") or "").lower()
    if kind == "flow":
        body = _flow(scene, span_start, span_end)
    elif kind == "tree":
        body = _tree(scene, span_start, span_end)
    elif kind == "bars":
        body = _bars(scene, span_start, span_end)
    else:
        return None
    if not body:
        return None
    title = str(scene.get("title", "") or "")
    payload = {
        "type": "whiteboard",
        "kicker": str(scene.get("kicker", "") or "").upper(),
        "title": title,
        "title_underline": True,
        "paths": _title_paths(span_start, span_end, True) + body["paths"],
        "accents": body["accents"],
        "cutouts": body["cutouts"],
    }
    if scene.get("title_lines"):
        payload["title_lines"] = scene["title_lines"]
    return payload


def graphic_for(kind: str, scene: dict, span_start: float = 0.0,
                span_end: float = 1.0) -> tuple[str, dict | None]:
    """Return (graphic kind, whiteboard payload or None)."""
    kind = str(kind or "").lower()
    mode = style()
    if mode == "flowchart":
        return _legacy_graphic(kind), None
    if mode == "gauge":
        return _legacy_graphic(kind), None
    wants = kind in ("tree", "flow", "bars")
    if mode == "auto":
        wants = kind in ("tree", "bars")
    if wants:
        payload = build_payload(scene, span_start, span_end)
        if payload:
            return "whiteboard", payload
    return _legacy_graphic(kind), None


def _legacy_graphic(kind: str) -> str:
    if kind == "fill":
        return "gauge"
    if kind == "bars":
        return "stat"
    return "flowchart"
