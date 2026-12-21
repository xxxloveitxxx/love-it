#!/usr/bin/env python3
"""Plan on-screen graphics for a short from word timings.

Usage: graphics_plan.py words.json graphics.json

Two planners, same output format:

  * rules (default) - numbers become stat cards, exclamations become callouts,
    plus an optional progress bar. Deterministic, no network.
  * GRAPHICS_LLM=1 - an OpenAI-compatible chat endpoint picks the moments and
    fills the same schema. Anything invalid, missing or slow falls back to the
    rules, so a dead API can never break a render.

Slots are computed here, never by the model: the planner hands the model named
places that already respect the caption band and the platform's UI chrome, and
the renderer uses the same rectangles.

Env: DUR, OUT_W, OUT_H, MARGIN_V, GRAPHICS_MAX, GRAPHICS_SAFE,
     GRAPHICS_PROGRESS, GRAPHICS_LLM, GRAPHICS_LLM_MODEL,
     GRAPHICS_LLM_BASE_URL, GRAPHICS_LLM_KEY
"""
from __future__ import annotations

import json
import os
import re
import sys
import urllib.error
import urllib.request

E = os.environ.get


def f(name: str, default: str) -> str:
    v = E(name)
    return default if v is None or v == "" else v


DUR = float(f("DUR", "60"))
OUT_W = int(f("OUT_W", "1080"))
OUT_H = int(f("OUT_H", "1920"))
MARGIN_V = int(f("MARGIN_V", "480"))
LIMIT = int(f("GRAPHICS_MAX", "6"))
SAFE = f("GRAPHICS_SAFE", "reels")
PROGRESS = f("GRAPHICS_PROGRESS", "1") == "1"
USE_LLM = f("GRAPHICS_LLM", "0") == "1"
LLM_MODEL = f("GRAPHICS_LLM_MODEL", "gpt-4o-mini")
LLM_URL = f("GRAPHICS_LLM_BASE_URL", "https://api.openai.com/v1").rstrip("/")
LLM_KEY = f("GRAPHICS_LLM_KEY", "")
LLM_TIMEOUT = float(f("GRAPHICS_LLM_TIMEOUT", "120"))
# The hook, drawn once at the top for the first seconds. Slots below the safe
# area cover a talking head; a headline in the band above it does not.
TITLE = f("GRAPHICS_TITLE", "").strip()[:64]
TITLE_HOLD = float(f("GRAPHICS_TITLE_HOLD", "5"))
MIN_HOLD = float(f("GRAPHICS_MIN_HOLD", "4"))

ACCENT = "#FFD400"
CALLOUT_BG = "#101010"
CALLOUT_ACCENT = "#FF3B30"

TYPES = ("stat", "callout", "arrow", "progress", "title")
MIN_DUR = 0.6
MAX_DUR = 6.0
MAX_TEXT = 40

# Fractions of the frame reserved for the app: action buttons on the right,
# the caption/UI strip at the bottom, the status bar at the top.
SAFE_AREAS = {
    "reels": (0.06, 0.12, 0.08, 0.22),
    "tiktok": (0.06, 0.14, 0.10, 0.24),
    "none": (0.03, 0.03, 0.03, 0.03),
}


def slots() -> dict[str, list[int]]:
    left, right, top, bottom = SAFE_AREAS.get(SAFE, SAFE_AREAS["reels"])
    x0, x1 = int(OUT_W * left), int(OUT_W * (1 - right))
    y0, y1 = int(OUT_H * top), int(OUT_H * (1 - bottom))
    w = min(int(OUT_W * 0.44), x1 - x0)
    h = int(OUT_H * 0.10)
    side = min(int(OUT_W * 0.38), x1 - x0)
    # Captions are bottom-anchored at MARGIN_V; keep graphics clear of them.
    caption_top = OUT_H - MARGIN_V - 220
    lower_h = h
    lower_y = min(caption_top - 20 - lower_h, y1 - lower_h)
    head_h = int(OUT_H * 0.105)
    return {
        "headline": [x0, int(OUT_H * 0.045), x1 - x0, head_h],
        "top-left": [x0, y0, w, h],
        "top-center": [(OUT_W - w) // 2, y0, w, h],
        "top-right": [x1 - w, y0, w, h],
        "mid-left": [x0, int(OUT_H * 0.30), side, h],
        "mid-right": [x1 - side, int(OUT_H * 0.30), side, h],
        "lower-third": [x0 + int(OUT_W * 0.06), max(y0, lower_y), int(OUT_W * 0.56), lower_h],
    }


def clean(text: str) -> str:
    text = re.sub(r"[{}\\]", "", text)
    return re.sub(r"\s+", " ", text).strip()


def load_words(path: str) -> list[dict]:
    with open(path, encoding="utf-8") as fh:
        raw = json.load(fh)
    out = []
    for w in raw:
        try:
            s, e = float(w["s"]), float(w["e"])
        except (KeyError, TypeError, ValueError):
            continue
        text = clean(str(w.get("w", "")))
        if text and e > s:
            out.append({"w": text, "s": max(0.0, s), "e": min(DUR, e)})
    return sorted(out, key=lambda w: w["s"])


def rules(words: list[dict]) -> list[dict]:
    items: list[dict] = []
    units = {"%", "x", "k", "billion", "million", "thousand", "percent", "dollars", "usd"}
    # Not the top corners: a vertical crop of a talking head puts the head
    # there, and a yellow card across the speaker's forehead is what the
    # reviews keep picking on. The lower third is the part of the frame that
    # is reliably just shirt and microphone.
    sides = ["lower-third"]

    # The headline owns the top band while it is up: a number card there is
    # what puts a yellow box over the speaker's face in the first seconds.
    title_end = 0.0
    if TITLE:
        title_end = round(min(DUR, TITLE_HOLD), 2)
        items.append({
            "type": "title", "start": 0.0, "end": title_end, "slot": "headline",
            "text": clean(TITLE), "color": "#FFFFFF", "motion": "fade",
        })

    for i, w in enumerate(words):
        if w["s"] < title_end:
            continue
        if not re.search(r"\d", w["w"]):
            continue
        text = w["w"].rstrip(".,;:")
        if i + 1 < len(words) and words[i + 1]["w"].lower().strip(".,;:") in units:
            if words[i + 1]["s"] - w["e"] < 0.3:
                text = f"{text} {words[i + 1]['w'].rstrip('.,;:')}"
        start = max(0.0, w["s"] - 0.15)
        items.append({
            "type": "stat", "start": round(start, 2),
            "end": round(min(DUR, max(w["e"] + 2.0, start + MIN_HOLD)), 2),
            "slot": sides[len(items) % len(sides)], "text": text,
            "color": ACCENT, "motion": "pop",
        })

    for i, w in enumerate(words):
        if not w["w"].endswith("!") or w["s"] < title_end:
            continue
        lo = max(0, i - 2)
        text = " ".join(x["w"].rstrip("!.,;:") for x in words[lo:i + 1])
        items.append({
            "type": "callout", "start": round(w["s"], 2),
            "end": round(min(DUR, max(w["e"] + 1.6, w["s"] + MIN_HOLD)), 2),
            "slot": "lower-third", "text": text,
            "color": "#FFFFFF", "accent": CALLOUT_ACCENT, "motion": "slide-left",
        })

    if PROGRESS:
        items.append({"type": "progress", "start": 0.0, "end": round(DUR, 2),
                      "slot": "progress", "color": ACCENT})
    return items


def prompt(words: list[dict], slot_names: list[str]) -> list[dict]:
    lines = "\n".join(f"{w['s']:6.2f} {w['w']}" for w in words)
    return [
        {
            "role": "system",
            "content": (
                "You place graphics on vertical short-form video (1080x1920). "
                "Reply with JSON only, no prose."
            ),
        },
        {
            "role": "user",
            "content": (
                f"Transcript with word start times (seconds), clip length {DUR:.1f}s.\n\n"
                f"{lines}\n\n"
                "Pick the few moments worth a graphic. Use only these slots: "
                f"{', '.join(slot_names)}.\n"
                'Reply as {"items":[{"type":"stat|callout|arrow",'
                '"start":0.0,"end":0.0,"slot":"...","text":"...",'
                '"color":"#RRGGBB","motion":"pop|slide-left|slide-right|fade"}]}.\n'
                f"At most {LIMIT} items. Each lasts {MIN_DUR}-{MAX_DUR}s. "
                f"Text is at most {MAX_TEXT} characters. "
                "stat = a number worth calling out, callout = a short phrase, "
                "arrow = point at the speaker. Leave text empty for arrow. "
                "Do not stack two items in the same slot at the same time."
            ),
        },
    ]


def ask_llm(words: list[dict], slot_names: list[str]) -> list[dict] | None:
    body = json.dumps({
        "model": LLM_MODEL,
        "temperature": 0,
        "response_format": {"type": "json_object"},
        "messages": prompt(words, slot_names),
    }).encode()
    req = urllib.request.Request(
        f"{LLM_URL}/chat/completions", data=body, method="POST",
        headers={"Content-Type": "application/json",
                 "Authorization": f"Bearer {LLM_KEY}"},
    )
    try:
        with urllib.request.urlopen(req, timeout=LLM_TIMEOUT) as resp:
            payload = json.load(resp)
        content = payload["choices"][0]["message"]["content"]
        content = re.sub(r"^```(?:json)?|```$", "", content.strip(), flags=re.M)
        items = json.loads(content).get("items")
        if not isinstance(items, list):
            raise ValueError("no items list")
        return items
    except (urllib.error.URLError, OSError, ValueError, KeyError, TypeError) as exc:
        print(f"graphics: LLM planning failed ({exc}); using rules", file=sys.stderr)
        return None


def sanitize(items: list[dict], rects: dict[str, list[int]]) -> list[dict]:
    kept: list[dict] = []
    for it in items:
        if not isinstance(it, dict) or it.get("type") not in TYPES:
            continue
        slot = it.get("slot")
        if slot != "progress" and slot not in rects:
            continue
        try:
            start = float(it.get("start", 0))
            end = float(it.get("end", 0))
        except (TypeError, ValueError):
            continue
        start = min(max(start, 0.0), DUR)
        end = min(max(end, start), DUR)
        if end - start < MIN_DUR:
            end = min(DUR, start + MIN_DUR)
        if end - start > MAX_DUR:
            end = start + MAX_DUR
        # A card that only fits because the clip ends is a flash, not a beat.
        floor = 2.0 if it["type"] in ("stat", "callout", "title") else MIN_DUR / 2
        if end - start < floor:
            continue
        text = clean(str(it.get("text", "")))[:MAX_TEXT if it["type"] != "title" else 64]
        if it["type"] in ("stat", "callout", "title") and not text:
            continue
        item = {"type": it["type"], "start": round(start, 2), "end": round(end, 2),
                "slot": slot, "text": text}
        for key in ("color", "accent", "motion"):
            if isinstance(it.get(key), str) and it[key].strip():
                item[key] = it[key].strip()
        if it["type"] == "stat" and "color" not in item:
            item["color"] = ACCENT
        if it["type"] == "arrow" and "color" not in item:
            item["color"] = ACCENT
        if it["type"] == "callout":
            item.setdefault("color", "#FFFFFF")
            item.setdefault("accent", CALLOUT_ACCENT)
        if it["type"] != "progress" and "motion" not in item:
            item["motion"] = "pop"
        if it["type"] == "progress":
            item["start"], item["end"] = 0.0, round(DUR, 2)
        if it["type"] == "title":
            item["slot"] = "headline"
        kept.append(item)

    # One item per slot at a time; the earlier one wins. While the headline
    # is up nothing else shares the top of the frame.
    kept.sort(key=lambda i: (i["start"], -i["end"]))
    title_end = max((i["end"] for i in kept if i["type"] == "title"), default=0.0)
    out: list[dict] = []
    busy: dict[str, float] = {}
    busy_until = 0.0
    for it in kept:
        if it["type"] == "progress":
            out.append(it)
            continue
        if it["type"] != "title" and it["start"] < title_end:
            continue
        # One card at a time: two yellow boxes at once is the clutter the
        # reviewers keep calling out.
        if it["start"] < busy_until - 0.01 or busy.get(it["slot"], -1) > it["start"]:
            continue
        busy[it["slot"]] = it["end"]
        busy_until = max(busy_until, it["end"])
        out.append(it)

    out.sort(key=lambda i: (i["start"], i["slot"]))
    progress = [i for i in out if i["type"] == "progress"]
    rest = [i for i in out if i["type"] != "progress"][:LIMIT]
    return progress + rest


def main() -> None:
    src, dst = sys.argv[1], sys.argv[2]
    words = load_words(src)
    if not words:
        print("graphics: no word timings; writing an empty plan", file=sys.stderr)

    rects = slots()
    items: list[dict] = []
    if USE_LLM and LLM_KEY and words:
        got = ask_llm(words, list(rects))
        if got:
            items = sanitize(got, rects)
            if items:
                print(f"graphics: LLM planned {len(items)} items", file=sys.stderr)
    if not items:
        items = sanitize(rules(words), rects)
        print(f"graphics: rules planned {len(items)} items", file=sys.stderr)

    plan = {"version": 1, "duration": round(DUR, 3), "safe": SAFE,
            "slots": rects, "items": items}
    with open(dst, "w", encoding="utf-8") as fh:
        json.dump(plan, fh, indent=1)
    for it in items:
        print(f"  {it['type']:8s} {it['start']:6.2f}-{it['end']:6.2f} "
              f"{it['slot']:12s} {it.get('text', '')}", file=sys.stderr)


if __name__ == "__main__":
    main()
