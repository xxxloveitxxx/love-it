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

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import caption_text as ct  # noqa: E402  (same directory, no package here)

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
# Where the headline goes: auto keeps it off the speaker's face, on always
# uses the top band, off drops it. Face geometry comes from auto_shots.py.
HEADLINE = f("HEADLINE", "auto").strip().lower()
FACE_TOP = int(f("FACE_TOP", "0") or 0)
FACE_MARGIN = int(f("FACE_MARGIN_PX", "28"))
# Whole-clip summary for the default stat slot; per-shot bands refine it.
FACE_CX = int(f("FACE_CX", str(OUT_W // 2)) or OUT_W // 2)
FACE_BOTTOM = int(f("FACE_BOTTOM", "0") or 0)
FACES_PATH = f("FACES_PATH", "")
CAPTION_TOP = OUT_H - MARGIN_V - 220

_FACES: list[dict] = []
if FACES_PATH and os.path.isfile(FACES_PATH):
    try:
        with open(FACES_PATH, encoding="utf-8") as _fh:
            _FACES = json.load(_fh).get("shots") or []
    except (OSError, ValueError):
        _FACES = []


def face_at(t: float) -> dict | None:
    for row in _FACES:
        if float(row["a"]) - 1e-6 <= t < float(row["b"]):
            return row
    return None

# The headline is one clean sans line with a single handwritten, yellow word.
# Every default here is the Phase-0 look, so the Remotion canvas reproduces
# the ffmpeg frame without extra tuning.
HEADLINE_FONT_SANS = f("HEADLINE_FONT_SANS", "Inter")
HAND_FONTS = {"caveat": "Caveat", "marker": "Permanent Marker",
              "permanent marker": "Permanent Marker"}
HEADLINE_HAND_FONT = HAND_FONTS.get(
    f("HEADLINE_HAND_FONT", "caveat").strip().lower(), "Caveat")
HEADLINE_KEYWORD = f("HEADLINE_KEYWORD", "auto").strip().lower()
HEADLINE_TRACKING = int(f("HEADLINE_TRACKING", "-2") or -2)
HEADLINE_SHADOW = int(f("HEADLINE_SHADOW", "2") or 0)
HEADLINE_COLOR = f("HEADLINE_COLOR", "#FFFFFF")
HEADLINE_KEYWORD_COLOR = f("HEADLINE_KEYWORD_COLOR", "#FFE100")
HEADLINE_SIZE = int(f("HEADLINE_SIZE", "64") or 64)
HEADLINE_OUTLINE = int(f("HEADLINE_OUTLINE", "1") or 1)
HEADLINE_HAND_SCALE = float(f("HEADLINE_HAND_SCALE", "1.28") or 1.28)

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
    caption_top = CAPTION_TOP
    lower_h = h
    lower_y = min(caption_top - 20 - lower_h, y1 - lower_h)
    # Stat cards are compact side tags, not a full-width box across the
    # chest. They sit at the bottom of the safe area, above the caption
    # band, and move to the side away from the face/mic.
    stat_w = min(int(OUT_W * 0.30), x1 - x0)
    stat_h = min(int(OUT_H * 0.075), 150)
    stat_y = max(y0, min(caption_top - 24 - stat_h, y1 - stat_h))
    face_in_band = FACE_BOTTOM >= stat_y - FACE_MARGIN
    stat_left = FACE_CX <= 0 or (FACE_CX >= OUT_W // 2 if face_in_band else True)
    stat_x = x0 if stat_left else x1 - stat_w
    head_h = int(OUT_H * 0.105)
    top = int(OUT_H * 0.045)
    head_y = headline_y(top, head_h, lower_y)
    return {
        "headline": [x0, head_y, x1 - x0, head_h],
        "stat": [stat_x, stat_y, stat_w, stat_h],
        "top-left": [x0, y0, w, h],
        "top-center": [(OUT_W - w) // 2, y0, w, h],
        "top-right": [x1 - w, y0, w, h],
        "mid-left": [x0, int(OUT_H * 0.30), side, h],
        "mid-right": [x1 - side, int(OUT_H * 0.30), side, h],
        "lower-third": [x0 + int(OUT_W * 0.06), max(y0, lower_y), int(OUT_W * 0.56), lower_h],
    }


def guarded_stat(base: list[int], x0: int, x1: int, y0: int,
                 caption_top: int, t: float) -> list[int]:
    """Keep a stat card on the side away from the face.

    A face that reaches the lower third has no room at the original height.
    A centred close-up has body on both sides, so it goes above the head;
    a side face leaves room below the chin, with above-head as the fallback.
    """
    x, y, w, h = base
    face = face_at(t)
    if face:
        x = x0 if float(face["cx"]) >= OUT_W / 2 else x1 - w
        bottom = float(face["bottom"])
        if bottom >= y - FACE_MARGIN:
            above = int(round(float(face["top"]))) - FACE_MARGIN - h
            central = OUT_W * 0.38 <= float(face["cx"]) <= OUT_W * 0.62
            if central and above >= y0:
                # A centred close-up leaves body on both sides; only the
                # band above the head is clear, not the chest.
                y = above
            else:
                below = int(round(bottom)) + 20
                room = caption_top - 8 - below
                if room >= 72:
                    y, h = below, min(h, room)
                elif above >= y0:
                    y = above
    return [int(x), int(y), int(w), int(h)]


def headline_y(top: int, head_h: int, lower_y: int) -> int:
    """Put the hook above the head, or drop it to the lower third.

    The top band is fine while the face stays below it. When the crop is
    tight enough that the head reaches the band, slide the hook up so its
    bottom edge clears the face by FACE_MARGIN; when even that does not fit,
    move it to the shirt and microphone instead of covering the face.
    """
    if HEADLINE != "auto" or not FACE_TOP:
        return top
    if FACE_TOP >= top + head_h + FACE_MARGIN:
        return top
    above = FACE_TOP - FACE_MARGIN - head_h
    if above >= top:
        return above
    return lower_y


def headline_placement() -> str:
    """Where the hook ends up, for the JSON contract."""
    rects = slots()
    return ("lower_third" if rects["headline"][1] == rects["lower-third"][1]
            else "above_head")


def headline_emphasis(text: str) -> str:
    if HEADLINE_KEYWORD == "off":
        return ""
    return ct.emphasis_word(text)


def headline_card(text: str) -> dict:
    """The styling contract for a hook card, shared with the React canvas."""
    word = headline_emphasis(text)
    return {
        "kind": "hook",
        "emphasis_word": word,
        "placement": headline_placement(),
        "tracking": HEADLINE_TRACKING,
        "shadow": {"depth": max(0, HEADLINE_SHADOW), "color": "#000000",
                   "outline": max(0, HEADLINE_OUTLINE)},
        "sans_font": HEADLINE_FONT_SANS,
        "hand_font": HEADLINE_HAND_FONT,
        "color": HEADLINE_COLOR,
        "emphasis_color": HEADLINE_KEYWORD_COLOR,
        "size": HEADLINE_SIZE,
        "hand_scale": HEADLINE_HAND_SCALE,
    }


def clean(text: str) -> str:
    return ct.clean_text(text)


def load_words(path: str) -> list[dict]:
    with open(path, encoding="utf-8") as fh:
        raw = json.load(fh)
    out = []
    for w in raw:
        try:
            s, e = float(w["s"]), float(w["e"])
        except (KeyError, TypeError, ValueError):
            continue
        out.append({"w": str(w.get("w", "")), "s": max(0.0, s), "e": min(DUR, e)})
    # Same normalisation the captions get, so a card cannot read "9 .30" while
    # the caption under it reads "9:30".
    out = [w for w in ct.normalize(out) if w["e"] > w["s"]]
    for w in out:
        w["w"] = clean(w["w"])
    return sorted([w for w in out if w["w"]], key=lambda w: w["s"])


def rules(words: list[dict]) -> list[dict]:
    items: list[dict] = []
    units = {"%", "x", "k", "billion", "million", "thousand", "percent", "dollars", "usd"}
    # The compact "stat" slot is the guarded lower-third: bottom of the
    # safe area, above the captions, on the side away from the face.
    sides = ["stat"]

    # The headline owns the top band while it is up: a number card there is
    # what puts a yellow box over the speaker's face in the first seconds.
    title_end = 0.0
    if TITLE and HEADLINE != "off":
        title_end = round(min(DUR, TITLE_HOLD), 2)
        card = headline_card(clean(TITLE))
        items.append({
            "type": "title", "start": 0.0, "end": title_end, "slot": "headline",
            "text": clean(TITLE), "color": card["color"], "motion": "fade",
            **card, "transcript_fallback": False,
        })

    for i, w in enumerate(words):
        if w["s"] < title_end:
            continue
        if not re.search(r"\d", w["w"]):
            continue
        text = w["w"].rstrip(".,;:")
        if i + 1 < len(words) and words[i + 1]["s"] - w["e"] < 0.3:
            nxt = words[i + 1]["w"].strip()
            if nxt.lower().strip(".,;:") in units:
                text = f"{text} {nxt.rstrip('.,;:')}"
            elif re.fullmatch(r"[ap]\.?m\.?", nxt, re.I):
                # "9:30" alone is a different card from "9:30 p.m.", and the
                # caption under it says the latter.
                text = f"{text} {nxt}"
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


# Short list of words nobody needs to double-check. Anything else that the
# transcript only says once is worth a human glance before publishing.
COMMON = frozenset("""
about above after again against all almost alone along already also although
always among another answer anyone anything around because become been before
behind being believe below better between beyond body brain break breath
bright bring build building built call called care carry case cause change
check child choose clear close come comes coming confidence control could
count course cover create daily dark day days deal deep done door doubt down
drink drive drop during each early earth easy eat either else end enough even
ever every everyone everything face fact fall family far fast fear feel feet
few fight find fine fire first five focus follow food for found four free
friend from front full gain gave get give given go goes going good got great
grow had half hand happen happy hard has hate have hear heard heart help her
here high him himself his hold home hope hour hours house how however huge
idea if important improve into just keep kind know known land large last late
later lead learn least leave left less let level life light like line listen
little live long look lose lost lot love low made make making man many matter
may maybe mean means meet mind minute minutes miss moment money month more
most mother move much must myself name near need never new next night no none
nor not nothing now number off often once one only open order other others
our out over own pain part past pay people perhaps person place plan play
point possible power practice prefer pretty probably problem proof proud pull
push put question quick quiet quite raise rate reach read ready real really
reason remember rest result return right rise room run said same save say says
school see seem seen self sense set seven show side simple since six sleep
slow small so some someone something sometimes soon sound speak spend stand
start state stay step still stop story strong study such sure take talk tell
ten than thank that their them then there these they thing things think third
this those though thought three through time times today together told too
took top toward town true trust truth try turn two under understand until up
upon us use used very want war water way ways week well went were what when
where whether which while white who whole why will win window wish with within
without woman word words work world worry would write wrong year years yes yet
you young your yourself
""".split())


def _near_common(word: str) -> str:
    """A common word one edit away, if there is one ("quash" -> "squash")."""
    if len(word) < 3:
        return ""
    for cand in COMMON:
        if abs(len(cand) - len(word)) > 1:
            continue
        # one insertion, deletion or substitution
        if len(cand) == len(word):
            if sum(a != b for a, b in zip(cand, word)) == 1:
                return cand
        else:
            short, long = (word, cand) if len(word) < len(cand) else (cand, word)
            for i in range(len(long)):
                if long[:i] + long[i + 1:] == short:
                    return cand
    return ""


def spoken_line(words: list[dict], limit: int, upto: float) -> str:
    """The words the audio actually says, fitted to `limit` without cutting one.

    Stops at the first sentence end so the card lands on a whole thought, and
    at the character budget otherwise.
    """
    picked: list[str] = []
    for w in words:
        if float(w.get("s", 0) or 0) >= upto:
            break
        token = str(w.get("w", "")).strip()
        if not token:
            continue
        if picked and len(" ".join(picked + [token])) > limit:
            break
        picked.append(token)
        if token.endswith((".", "?", "!", "\u2026")):
            break
    return clean(" ".join(picked))


def proofread(items: list[dict], words: list[dict]) -> list[dict]:
    """Keep graphic copy honest about what the audio says.

    Two things go wrong. The planner can put a word on a card that nobody
    said, and transcription can drop a letter ("squash" -> "quash") so the
    card reads as something else. Both are reported on stderr, and a stat or
    callout card carrying a word the transcript never says is rewritten to
    the words that are actually spoken there.

    The HOOK is not a transcript claim: it is editorial copy chosen by the
    picker. A mismatch is logged, never rewritten, so the headline the
    workflow asked for survives proofreading.
    """
    heard: dict[str, int] = {}
    for w in words:
        b = ct.bare(w.get("w", ""))
        heard[b] = heard.get(b, 0) + 1

    invented: list[str] = []
    rare: list[str] = []
    unsupported: list[tuple[dict, list[str]]] = []
    log: list[dict] = []
    for it in items:
        bad: list[str] = []
        for word in re.findall(r"[A-Za-z][A-Za-z'\u2019-]+", str(it.get("text", ""))):
            b = ct.bare(word)
            if len(b) < 4 or b in COMMON or b in invented or b in rare:
                continue
            if b not in heard:
                invented.append(word)
                bad.append(word)
            elif heard[b] == 1:
                rare.append(word)
        if bad:
            if it.get("type") == "title":
                print(f'graphics: hook keeps its wording "{it.get("text", "")}" '
                      f'({", ".join(bad)} not spoken) - editorial, not rewritten',
                      file=sys.stderr)
                it["transcript_fallback"] = False
                log.append({"card": "title", "original": it.get("text", ""),
                            "kept": True, "missing": bad})
                continue
            unsupported.append((it, bad))

    if invented:
        print(f'graphics: check {", ".join(invented)} - not in the transcript; '
              f'confirm the card matches the audio', file=sys.stderr)
    if rare:
        print(f'graphics: unusual word(s) in the copy: {", ".join(rare)} - '
              f'heard once; confirm the spelling against the audio', file=sys.stderr)

    for it, bad in unsupported:
        original = str(it.get("text", ""))
        budget, upto = max(20, len(original)), float(it.get("end", 0) or 0)
        said = spoken_line(words, budget, upto)
        if not said or said.lower() == original.lower():
            continue
        print(f'graphics: [transcript fallback] {it.get("type", "card")} '
              f'"{original}" -> "{said}" ({", ".join(bad)} not spoken)',
              file=sys.stderr)
        it["text"] = said
        it["transcript_fallback"] = True
        log.append({"card": it.get("type", "card"), "original": original,
                    "rewritten": said, "missing": bad})
    return log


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
        if it["type"] == "stat":
            item["slot"] = "stat"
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
            if HEADLINE == "off":
                continue
            item["slot"] = "headline"
            card = headline_card(item["text"])
            for key, value in card.items():
                item.setdefault(key, value)
            item["emphasis_word"] = headline_emphasis(item["text"])
            item["transcript_fallback"] = False
        else:
            item["kind"] = item["type"]
            item["transcript_fallback"] = bool(it.get("transcript_fallback", False))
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

    proof_log = proofread(items, words)
    stat_rect = rects.get("stat")
    stats = [i for i in items if i.get("type") == "stat"]
    if stat_rect and stats:
        left, right, top, _bottom = SAFE_AREAS.get(SAFE, SAFE_AREAS["reels"])
        x0, x1 = int(OUT_W * left), int(OUT_W * (1 - right))
        y0 = int(OUT_H * top)
        for item in stats:
            item["rect"] = guarded_stat(
                stat_rect, x0, x1, y0, CAPTION_TOP,
                (float(item["start"]) + float(item["end"])) / 2)
        print(f"graphics: stat cards -> {[(i['text'], i['rect']) for i in stats]}",
              file=sys.stderr)
    hook = next((i for i in items if i.get("type") == "title"), None)
    if hook is not None:
        word = hook.get("emphasis_word") or ""
        if word:
            print(f'graphics: headline emphasis -> "{word}"', file=sys.stderr)
        else:
            print("graphics: headline emphasis -> off", file=sys.stderr)

    plan = {"version": 1, "duration": round(DUR, 3), "safe": SAFE,
            "slots": rects, "items": items, "proofreader_log": proof_log}
    with open(dst, "w", encoding="utf-8") as fh:
        json.dump(plan, fh, indent=1)
    for it in items:
        print(f"  {it['type']:8s} {it['start']:6.2f}-{it['end']:6.2f} "
              f"{it['slot']:12s} {it.get('text', '')}", file=sys.stderr)


if __name__ == "__main__":
    main()
