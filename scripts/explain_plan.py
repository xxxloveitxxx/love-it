#!/usr/bin/env python3
"""Plan the explainer scenes for a short.

Usage: explain_plan.py words.json explain.json

Reads the word timings the caption pass produced, asks an LLM to find the
moments where a drawn scene explains the idea better than the speaker's face,
and writes the scenes for explain_render.py to draw.

A scene is a drawing, not a caption list: a vessel filling up, one idea
branching into its effects, a chain of steps, or quantities side by side.
The model picks the type and the content; this file keeps it honest - every
label has to reuse words that were actually spoken, every number has to have
been said, every element has to be timed inside its span, and scenes are
dropped rather than repaired when they cannot be grounded.

Without a key nothing is planned and the short renders as before.

Env: DUR, EXPLAIN_SPANS, EXPLAIN_MIN, EXPLAIN_MAX, EXPLAIN_LLM,
     EXPLAIN_LLM_MODEL, EXPLAIN_LLM_BASE_URL, EXPLAIN_LLM_KEY,
     EXPLAIN_LLM_TIMEOUT, EXPLAIN_MODE, EXPLAIN_TITLE
"""
from __future__ import annotations

import json
import os
import re
import sys
import time
import urllib.error
import urllib.request

from explainer_mode import choose_profile  # noqa: E402

E = os.environ.get


def f(name: str, default: str) -> str:
    v = E(name)
    return default if v is None or v == "" else v


DUR = float(f("DUR", "60"))
URL = f("EXPLAIN_LLM_BASE_URL", "https://api.openai.com/v1").rstrip("/")
MODEL = f("EXPLAIN_LLM_MODEL", "gpt-4o-mini")
KEY = f("EXPLAIN_LLM_KEY", "")
TIMEOUT = float(f("EXPLAIN_LLM_TIMEOUT", "55"))
RETRIES = max(0, min(3, int(f("EXPLAIN_LLM_RETRIES", "1"))))
LLM_ENABLED = f("EXPLAIN_LLM", "1") != "0"
FALLBACK = f("EXPLAIN_FALLBACK", "rules").lower()
MAX_SPANS = int(f("EXPLAIN_SPANS", "3"))
MIN_SPAN = float(f("EXPLAIN_MIN", "3.5"))
# Match the nine-second ceiling already advertised in the LLM prompt.
MAX_SPAN = float(f("EXPLAIN_MAX", "9.0"))

TYPES = ("fill", "tree", "flow", "bars")
SHAPES = ("tank", "battery", "gauge")
ICONS = (
    "brain moon sun battery bolt coffee clock heart flame drop bed phone eye "
    "chart check cross person zzz weight stomach wave dumbbell apple money "
    "pill star arrow calendar"
).split()
MAX_TITLE = 42
MAX_KICKER = 18
MAX_TEXT = 34
MAX_ELEMENTS = 4

STOP = {
    "the", "and", "that", "this", "with", "your", "you", "for", "are", "but",
    "not", "have", "has", "was", "were", "will", "they", "them", "then",
    "than", "from", "into", "over", "just", "like", "what", "when", "how",
    "its", "it's", "his", "her", "our", "out", "all", "can", "get", "got",
    "one", "two", "very", "much", "more", "most", "some", "any", "because",
    "about", "there", "their", "which", "while", "would", "could", "should",
}


NUMBER_WORDS = {
    "one": 1, "two": 2, "three": 3, "four": 4, "five": 5, "six": 6,
    "seven": 7, "eight": 8, "nine": 9, "ten": 10, "eleven": 11, "twelve": 12,
    "thirteen": 13, "fourteen": 14, "fifteen": 15, "sixteen": 16,
    "seventeen": 17, "eighteen": 18, "nineteen": 19, "twenty": 20,
    "thirty": 30, "forty": 40, "fifty": 50, "sixty": 60, "seventy": 70,
    "eighty": 80, "ninety": 90, "hundred": 100, "half": 0.5,
}


def norm(word: str) -> str:
    return re.sub(r"[^a-z0-9%]", "", str(word).lower())


def content_words(text: str) -> list[str]:
    out = []
    for raw in str(text).split():
        w = norm(raw)
        if len(w) >= 4 and w not in STOP and not w.isdigit():
            out.append(w)
    return out


def clean(text: str) -> str:
    text = re.sub(r"[{}\\\"]", "", str(text))
    text = re.sub(r"^\s*(\d+[.)]|[-*\u2022])\s*", "", text)
    return re.sub(r"\s+", " ", text).strip()


def load_words(path: str) -> list[dict]:
    try:
        with open(path, encoding="utf-8") as fh:
            data = json.load(fh)
    except Exception as exc:  # noqa: BLE001
        print(f"explain: cannot read words ({exc})", file=sys.stderr)
        return []
    out = []
    for item in data if isinstance(data, list) else []:
        try:
            out.append({"w": str(item["w"]), "s": float(item["s"]), "e": float(item["e"])})
        except (KeyError, TypeError, ValueError):
            continue
    return out


def spoken(words: list[dict]) -> tuple[set[str], set[str], str]:
    """Normalised vocabulary, spoken digits, and the transcript with times."""
    vocab = {norm(w["w"]) for w in words}
    digits = set()
    for w in words:
        token = norm(w["w"])
        if token in NUMBER_WORDS:
            digits.add(f"{NUMBER_WORDS[token]:g}")
        elif re.fullmatch(r"\d+(\.\d+)?", token):
            digits.add(f"{float(token):g}")
    lines, row = [], []
    for w in words:
        row.append(f"{w['s']:.1f}:{w['w']}")
        if len(row) >= 12:
            lines.append(" ".join(row))
            row = []
    if row:
        lines.append(" ".join(row))
    return vocab, digits, "\n".join(lines)


def prompt(words: list[dict], transcript: str) -> str:
    return (
        "You are a motion-graphics director for a vertical short. The speaker is "
        "talking to camera; you decide where the video should stop showing his "
        "face and instead DRAW the idea, so the viewer understands it.\n\n"
        "A scene is a drawing, not a caption. Never write a bullet list of his "
        "sentence - build the picture he is describing.\n\n"
        "SCENE TYPES\n"
        "fill  something builds up, fills, drains or runs out over time.\n"
        '  {"type":"fill","kicker":"ADENOSINE","title":"Builds up while you are awake",'
        '"shape":"tank","from":0,"to":9,"max":12,"unit":"h","label":"hours awake"}\n'
        "  shape: tank (liquid rising), battery (segments), gauge (dial).\n"
        "  If he gives no number, use from 0, to 100, max 100, unit \"\" and "
        '"hide_value":true - the vessel still fills as he talks.\n'
        "tree  one thing with several effects or consequences branching off it.\n"
        '  {"type":"tree","kicker":"WHAT IT DOES","title":"Adenosine slows you down",'
        '"center":"adenosine","center_icon":"brain","nodes":['
        '{"at":12.0,"icon":"moon","text":"you feel sleepy"},'
        '{"at":14.5,"icon":"battery","text":"body feels fatigued"}]}\n'
        "flow  a sequence: first this, then that.\n"
        '  {"type":"flow","kicker":"THE FIX","title":"How you clear it","steps":['
        '{"at":20.0,"icon":"coffee","text":"caffeine blocks it"},'
        '{"at":23.0,"icon":"bed","text":"sleep clears it"}]}\n'
        "bars  quantities side by side.\n"
        '  {"type":"bars","kicker":"RESULTS","title":"Retention","items":['
        '{"at":30.0,"icon":"chart","text":"before","value":20,"max":60},'
        '{"at":33.0,"icon":"chart","text":"after","value":60,"max":60}]}\n\n'
        f"ICONS you may use: {' '.join(ICONS)}.\n\n"
        "RULES\n"
        f"- At most {MAX_SPANS} scenes. Each 3.5 to 9 seconds. Do not overlap.\n"
        "- Choose the type from what he is SAYING. Listing three effects = tree. "
        "Numbers going up = fill or bars. An order of events = flow.\n"
        "- 'at' is the second an element is said, absolute seconds, inside the span "
        "and in order.\n"
        "- Leave about half a second of the speaker between two scenes.\n"
        "- Every text must reuse HIS words, 2-5 words, as short as a label. Do not "
        "add facts, causes or numbers he did not say.\n"
        "- kicker is 1-2 words, title at most 42 characters, both from his meaning.\n"
        f"- 'value'/'max' must be numbers he actually says.\n\n"
        "Reply with JSON only: {\"spans\":[{\"start\":0.0,\"end\":0.0,"
        "\"scene\":{...}}]}. An empty list is fine when nothing deserves a scene.\n\n"
        f"TRANSCRIPT (seconds:word)\n{transcript}\n"
    )


def ask(words: list[dict]) -> list[dict] | None:
    _, _, transcript = spoken(words)
    body = json.dumps({
        "model": MODEL,
        "temperature": 0,
        "response_format": {"type": "json_object"},
        "messages": [
            {"role": "system", "content": "You reply with JSON only, no prose."},
            {"role": "user", "content": prompt(words, transcript)},
        ],
    }).encode()
    req = urllib.request.Request(
        f"{URL}/chat/completions", data=body, method="POST",
        headers={"Content-Type": "application/json", "Authorization": f"Bearer {KEY}"})

    for attempt in range(RETRIES + 1):
        try:
            with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
                payload = json.load(resp)
            content = payload["choices"][0]["message"]["content"].strip()
            fence = chr(96) * 3
            if content.startswith(fence):
                content = re.sub(r"^" + re.escape(fence) + r"(?:json)?\s*|\s*" +
                                 re.escape(fence) + r"$", "", content, flags=re.I).strip()
            if not content.startswith("{"):
                content = content[content.find("{"):]
            data = json.loads(content)
            spans = data.get("spans") if isinstance(data, dict) else data
            return spans if isinstance(spans, list) else None
        except urllib.error.HTTPError as exc:
            retryable = exc.code in (408, 425, 429) or exc.code >= 500
            print(f"explain: LLM request failed (HTTP {exc.code})", file=sys.stderr)
            if not retryable or attempt >= RETRIES:
                return None
        except Exception as exc:  # noqa: BLE001
            print(f"explain: LLM request failed ({exc})", file=sys.stderr)
            if attempt >= RETRIES:
                return None
        time.sleep(min(1.5 * (attempt + 1), 4.0))

    return None

def grounded(text: str, vocab: set[str]) -> bool:
    """At least one real word of the label has to have been spoken."""
    hits = [w for w in content_words(text) if w in vocab]
    return bool(hits)


def num(value, default=0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def sanitize(spans: list, words: list[dict]) -> list[dict]:
    vocab, digits, _ = spoken(words)
    if not words:
        return []
    tail = max(w["e"] for w in words)

    out = []
    for raw in spans if isinstance(spans, list) else []:
        if not isinstance(raw, dict):
            continue
        scene = raw.get("scene") if isinstance(raw.get("scene"), dict) else raw
        kind = str(scene.get("type", "")).lower()
        if kind not in TYPES:
            continue
        start = max(0.5, min(num(raw.get("start")), tail))
        end = min(tail, max(start + MIN_SPAN, num(raw.get("end"), start + MIN_SPAN)))
        if end - start > MAX_SPAN:
            end = start + MAX_SPAN
        if end - start < MIN_SPAN:
            continue

        title = clean(scene.get("title", ""))[:MAX_TITLE].strip()
        kicker = clean(scene.get("kicker", "")).upper()[:MAX_KICKER].strip()
        out_scene = {"type": kind, "title": title, "kicker": kicker}

        if kind == "fill":
            shape = str(scene.get("shape", "tank")).lower()
            out_scene["shape"] = shape if shape in SHAPES else "tank"
            hide = bool(scene.get("hide_value"))
            hi = num(scene.get("to"), 100.0)
            top = num(scene.get("max"), 0.0) or max(hi, 1.0)
            label = clean(scene.get("label", ""))[:MAX_TEXT].strip()
            if not hide and f"{hi:g}" not in digits and f"{top:g}" not in digits:
                hide = True
            out_scene.update({
                "from": num(scene.get("from"), 0.0),
                "to": hi if not hide else 100.0,
                "max": top if not hide else 100.0,
                "unit": clean(scene.get("unit", ""))[:6],
                "label": label if grounded(label, vocab) or not label else "",
                "hide_value": hide,
            })
        else:
            key = {"tree": "nodes", "flow": "steps", "bars": "items"}[kind]
            rows = []
            for item in (scene.get(key) or [])[:MAX_ELEMENTS]:
                if not isinstance(item, dict):
                    continue
                text = clean(item.get("text", ""))[:MAX_TEXT].strip()
                if not text or not grounded(text, vocab):
                    continue
                at = min(max(num(item.get("at"), start), start), end - 0.3)
                row = {"at": round(at, 2), "text": text,
                       "icon": str(item.get("icon", "")).lower()}
                if row["icon"] not in ICONS:
                    row["icon"] = {"tree": "star", "flow": "arrow", "bars": "chart"}[kind]
                if kind == "bars":
                    val = num(item.get("value"), -1)
                    if f"{val:g}" not in digits:
                        continue
                    row["value"] = val
                    row["max"] = num(item.get("max"), val) or val
                rows.append(row)
            rows.sort(key=lambda r: r["at"])
            for prev, cur in zip(rows, rows[1:]):
                if cur["at"] <= prev["at"]:
                    cur["at"] = round(prev["at"] + 0.4, 2)
            if len(rows) < 2:
                continue
            out_scene[key] = rows
            if kind == "tree":
                center = clean(scene.get("center", ""))[:MAX_TEXT].strip()
                out_scene["center"] = center if grounded(center, vocab) else ""
                cicon = str(scene.get("center_icon", "")).lower()
                out_scene["center_icon"] = cicon if cicon in ICONS else "brain"

        if not out_scene["title"] and not out_scene["kicker"]:
            continue
        out.append({"start": round(start, 2), "end": round(end, 2), "scene": out_scene})

    out.sort(key=lambda s: s["start"])
    kept: list[dict] = []
    for span in out:
        if kept:
            earliest = round(kept[-1]["end"] + 0.4, 2)
            if span["start"] < earliest:
                span["start"] = earliest
                if span["end"] - span["start"] < MIN_SPAN:
                    continue
                for key in ("nodes", "steps", "items"):
                    for row in span["scene"].get(key, []):
                        row["at"] = round(min(max(row["at"], span["start"]),
                                              span["end"] - 0.3), 2)
        kept.append(span)
    return kept[:MAX_SPANS]




TIME_UNITS = {
    "minute": ("min", "minutes"), "minutes": ("min", "minutes"),
    "hour": ("h", "hours"), "hours": ("h", "hours"),
    "day": ("d", "days"), "days": ("d", "days"),
    "week": ("w", "weeks"), "weeks": ("w", "weeks"),
    "month": ("mo", "months"), "months": ("mo", "months"),
    "year": ("y", "years"), "years": ("y", "years"),
}


def quantity_at(words: list[dict], index: int) -> dict | None:
    """Parse a spoken number with its nearby time unit (also handles 10-hour)."""
    raw = str(words[index].get("w", "")).strip().lower().strip(".,;:!?()[]{}")
    compound = re.fullmatch(
        r"(\d+(?:\.\d+)?)-?(minutes?|hours?|days?|weeks?|months?|years?)",
        raw,
    )
    if compound:
        code, label = TIME_UNITS[compound.group(2)]
        return {
            "index": index, "unit_index": index,
            "start": float(words[index]["s"]), "end": float(words[index]["e"]),
            "value": float(compound.group(1)), "unit": code, "unit_label": label,
        }

    token = norm(raw)
    if token in NUMBER_WORDS:
        value = float(NUMBER_WORDS[token])
    elif re.fullmatch(r"\d+(?:\.\d+)?", token):
        value = float(token)
    else:
        return None

    for unit_index in range(index + 1, min(len(words), index + 4)):
        unit = norm(words[unit_index]["w"])
        if unit in TIME_UNITS:
            code, label = TIME_UNITS[unit]
            return {
                "index": index, "unit_index": unit_index,
                "start": float(words[index]["s"]),
                "end": float(words[unit_index]["e"]),
                "value": value, "unit": code, "unit_label": label,
            }
    return None


def spoken_phrase(words: list[dict], first: int, last: int) -> str:
    """A compact phrase made from the supplied transcript, inclusive indexes."""
    first = max(0, first)
    last = min(len(words) - 1, last)
    return clean(" ".join(str(words[i]["w"]) for i in range(first, last + 1)))


def find_word(words: list[dict], token: str, start: int = 0) -> int | None:
    target = norm(token)
    for index in range(max(0, start), len(words)):
        if norm(words[index]["w"]) == target:
            return index
    return None


def find_inaction_phrase(words: list[dict], start: int = 0) -> tuple[int, int] | None:
    """Find 'inaction', including Whisper's common split 'an action' transcript."""
    exact = find_word(words, "inaction", start)
    if exact is not None:
        return exact, exact

    for index in range(max(0, start), len(words) - 1):
        first = norm(words[index]["w"])
        second = norm(words[index + 1]["w"])
        if first not in {"an", "a"} or second != "action":
            continue
        context_start = max(0, index - 6)
        context = {norm(item["w"]) for item in words[context_start:index + 2]}
        # Only fuse the split when it sits in the explicit "potential wasted"
        # thesis; do not reinterpret ordinary references to taking an action.
        if {"potential", "wasted"} <= context:
            return index, index + 1
    return None


def fallback_scenes(words: list[dict]) -> list[dict]:
    """Create safe, deterministic explainers from explicit spoken evidence."""
    if not words:
        return []

    tail = max(float(word["e"]) for word in words)
    found: list[dict] = []
    quantities = [
        quantity for index in range(len(words))
        if (quantity := quantity_at(words, index)) is not None
    ]

    # A numerical claim becomes an animated gauge, not another text card.
    hours = [q for q in quantities if q["unit"] == "h" and q["value"] >= 3]
    if hours:
        # Prefer a number tied to a concrete example (guitar / website) over
        # an isolated rhetorical mention such as "the first 20 hours".
        def relevance(q: dict) -> tuple[int, int]:
            left = max(0, q["index"] - 5)
            right = min(len(words), q["unit_index"] + 6)
            context = " ".join(norm(w["w"]) for w in words[left:right])
            score = sum(weight for term, weight in (
                ("guitar", 12), ("website", 10), ("learn", 5),
                ("skill", 4), ("focused", 3),
            ) if term in context)
            return score, -q["index"]
        q = max(hours, key=relevance)
        left = max(0, q["index"] - 5)
        right = min(len(words) - 1, q["unit_index"] + 5)
        context = " ".join(norm(w["w"]) for w in words[left:right + 1])
        # The scene title already states the guitar/time claim. A second
        # identical label under the battery only repeats the same message.
        label = ""
        value = f"{q['value']:g}"
        if "guitar" in context:
            title = f"Learn guitar in {value} {q['unit_label']}"
        elif "website" in context:
            title = f"Build a website in {value} {q['unit_label']}"
        else:
            title = f"{value} {q['unit_label']} of focused work"

        start = max(0.5, q["start"] - 2.1)
        end = min(tail, max(q["end"] + 3.4, start + MIN_SPAN))
        end = min(end, start + MAX_SPAN)
        found.append({
            "start": start, "end": end,
            "scene": {
                "type": "fill", "shape": "battery",
                "kicker": "THE TIMEFRAME", "title": title,
                "from": 0, "to": q["value"], "max": q["value"],
                "unit": q["unit"], "label": label, "hide_value": False,
            },
        })

    # A verbal before/after shift is made into a connected two-step diagram.
    complex_i = find_word(words, "complex")
    attainable_i = find_word(words, "attainable",
                              (complex_i + 1) if complex_i is not None else 0)
    if complex_i is not None and attainable_i is not None:
        start = max(0.5, float(words[complex_i]["s"]) - 0.12)
        # Hold the final state on screen long enough to read after the
        # speaker finishes the phrase; this is a visual hold, not extra copy.
        end = min(tail, float(words[attainable_i]["e"]) + 1.25)
        if end - start > MAX_SPAN:
            start = end - MAX_SPAN
        found.append({
            "start": start, "end": end,
            "scene": {
                "type": "flow", "kicker": "MINDSET SHIFT",
                "title": "Complex tasks feel attainable",
                "steps": [
                    {"at": float(words[complex_i]["s"]), "icon": "brain",
                     "text": spoken_phrase(words, complex_i,
                                           min(complex_i + 1, len(words) - 1))},
                    {"at": float(words[attainable_i]["s"]), "icon": "bolt",
                     "text": spoken_phrase(words, max(complex_i, attainable_i - 1),
                                           attainable_i)},
                ],
            },
        })

    # Explicitly described work routines become a simple sequence of steps.
    focused_i = find_word(words, "focused")
    day_claims = [q for q in quantities
                  if q["unit"] == "d" and focused_i is not None
                  and q["index"] < focused_i]
    hour_claims = [q for q in quantities
                   if q["unit"] == "h" and focused_i is not None
                   and q["index"] < focused_i]
    if day_claims and hour_claims:
        # Anchor the scene at the beginning of the routine, not the
        # repeated "two" immediately before "10-hour days".
        day_q = day_claims[0]
        hour_q = hour_claims[-1]
        start = max(0.5, float(words[day_q["index"]]["s"]) - 1.2)
        end = min(tail, float(words[focused_i]["e"]) + 0.15)
        if end - start > MAX_SPAN:
            start = end - MAX_SPAN
        if end - start >= MIN_SPAN:
            found.append({
                "start": start, "end": end,
                "scene": {
                    "type": "flow", "kicker": "THE ROUTINE",
                    "title": "Two days, fully focused",
                    "steps": [
                        {"at": float(words[day_q["index"]]["s"]),
                         "icon": "calendar",
                         "text": spoken_phrase(words, day_q["index"],
                                               day_q["unit_index"])},
                        # Cue the final step just before the phrase begins. The routine claim
                        # lands close to the clip tail, so this small lead preserves
                        # a full second of readable hold without extending past audio.
                        {"at": max(start, float(words[hour_q["index"]]["s"]) - 0.15),
                         "icon": "clock",
                         "text": spoken_phrase(words, max(0, hour_q["index"] - 1),
                                               min(len(words) - 1,
                                                   hour_q["unit_index"] + 1))},
                    ],
                },
            })


    # Contrast the short's opening thesis with a visual comparison, not a title card:
    # a large unused potential core versus a smaller mechanism that is at least moving.
    potential_i = find_word(words, "potential")
    inaction_span = find_inaction_phrase(
        words, (potential_i + 1) if potential_i is not None else 0,
    )
    inaction_i, inaction_end_i = inaction_span if inaction_span else (None, None)
    incompetence_i = find_word(words, "incompetence",
                               (inaction_i + 1) if inaction_i is not None else 0)
    if potential_i is not None and inaction_i is not None and inaction_end_i is not None and incompetence_i is not None:
        start = max(0.5, float(words[potential_i]["s"]) - 1.0)
        end = min(tail, float(words[incompetence_i]["e"]) + 1.0)
        if end - start < MIN_SPAN:
            end = min(tail, start + MIN_SPAN)
        if end - start > MAX_SPAN:
            end = start + MAX_SPAN
        if end - start >= MIN_SPAN:
            found.append({
                "start": start, "end": end,
                "scene": {
                    "type": "flow", "kicker": "THE BIGGER LOSS",
                    "title": spoken_phrase(
                        words, max(0, potential_i - 1),
                        min(len(words) - 1, potential_i + 2),
                    )[:MAX_TITLE],
                    "steps": [
                        {"at": float(words[potential_i]["s"]), "icon": "bolt",
                         "text": spoken_phrase(words, potential_i,
                                               min(len(words) - 1, potential_i + 2))},
                        {"at": float(words[inaction_i]["s"]), "icon": "clock",
                         "text": spoken_phrase(words, max(0, inaction_i - 1),
                                               inaction_end_i)},
                        {"at": float(words[incompetence_i]["s"]), "icon": "chart",
                         "text": spoken_phrase(words, max(0, incompetence_i - 1),
                                               incompetence_i)},
                    ],
                },
            })

    return sorted(found, key=lambda item: item["start"])

def main() -> None:
    if len(sys.argv) < 3:
        raise SystemExit("usage: explain_plan.py words.json explain.json")
    words = load_words(sys.argv[1])
    dst = sys.argv[2]

    requested_mode = f("EXPLAIN_MODE", "drawn").lower()
    title = f("EXPLAIN_TITLE", f("GRAPHICS_TITLE", ""))
    transcript_text = " ".join(str(word.get("w", "")) for word in words)
    try:
        visual_profile = choose_profile(requested_mode, title, transcript_text)
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc


    spans: list[dict] = []
    planner = "none"
    if KEY and LLM_ENABLED and words:
        raw = ask(words)
        spans = sanitize(raw or [], words)
        if raw is not None:
            print(f"explain: LLM proposed {len(raw)} scenes, kept {len(spans)}",
                  file=sys.stderr)
        if spans:
            planner = "llm"
    elif not KEY or not LLM_ENABLED:
        reason = "EXPLAIN_LLM=0" if not LLM_ENABLED else "no EXPLAIN_LLM_KEY"
        print(f"explain: LLM unavailable ({reason})", file=sys.stderr)

    if not spans and FALLBACK == "rules" and words:
        spans = sanitize(fallback_scenes(words), words)
        if spans:
            planner = "rules"
            print(f"explain: deterministic fallback kept {len(spans)} scene(s)",
                  file=sys.stderr)
        else:
            print("explain: no grounded visual opportunities found", file=sys.stderr)

    # Convert the transcript-grounded scene plan into the selected visual
    # renderer only after sanitization, so every label/number keeps the existing
    # evidence checks and the FFmpeg path can still render a safe 2D fallback.
    selected_profile = visual_profile["recommended"]
    if selected_profile in ("map3d", "noir3d"):
        for index, span in enumerate(spans):
            scene = span["scene"]
            scene["semantic_type"] = scene.get("type", "")
            scene["type"] = selected_profile
            scene["treatment"] = visual_profile["treatment"]
            scene["beat_index"] = index
        visual_profile["rendered"] = selected_profile
    else:
        visual_profile["rendered"] = "drawn"
    print(f"explain: selected {selected_profile} profile "
          f"(treatment={visual_profile['treatment']}, rendered={visual_profile['rendered']})",
          file=sys.stderr)

    plan = {
        "version": 3,
        "duration": round(DUR, 2),
        "planner": planner,
        "visual_profile": visual_profile,
        "spans": spans,
    }
    with open(dst, "w", encoding="utf-8") as fh:
        json.dump(plan, fh, indent=1)

    for span in spans:
        scene = span["scene"]
        print(f"  {span['start']:6.2f}-{span['end']:6.2f} {scene['type']:5s} "
              f"{scene.get('kicker', '')}: {scene.get('title', '')}", file=sys.stderr)
        for key in ("nodes", "steps", "items"):
            for row in scene.get(key, []):
                extra = f" = {row['value']:g}" if "value" in row else ""
                print(f"        {row['at']:6.2f} [{row['icon']:8s}] {row['text']}{extra}",
                      file=sys.stderr)


if __name__ == "__main__":
    main()
