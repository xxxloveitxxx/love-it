#!/usr/bin/env python3
"""Plan explainer takeovers: spans where motion graphics carry the point.

Usage: explain_plan.py words.json explain.json

The speaker keeps talking; for a few seconds the frame becomes black or
blurred, the talker shrinks into a corner, and animated graphics state what
he is saying. Only sentences with enumerable or quantified content are worth
a takeover, so the model is asked to return nothing when nothing qualifies.

Items are grounded: every item needs at least one content word that was
actually spoken, and item times must sit inside their span, in order.

Env: DUR, EXPLAIN_LLM, EXPLAIN_LLM_MODEL, EXPLAIN_LLM_BASE_URL,
     EXPLAIN_LLM_KEY, EXPLAIN_SPANS, EXPLAIN_MIN, EXPLAIN_MAX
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
USE_LLM = f("EXPLAIN_LLM", "1") == "1"
MODEL = f("EXPLAIN_LLM_MODEL", "gpt-4o-mini")
URL = f("EXPLAIN_LLM_BASE_URL", "https://api.openai.com/v1").rstrip("/")
KEY = f("EXPLAIN_LLM_KEY", "")
MAX_SPANS = int(f("EXPLAIN_SPANS", "3"))
MIN_SPAN = float(f("EXPLAIN_MIN", "3.5"))
MAX_SPAN = float(f("EXPLAIN_MAX", "9.0"))
TIMEOUT = float(f("EXPLAIN_LLM_TIMEOUT", "120"))

TEMPLATES = ("steps", "bars", "bullets")
MAX_TITLE = 48
MAX_ITEM = 34
MIN_ITEMS = 2
MAX_ITEMS = 4
STOP = {"the", "and", "that", "this", "with", "your", "you", "for", "are", "but",
        "not", "have", "was", "they", "them", "from", "what", "when", "how"}


def clean(text: str) -> str:
    text = re.sub(r"[{}\\]", "", str(text))
    text = re.sub(r"^\s*(\d+[.)]|[-*\u2022])\s*", "", text)
    return re.sub(r"\s+", " ", text).strip()


def load_words(path: str) -> list[dict]:
    try:
        with open(path, encoding="utf-8") as fh:
            raw = json.load(fh)
    except (OSError, ValueError):
        return []
    out = []
    for w in raw:
        try:
            s, e = float(w["s"]), float(w["e"])
        except (KeyError, TypeError, ValueError):
            continue
        text = clean(w.get("w", ""))
        if text:
            out.append({"w": text, "s": s, "e": e})
    return sorted(out, key=lambda w: w["s"])


def transcript(words: list[dict]) -> str:
    lines, cur, start = [], [], None
    for w in words:
        if start is None:
            start = w["s"]
        cur.append(w["w"])
        if w["w"].endswith((".", "?", "!")) or len(cur) >= 12:
            lines.append(f"{start:6.2f} {' '.join(cur)}")
            cur, start = [], None
    if cur:
        lines.append(f"{start:6.2f} {' '.join(cur)}")
    return "\n".join(lines)


def ask(words: list[dict]) -> list[dict] | None:
    body = json.dumps({
        "model": MODEL,
        "temperature": 0,
        "response_format": {"type": "json_object"},
        "messages": [
            {"role": "system", "content": (
                "You direct explainer inserts for vertical shorts. When the speaker "
                "explains something enumerable or quantified, the frame is taken over "
                "by animated graphics for a few seconds while he keeps talking. "
                "Reply with JSON only."
            )},
            {"role": "user", "content": (
                f"Transcript (start time, text). Clip is {DUR:.1f}s.\n\n{transcript(words)}\n\n"
                f"Pick at most {MAX_SPANS} spans of {MIN_SPAN}-{MAX_SPAN}s where a graphic "
                "would explain the point better than the face. Only pick spans with a "
                "list, a sequence of steps, or numbers. If nothing qualifies, return "
                '{"spans":[]}.\n'
                'Reply as {"spans":[{"start":0.0,"end":0.0,"title":"short title",'
                '"template":"steps|bars|bullets","items":[{"text":"short label",'
                '"at":0.0,"value":0.0}]}]}.\n'
                f"2-{MAX_ITEMS} items per span, each label at most {MAX_ITEM} characters. "
                "Do not number the items and do not repeat the title as an item. "
                "'at' is the second the item is said and must be inside the span, in "
                "order. 'value' is only for template=bars and must be a number that was "
                "spoken. Do not invent facts, numbers or items that are not in the "
                "transcript."
            )},
        ],
    }).encode()
    req = urllib.request.Request(
        f"{URL}/chat/completions", data=body, method="POST",
        headers={"Content-Type": "application/json", "Authorization": f"Bearer {KEY}"})
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
            payload = json.load(resp)
        content = payload["choices"][0]["message"]["content"]
        content = re.sub(r"^```(?:json)?|```$", "", content.strip(), flags=re.M)
        spans = json.loads(content).get("spans")
        if not isinstance(spans, list):
            raise ValueError("no spans list")
        return spans
    except (urllib.error.URLError, OSError, ValueError, KeyError, TypeError) as exc:
        print(f"explain: LLM planning failed ({exc})", file=sys.stderr)
        return None


def grounded(label: str, words: list[dict]) -> bool:
    """Every label must reuse something the speaker actually said."""
    spoken = {re.sub(r"[^a-z0-9%$]", "", w["w"].lower()) for w in words}
    tokens = [re.sub(r"[^a-z0-9%$]", "", t.lower()) for t in label.split()]
    content = [t for t in tokens if len(t) >= 4 and t not in STOP]
    if not content:
        return True
    return any(t in spoken for t in content)


def sanitize(spans: list[dict], words: list[dict]) -> list[dict]:
    out: list[dict] = []
    for sp in spans:
        if not isinstance(sp, dict):
            continue
        try:
            start, end = float(sp["start"]), float(sp["end"])
        except (KeyError, TypeError, ValueError):
            continue
        start = min(max(start, 0.0), DUR)
        end = min(max(end, start), DUR)
        if end - start < MIN_SPAN:
            end = min(DUR, start + MIN_SPAN)
        if end - start > MAX_SPAN:
            end = start + MAX_SPAN
        if end - start < MIN_SPAN:
            continue
        title = clean(sp.get("title", ""))[:MAX_TITLE]
        template = sp.get("template")
        if template not in TEMPLATES or not title:
            continue
        items = []
        for it in sp.get("items", []):
            if not isinstance(it, dict):
                continue
            text = clean(it.get("text", ""))[:MAX_ITEM]
            if not text or not grounded(text, words):
                continue
            try:
                at = float(it.get("at", start))
            except (TypeError, ValueError):
                at = start
            at = min(max(at, start), end - 0.3)
            item = {"text": text, "at": round(at, 2)}
            if template == "bars":
                try:
                    item["value"] = round(max(0.0, float(it.get("value", 0))), 2)
                except (TypeError, ValueError):
                    continue
            items.append(item)
        if len(items) < MIN_ITEMS:
            continue
        items.sort(key=lambda i: i["at"])
        out.append({"start": round(start, 2), "end": round(end, 2), "title": title,
                    "template": template, "items": items[:MAX_ITEMS]})

    # Spans must not overlap, and the first needs a beat of normal video.
    out.sort(key=lambda s: s["start"])
    kept: list[dict] = []
    for sp in out:
        if sp["start"] < 0.5:
            sp["start"] = 0.5
        if sp["end"] - sp["start"] < MIN_SPAN:
            continue
        sp["items"] = [dict(i, at=round(min(max(i["at"], sp["start"]), sp["end"] - 0.3), 2))
                       for i in sp["items"]]
        if kept and sp["start"] < kept[-1]["end"] + 0.4:
            continue
        kept.append(sp)
    return kept[:MAX_SPANS]


def main() -> None:
    src, dst = sys.argv[1], sys.argv[2]
    words = load_words(src)
    spans: list[dict] = []
    if words and USE_LLM and KEY:
        got = ask(words)
        if got:
            spans = sanitize(got, words)
            print(f"explain: LLM proposed {len(got)} spans, kept {len(spans)}",
                  file=sys.stderr)
    elif not KEY:
        print("explain: no EXPLAIN_LLM_KEY; skipping explainer spans", file=sys.stderr)

    plan = {"version": 1, "duration": round(DUR, 3), "spans": spans}
    with open(dst, "w", encoding="utf-8") as fh:
        json.dump(plan, fh, indent=1)
    for sp in spans:
        print(f"  {sp['start']:6.2f}-{sp['end']:6.2f} {sp['template']:8s} {sp['title']}",
              file=sys.stderr)
        for it in sp["items"]:
            print(f"      {it['at']:6.2f} {it['text']}", file=sys.stderr)

if __name__ == "__main__":
    main()
