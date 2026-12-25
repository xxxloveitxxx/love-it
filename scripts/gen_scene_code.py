#!/usr/bin/env python3
"""Ask NVIDIA NIM to write the animation code for each beat (GSAP + SVG).

This is the "actual animation" path: instead of a fixed vocabulary of shapes and
entrance eases, the model gets a real stage (1080x1920 SVG, GSAP timeline) and
authors whatever motion the beat needs. Code is linted (no network, no DOM
globals, no eval/timers) and syntax-checked with node before it is rendered;
anything rejected falls back to the deterministic scene spec.

    gen_scene_code.py beats.json --out codes.json
"""
from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import gen_scene_specs as gen  # noqa: E402

URL, MODEL, KEY = gen.URL, gen.MODEL, gen.KEY
LLM_ENABLED = gen.LLM_ENABLED
TIMEOUT = float(os.environ.get("EXPLAIN_LLM_TIMEOUT", "90"))
MAX_TOKENS = int(os.environ.get("GEN_CODE_MAX_TOKENS", "4096"))
RETRIES = max(0, min(3, int(os.environ.get("EXPLAIN_LLM_RETRIES", "2"))))
MIN_CHARS, MAX_CHARS = 150, 9000

SYSTEM = (
    "You are a senior motion designer. Write ONE self-contained JavaScript animation for a "
    "1080x1920 vertical video. Reply with raw JavaScript only (no markdown, no prose).\n"
    "In scope: gsap (GSAP 3), tl (a paused gsap.timeline), stage (an <svg> 1080x1920 in the DOM), "
    "svg(tag, attrs, parent) to create SVG nodes, headline(lines, {y,size,color}) and label(text,x,y,opts) "
    "for typography, clamp(v,a,b), dur (scene seconds), W=1080, H=1920.\n"
    "\n"
    "COMPOSITION (required, this is a designed frame, not a caption):\n"
    "- Build the headline ONLY with headline(['line1','line2'], {y:760, size:96}): 1-2 short lines "
    "(<= 20 characters each), a key phrase made only from the beat's own words. The burned captions "
    "already show the full sentence, so never repeat all of it.\n"
    "- At least two non-text graphic elements (path/circle/rect/line/polygon) that carry the idea and "
    "move. Keep graphics OUT of the headline box: put them above it (y 280-540), below it "
    "(y 1000-1250), or behind it at low opacity — never centred on the headline.\n"
    "- Optional one small label(...) (size >= 28). Never ship a single small text line on an empty frame.\n"
    "\n"
    "MOTION: draw paths with strokeDashoffset, spring objects in with back.out, move or scale them "
    "across the whole duration, sequence the beats in time, and finish with a slow camera push "
    "(gsap.to(stage,{scale:1.05,transformOrigin:'50% 50%',duration:dur})).\n"
    "\n"
    "CORRECTNESS:\n"
    "- Use exact SVG attribute names: 'text-anchor', 'font-size', 'font-weight', 'font-family' 'Inter'; "
    "rect uses x,y,width,height; circle cx,cy,r; path d,stroke,strokeWidth,fill. Animate attributes with attr:{}.\n"
    "- GSAP tweens use duration (not dur).\n"
    "- Only show words that are in the beat text; never invent facts, names or numbers.\n"
    "- Keep all text above y=1000 (captions are burned below) and within x 80..1000.\n"
    "- Never reference document, window, localStorage, location or navigator; never use fetch, "
    "XMLHttpRequest, eval, new Function, setTimeout, setInterval, requestAnimationFrame, Math.random, "
    "external URLs, or a src attribute.\n"
    "- 30-80 lines."
)

FORBIDDEN = [
    (r"\bfetch\s*\(", "fetch"),
    (r"\bXMLHttpRequest\b", "XMLHttpRequest"),
    (r"\bWebSocket\b", "WebSocket"),
    (r"\bEventSource\b", "EventSource"),
    (r"\bimport\s*\(", "dynamic import"),
    (r"\beval\s*\(", "eval"),
    (r"\bnew\s+Function\b", "new Function"),
    (r"\b(setTimeout|setInterval)\s*\(", "timers"),
    (r"\brequestAnimationFrame\s*\(", "requestAnimationFrame"),
    (r"\b(document|window|localStorage|sessionStorage|location|navigator|history)\b", "DOM globals"),
    (r"https?://", "external URL"),
    (r"</", "closing tag"),
    (r"\bsrc\s*=", "src attribute"),
    (r"\bMath\.random\b", "unseeded Math.random"),
]


def extract_code(text: str) -> str:
    text = (text or "").strip()
    fence = chr(96) * 3
    if fence in text:
        m = re.search(re.escape(fence) + r"(?:js|javascript)?\s*(.*?)" + re.escape(fence), text, re.S)
        if m:
            text = m.group(1)
    return text.strip()


def lint(code: str) -> list[str]:
    errs: list[str] = []
    if not MIN_CHARS <= len(code) <= MAX_CHARS:
        errs.append(f"code length must be {MIN_CHARS}..{MAX_CHARS} characters (got {len(code)})")
    if "tl" not in code:
        errs.append("code must animate on the tl timeline")
    if code.count("svg(") < 3:
        errs.append("scene needs at least three svg() elements (headline + graphics)")
    if not re.search(r"headline\s*\(|font-?size|fontSize", code):
        errs.append("scene needs a styled headline (use headline([...]) or font-size)")
    for pattern, label in FORBIDDEN:
        if re.search(pattern, code):
            errs.append(f"forbidden: {label}")
    return errs


def syntax_error(code: str) -> str | None:
    node = shutil.which("node")
    if not node:
        return None
    with tempfile.NamedTemporaryFile("w", suffix=".js", delete=False, encoding="utf-8") as fh:
        fh.write(f"(function(gsap,tl,stage,svg,clamp,dur,W,H){{\n{code}\n}});")
        path = fh.name
    try:
        r = subprocess.run([node, "--check", path], capture_output=True, text=True)
        return None if r.returncode == 0 else (r.stderr or r.stdout).strip()[:400]
    finally:
        os.unlink(path)


def _post(messages: list[dict], max_tokens: int) -> tuple[str | None, str]:
    body = json.dumps({
        "model": MODEL, "temperature": 0.5, "top_p": 0.95, "max_tokens": max_tokens,
        "stream": False, "chat_template_kwargs": {"enable_thinking": False},
        "messages": messages,
    }).encode()
    req = urllib.request.Request(
        f"{URL}/chat/completions", data=body, method="POST",
        headers={"Content-Type": "application/json", "Authorization": f"Bearer {KEY}"})
    with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
        payload = json.load(resp)
    choice = payload["choices"][0]
    content = choice["message"].get("content")
    if isinstance(content, list):
        content = "".join(part.get("text", "") for part in content if isinstance(part, dict))
    return (content or None), str(choice.get("finish_reason") or "")


def ask_code(beat: dict, bg: str, accent: str) -> str | None:
    if not (LLM_ENABLED and KEY):
        return None
    wire = {"bg": bg, "accent": accent, "duration": round(float(beat["end"]) - float(beat["start"]), 2)}
    messages = [
        {"role": "system", "content": SYSTEM},
        {"role": "user", "content": f"BEAT TEXT: {beat['text']!r}\nDURATION: {wire['duration']}s\n"
                                    f"Palette: bg {wire['bg']}, accent {wire['accent']}\nWrite the scene code."},
    ]
    feedback = ""
    for attempt in range(RETRIES + 1):
        try:
            content, finish = _post(messages, MAX_TOKENS)
        except urllib.error.HTTPError as exc:
            print(f"gen-code: LLM request failed (HTTP {exc.code})", file=sys.stderr)
            if exc.code not in (408, 425, 429) and exc.code < 500:
                return None
            content, finish = None, ""
        except Exception as exc:  # noqa: BLE001
            print(f"gen-code: LLM request failed ({exc})", file=sys.stderr)
            content, finish = None, ""
        code = extract_code(content or "")
        errs = lint(code) if code else [f"empty reply (finish_reason={finish or '?'})"]
        if not errs:
            err = syntax_error(code)
            if err:
                errs = [f"JavaScript syntax error: {err}"]
        if not errs:
            return code
        feedback = "; ".join(errs[:3])
        print(f"gen-code: rejected attempt {attempt + 1} ({feedback})", file=sys.stderr)
        messages = messages + [
            {"role": "assistant", "content": code[:4000] or "(empty)"},
            {"role": "user", "content": f"That code was rejected: {feedback}\n"
                                        "Return the corrected JavaScript only, under 80 lines."},
        ]
        time.sleep(min(1.5 * (attempt + 1), 4.0))
    return None


def generate_codes(beats: list[dict], hints: list[dict] | None = None,
                   use_llm: bool = True) -> tuple[list[str | None], str]:
    """Return (codes, planner) with planner 'code', 'code(used/total)' or 'rules'."""
    n = len(beats)
    if not (use_llm and LLM_ENABLED and KEY):
        return [None] * n, "rules"
    codes: list[str | None] = []
    for i, beat in enumerate(beats):
        hint = hints[i] if hints and i < len(hints) else {}
        codes.append(ask_code(beat, hint.get("bg", "#0a0a0f"), hint.get("accent", "#ffd400")))
    used = sum(c is not None for c in codes)
    if used == n:
        return codes, "code"
    return codes, f"code({used}/{n})" if used else "rules"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("beats", help="JSON list of {text,start,end,bg?,accent?}")
    ap.add_argument("--out", default="codes.json")
    args = ap.parse_args()
    beats = json.loads(Path(args.beats).read_text(encoding="utf-8"))
    codes, planner = generate_codes(beats)
    Path(args.out).write_text(json.dumps({"planner": planner, "codes": codes}, indent=2), encoding="utf-8")
    print(f"{planner}: {sum(c is not None for c in codes)}/{len(beats)} beat(s) with code -> {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
