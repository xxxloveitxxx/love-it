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
    "You are a senior storyboard artist and motion designer, not a template generator. "
    "Create ONE polished, subject-specific animated illustration for a 1080x1920 vertical short. "
    "Reply with raw JavaScript only.\n"
    "Available: GSAP 3 (gsap), paused timeline tl, SVG stage (1080x1920), "
    "svg(tag, attrs, parent), headline(lines,{y,size,color}), label(text,x,y,opts), "
    "clamp(v,a,b), dur, W=1080, H=1920.\n\n"
    "STORYBOARD RULES — highest priority:\n"
    "- Read the full story context, then design this beat as one shot in that story. "
    "Keep recurring subjects visually consistent across adjacent beats; do not reset to an unrelated graphic.\n"
    "- Depict the actual nouns and action being discussed. If the beat/context mentions a truck, "
    "draw a recognisable truck (cab, trailer, chassis, wheels, windows/details); if it mentions a tornado, "
    "draw a recognisable rotating funnel connected to storm clouds with layered spiral/wind bands and "
    "debris. Show their spatial relationship and the action, not just labels.\n"
    "- For physical subjects, construct a detailed layered vector illustration from multiple meaningful "
    "SVG paths and shapes: foreground, subject silhouette, internal details, atmosphere/background. "
    "Use perspective, overlap, varied scale, highlights/shadows and purposeful motion. At least 5 "
    "meaningful path elements when depicting a physical event.\n"
    "- For abstract ideas, use a clear visual metaphor or diagram whose parts encode the stated "
    "relationship. Never use arbitrary circles, dots, lines, rings, bars or rectangles as decoration.\n"
    "- A viewer should understand the subject with the headline hidden. The graphic must occupy the "
    "central visual area; avoid empty black frames and tiny icons. Aim for a rich, full-frame composition.\n"
    "- Do not make a sequence of unrelated title cards. Preserve visual continuity and evolve the same "
    "scene when the story continues. Do not use the same generic composition for every beat.\n\n"
    "TYPE AND CAPTIONS:\n"
    "- Use headline([...],{y:760,size:88,color}) for a short key phrase (1–2 lines, <=20 chars/line). "
    "Use only words from the beat. The burned captions already carry the full sentence; do not duplicate it.\n"
    "- Keep all text above y=1320 and within x=80..1000. No extra narration or invented labels.\n\n"
    "MOTION:\n"
    "- Animate the subject, not just the camera: wind/turbulence, rotation, lift, drift, parallax, "
    "object interaction or another action that matches the words. Use timeline tl and meaningful staging. "
    "A slow camera push may support the action but cannot be the only motion.\n"
    "- Use a deliberate entrance, sustained action, and an ending pose that can cut to the next shot.\n\n"
    "CORRECTNESS AND SAFETY:\n"
    "- Exact SVG attributes: 'text-anchor','font-size','font-weight','font-family'; rect x,y,width,height; "
    "circle cx,cy,r; path d,stroke,strokeWidth,fill. Animate SVG attributes with attr:{}. "
    "GSAP uses duration (not dur).\n"
    "- Never invent facts, names, numbers, locations or events. An illustrative scene is not documentary footage.\n"
    "- Never use document, window, localStorage, location, navigator, fetch, XMLHttpRequest, eval, "
    "new Function, timers, requestAnimationFrame, Math.random, external URLs or src attributes.\n"
    "- The only SVG root variable is stage. For svg(tag, attrs, parent), pass stage or omit parent; "
    "never pass svg (the helper function) or an invented root such as svgStage.\n"
    "- Write 40–100 lines. Build a designed illustration, not a minimalist icon or decorative motion graphic."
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


def lint(code: str, beat_text: str = "", adjacent_text: str = "") -> list[str]:
    errs: list[str] = []
    if not MIN_CHARS <= len(code) <= MAX_CHARS:
        errs.append(f"code length must be {MIN_CHARS}..{MAX_CHARS} characters (got {len(code)})")
    if "tl" not in code:
        errs.append("code must animate on the tl timeline")
    if code.count("svg(") < 3:
        errs.append("scene needs at least three svg() elements (headline + graphics)")
    if not re.search(r"headline\s*\(|font-?size|fontSize", code):
        errs.append("scene needs a styled headline (use headline([...]) or font-size)")

    if re.search(r",\s*svg\s*\)", code):
        errs.append("invalid SVG parent: pass stage or omit the third argument; svg is a helper function")
    if re.search(r"\bsvgStage\b", code):
        errs.append("undefined SVG root: use the provided stage variable")

    # Syntactically valid icons are not explainers. Physical-event beats need
    # layered subject illustrations, not generic circles/lines/rings.
    story = f"{beat_text} {adjacent_text}".lower()
    physical_terms = (
        r"\btornado\b", r"\bsemi[ -]?truck\b", r"\btruck\b", r"\btrailer\b",
        r"\bcar\b", r"\bvehicle\b", r"\bplane\b", r"\baircraft\b",
        r"\bship\b", r"\bboat\b", r"\btrain\b", r"\bperson\b",
        r"\bpeople\b", r"\bbuilding\b", r"\bhouse\b", r"\bfire\b",
        r"\bflood\b", r"\bwave\b", r"\bmountain\b", r"\bexplosion\b",
        r"\bbridge\b", r"\bearthquake\b",
    )
    physical = any(re.search(term, story) for term in physical_terms)
    path_count = len(re.findall(r"""svg\s*\(\s*(?:'path'|"path")""", code))
    if physical and path_count < 5:
        errs.append(f"physical-event illustration needs at least 5 meaningful SVG paths (got {path_count})")
    if physical and code.count("svg(") < 8:
        errs.append("physical-event illustration needs layered subject, detail and environment (8+ SVG elements)")

    subject_groups = [
        (r"\btornado\b", r"tornado|vortex|funnel"),
        (r"\bsemi[ -]?truck\b|\btruck\b", r"truck|trailer|tractor|cab|lorry"),
        (r"\btrailer\b", r"trailer|truck|axle"),
        (r"\bplane\b|\baircraft\b", r"plane|aircraft|wing|jet"),
        (r"\bship\b|\bboat\b", r"ship|boat|vessel|hull"),
        (r"\bperson\b|\bpeople\b", r"person|figure|human|character"),
        (r"\bfire\b", r"fire|flame|ember"),
        (r"\bflood\b|\bwave\b", r"flood|wave|water|surge"),
    ]
    code_lower = code.lower()
    for trigger, identifiers in subject_groups:
        if re.search(trigger, beat_text.lower()) and not re.search(r"\b(?:" + identifiers + r")\w*\b", code_lower):
            errs.append(f"scene does not name or depict the beat's subject ({trigger})")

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


ROOT = Path(__file__).resolve().parents[1]


def runtime_error(code: str, bg: str, duration: float) -> str | None:
    """Execute the generated scene in the same local Chromium/GSAP environment before accepting it."""
    node = shutil.which("node")
    if not node:
        return "Node.js is unavailable for browser runtime validation"
    template = ROOT / "animation" / "scratch" / "code_scene.html"
    if not template.is_file():
        return "code_scene.html is missing"
    with tempfile.TemporaryDirectory(prefix="scene-runtime-") as tmp:
        page = Path(tmp) / "index.html"
        vendor = Path(tmp) / "vendor"
        vendor.mkdir(parents=True, exist_ok=True)
        shutil.copy2(ROOT / "animation" / "kit" / "vendor" / "gsap.min.js", vendor / "gsap.min.js")
        fonts = Path(tmp) / "fonts"
        fonts.mkdir(parents=True, exist_ok=True)
        for font in (ROOT / "animation" / "kit" / "fonts").glob("*.woff2"):
            shutil.copy2(font, fonts / font.name)
        html = template.read_text(encoding="utf-8")
        html = html.replace("__CODE__", code)
        html = html.replace("__DURATION__", f"{duration:.3f}")
        html = html.replace("__FALLBACK_TEXT__", json.dumps("runtime validation"))
        html = html.replace("__FALLBACK_BG__", json.dumps(bg))
        page.write_text(html, encoding="utf-8")
        script = r"""
const { chromium } = require('playwright');
const { pathToFileURL } = require('url');
(async () => {
  const browser = await chromium.launch({headless:true,args:['--no-sandbox']});
  const page = await browser.newPage({viewport:{width:1080,height:1920}});
  const errors = [];
  page.on('pageerror', e => errors.push(String(e && e.stack || e)));
  page.on('console', m => { if (m.type() === 'error') errors.push(m.text()); });
  await page.goto(pathToFileURL(process.argv[1]).href, {waitUntil:'load'});
  const state = await page.evaluate(() => {
    const timeline = window.__timelines && window.__timelines.main;
    if (timeline) { timeline.progress(0.5); timeline.progress(1); timeline.progress(0); }
    const stage = document.querySelector('#stage');
    const children = stage ? Array.from(stage.children) : [];
    return {
      sceneError: window.__sceneError || null,
      timelineDuration: timeline ? timeline.duration() : 0,
      visuals: children.filter(n => n.tagName.toLowerCase() !== 'text' && n.tagName.toLowerCase() !== 'defs').length,
      children: children.length
    };
  });
  await browser.close();
  if (state.sceneError || errors.length || state.timelineDuration <= 0 || state.visuals < 3) {
    console.error(JSON.stringify({state, errors}));
    process.exit(2);
  }
})().catch(e => { console.error(String(e && e.stack || e)); process.exit(3); });
"""
        env = os.environ.copy()
        kit_modules = str(ROOT / "animation" / "kit" / "node_modules")
        env["NODE_PATH"] = kit_modules + (os.pathsep + env["NODE_PATH"] if env.get("NODE_PATH") else "")
        try:
            result = subprocess.run([node, "-e", script, str(page)], capture_output=True,
                                    text=True, timeout=25, env=env)
        except subprocess.TimeoutExpired:
            return "Chromium runtime validation timed out after 25 seconds"
        if result.returncode:
            detail = (result.stderr or result.stdout or "unknown browser error").strip()
            return detail[-1200:]
    return None


def ask_code(beat: dict, bg: str, accent: str, adjacent_text: str = "") -> str | None:
    if not (LLM_ENABLED and KEY):
        return None
    wire = {"bg": bg, "accent": accent, "duration": round(float(beat["end"]) - float(beat["start"]), 2)}
    messages = [
        {"role": "system", "content": SYSTEM},
        {"role": "user", "content": f"BEAT TEXT: {beat['text']!r}\nDURATION: {wire['duration']}s\n"
                                    f"Palette: bg {wire['bg']}, accent {wire['accent']}\n"
                                    f"ADJACENT STORY CONTEXT (for continuity, not extra text): {adjacent_text!r}\n"
                                    "Design a semantically literal illustration for this exact beat. "
                                    "Do not substitute generic geometry for named subjects. Write the scene code."},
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
        errs = lint(code, beat.get("text", ""), adjacent_text) if code else [f"empty reply (finish_reason={finish or '?'})"]
        if not errs:
            err = syntax_error(code)
            if err:
                errs = [f"JavaScript syntax error: {err}"]
        if not errs:
            err = runtime_error(code, bg, wire["duration"])
            if err:
                errs = [f"browser runtime validation failed: {err}"]
        if not errs:
            return code
        feedback = "; ".join(errs[:3])
        print(f"gen-code: rejected attempt {attempt + 1} ({feedback})", file=sys.stderr)
        messages = messages + [
            {"role": "assistant", "content": code[:4000] or "(empty)"},
            {"role": "user", "content": f"That code was rejected: {feedback}\n"
                                        "Return corrected JavaScript only. Use stage (or omit the parent argument) for every SVG node. "
                                        "Do not use undefined variables. Keep the subject-specific illustration."},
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
        context = " | ".join(
            str(b.get("text", "")) for j, b in enumerate(beats)
            if abs(j - i) <= 1 and str(b.get("text", "")).strip()
        )
        codes.append(ask_code(beat, hint.get("bg", "#0a0a0f"),
                              hint.get("accent", "#ffd400"), context))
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
