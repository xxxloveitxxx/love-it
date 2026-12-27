#!/usr/bin/env python3
"""Generate per-beat scene specs for the /scratch runtime, from the transcript.

Each beat of the picked short becomes a scene spec (shapes, text, motion,
timing). NVIDIA NIM authors the specs; a deterministic, transcript-grounded
fallback is used when the model is unavailable or returns something invalid.

Nothing is invented: the fallback only uses words from the beat, and the prompt
tells the model to do the same.

    gen_scene_specs.py words.json --start 12.0 --end 42.0 --out specs.json
"""
from __future__ import annotations

import argparse
import importlib.util
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
E = os.environ.get


def env(name: str, default: str) -> str:
    v = E(name)
    return default if v is None or v == "" else v


URL = env("EXPLAIN_LLM_BASE_URL", "https://generativelanguage.googleapis.com/v1beta/openai").rstrip("/")
MODEL = env("EXPLAIN_LLM_MODEL", "gemini-3.5-flash-lite")
KEY = env("EXPLAIN_LLM_KEY", env("GEMINI_API_KEY", ""))
TIMEOUT = float(env("EXPLAIN_LLM_TIMEOUT", "55"))
RETRIES = max(0, min(3, int(env("EXPLAIN_LLM_RETRIES", "1"))))
LLM_ENABLED = env("GEN_SCENES_LLM", env("EXPLAIN_LLM", "1")) != "0"

ACCENTS = ["#ffd400", "#ff5c5c", "#4cc9f0", "#b8ff5c", "#c084fc"]
BACKGROUNDS = ["#0a0a0f", "#101018", "#0d1014"]
TERMINAL = ("?", "!", "…", ".")


def _load_scratch_build():
    spec = importlib.util.spec_from_file_location("scratch_build", ROOT / "animation" / "scratch" / "build.py")
    mod = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(mod)
    return mod


_sc = _load_scratch_build()


def validate(spec: dict) -> list[str]:
    return _sc.validate(spec)


# --- beats -----------------------------------------------------------------

def split_beats(words: list[dict], start: float, end: float, max_beat: float = 4.5) -> list[dict]:
    """Contiguous, time-bounded beats tiling [start, end] (silence becomes empty beats).

    Time windows guarantee every beat is <= max_beat and the window is fully
    covered, which keeps the stitched video free of black gaps.
    """
    beats: list[dict] = []
    t = float(start)
    while t < end - 1e-6:
        w_end = min(t + max_beat, end)
        # Do not create a tiny final scene where every gesture collapses into
        # the same instant. Borrow time from the preceding window so the tail
        # beat has enough room for a readable setup, action and result.
        remainder = end - w_end
        if 1e-6 < remainder < 2.0 and w_end < end:
            w_end = end - 2.0
        picked = [w for w in words
                  if t <= (float(w.get("s", 0)) + float(w.get("e", 0))) / 2 < w_end]
        if not picked:  # sparse beat: take anything overlapping the window
            picked = [w for w in words if float(w.get("e", 0)) > t and float(w.get("s", 0)) < w_end]
        text = " ".join(str(w.get("w", "")) for w in picked).strip()
        beats.append({"start": round(t, 3), "end": round(w_end, 3), "text": text})
        t = w_end
    return beats or [{"start": start, "end": end, "text": ""}]


# --- deterministic fallback -------------------------------------------------

def _clean(text: str) -> str:
    return re.sub(r"\s+", " ", (text or "").strip())


def _wrap(text: str, width: int, max_lines: int) -> list[str]:
    words, lines, cur = text.split(), [], ""
    for w in words:
        trial = f"{cur} {w}".strip()
        if len(trial) <= width or not cur:
            cur = trial
        else:
            lines.append(cur)
            cur = w
            if len(lines) == max_lines:
                break
    if cur and len(lines) < max_lines:
        lines.append(cur)
    return lines or [""]


def fallback_spec(text: str, duration: float, index: int) -> dict:
    """A transcript-grounded kinetic-type scene; only uses words from `text`."""
    accent = ACCENTS[index % len(ACCENTS)]
    bg = BACKGROUNDS[index % len(BACKGROUNDS)]
    words = _clean(text).split()
    head = _wrap(" ".join(words[:7]), 16, 2)
    tail = _clean(" ".join(words[7:16]))

    if not words:
        return {"duration": round(duration, 3), "bg": bg, "accent": accent, "elements": [
            {"type": "circle", "x": 540, "y": 900, "r": 130, "color": accent, "anim": "draw", "delay": 0.1, "dur": 1.0, "sw": 4},
            {"type": "line", "x1": 300, "y1": 1150, "x2": 780, "y2": 1150, "color": accent, "anim": "draw", "delay": 0.4, "dur": 0.8, "sw": 5},
        ]}

    elements = [
        {"type": "rect", "x": 150, "y": 300, "w": 780, "h": 8, "color": accent, "anim": "wipe", "delay": 0.05, "dur": 0.5},
        {"type": "text", "text": head, "x": 540, "y": 780, "size": 96, "weight": 800,
         "color": "#ffffff", "anim": "rise", "delay": 0.15, "dur": 0.6},
    ]
    if index % 2 == 0:
        elements.append({"type": "circle", "x": 540, "y": 1000, "r": 140, "color": accent,
                         "anim": "draw", "delay": 0.35, "dur": 0.8, "sw": 5})
    else:
        elements.append({"type": "line", "x1": 300, "y1": 1000, "x2": 780, "y2": 1000,
                         "color": accent, "anim": "draw", "delay": 0.35, "dur": 0.7, "sw": 6})
    if tail:
        elements.append({"type": "text", "text": _wrap(tail, 26, 2), "x": 540, "y": 1180,
                         "size": 52, "weight": 600, "color": "#cfcfd6", "anim": "fade",
                         "delay": 0.55, "dur": 0.6})
    return {"duration": round(duration, 3), "bg": bg, "accent": accent, "elements": elements}


# --- NVIDIA NIM -------------------------------------------------------------

def _prompt(beats: list[dict]) -> str:
    lines = [f"Beat {i} ({b['start']:.1f}-{b['end']:.1f}s, {b['end'] - b['start']:.1f}s): {b['text']}"
             for i, b in enumerate(beats)]
    return (
        "You are an animation director. For each transcript beat below, output one scene "
        "spec for a 1080x1920 vertical short. Reply with JSON only: "
        '{"scenes":[{"duration":<seconds>,"bg":<"#rrggbb" or {"from","to"}>,"accent":"#rrggbb",'
        '"elements":[...]}]} with exactly one scene per beat, in order.\n'
        "Element schema (omit a field to use its default):\n"
        '  {"type":"text","text":<str or [short lines]>,"x","y","size","weight","color","align","anim",'
        '"delay","dur"}\n'
        '  {"type":"rect"|"bar","x","y","w","h","color","fill","stroke","radius","anim","delay","dur"}\n'
        '  {"type":"circle"|"dot","x","y","r","fill","stroke","color","anim","delay","dur"}\n'
        '  {"type":"line","x1","y1","x2","y2","color","sw","anim","delay","dur"}\n'
        "Rules: anim is one of fade,rise,drop,slide,scale,wipe,grow,draw,pop. "
        "Use 3-8 elements. Coordinates are within 1080x1920; keep text within ~900px wide and "
        "3 short lines max (<= 8 words per line). duration must equal the beat length. "
        "Keep all text above y=1300: the lower area holds the burned captions. "
        "Ground everything in the beat text: do NOT invent facts, names, or numbers; if none "
        "appear, do not show any. Vary layout and colour between beats; make it feel designed, "
        "not a template.\n\n"
        "BEATS:\n" + "\n".join(lines)
    )


def ask_nim(beats: list[dict]) -> list[dict] | None:
    body = json.dumps({
        "model": MODEL,
        "temperature": 0.7,
        "top_p": 0.95,
        "max_tokens": 4096,
        "stream": False,
        "chat_template_kwargs": {"enable_thinking": False},
        "response_format": {"type": "json_object"},
        "messages": [
            {"role": "system", "content": "You reply with JSON only, no prose."},
            {"role": "user", "content": _prompt(beats)},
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
                content = re.sub(r"^" + re.escape(fence) + r"(?:json)?\s*|\s*" + re.escape(fence) + r"$",
                                 "", content, flags=re.I).strip()
            if not content.startswith("{"):
                content = content[content.find("{"):]
            data = json.loads(content)
            scenes = data.get("scenes") if isinstance(data, dict) else data
            return scenes if isinstance(scenes, list) else None
        except urllib.error.HTTPError as exc:
            print(f"gen: LLM request failed (HTTP {exc.code})", file=sys.stderr)
            if exc.code not in (408, 425, 429) and exc.code < 500:
                return None
        except Exception as exc:  # noqa: BLE001
            print(f"gen: LLM request failed ({exc})", file=sys.stderr)
        time.sleep(min(1.5 * (attempt + 1), 4.0))
    return None


NUM_FIELDS = ("x", "y", "x1", "y1", "x2", "y2", "w", "h", "r", "radius",
              "size", "weight", "delay", "dur", "sw", "tracking")


def _coerce(spec: dict) -> dict:
    """Repair common model slips (numeric strings, long text, unknown anim) before validation."""
    els = spec.get("elements")
    if not isinstance(els, list):
        return spec
    spec["elements"] = els[: _sc.MAX_ELEMENTS]
    for e in spec["elements"]:
        if not isinstance(e, dict):
            continue
        for k in NUM_FIELDS:
            v = e.get(k)
            if isinstance(v, str):
                try:
                    e[k] = float(v)
                except ValueError:
                    pass
        if e.get("type") == "text":
            txt = e.get("text")
            if isinstance(txt, str) and (len(txt) > _sc.MAX_TEXT or "\n" in txt):
                e["text"] = _wrap(txt, 26, 3)
            elif isinstance(txt, list) and (len(txt) > 3 or any(len(str(x)) > 34 for x in txt)):
                e["text"] = _wrap(" ".join(str(x) for x in txt), 26, 3)[:3]
        if e.get("anim") and e["anim"] not in _sc.ANIMS:
            e["anim"] = "fade"
    return spec


def generate_specs(beats: list[dict], use_llm: bool = True) -> tuple[list[dict], str]:
    """Return (specs, planner) where planner is 'llm', 'llm_rejected' or 'rules'."""
    scenes = ask_nim(beats) if (use_llm and LLM_ENABLED and KEY) else None
    specs = []
    accepted = 0
    for i, beat in enumerate(beats):
        dur = max(0.8, beat["end"] - beat["start"])
        spec = scenes[i] if scenes and i < len(scenes) and isinstance(scenes[i], dict) else None
        if spec is not None:
            spec = _coerce(spec)
            errs = validate(spec)
            if errs:
                print(f"gen: beat {i} model scene rejected ({'; '.join(errs[:3])}); using fallback",
                      file=sys.stderr)
                spec = None
            else:
                accepted += 1
        if spec is None:
            spec = fallback_spec(beat["text"], dur, i)
        spec["duration"] = round(dur, 3)
        specs.append(spec)
    planner = "llm" if accepted else ("llm_rejected" if scenes else "rules")
    return specs, planner


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("words")
    ap.add_argument("--start", type=float, required=True)
    ap.add_argument("--end", type=float, required=True)
    ap.add_argument("--out", default="specs.json")
    ap.add_argument("--no-llm", action="store_true")
    a = ap.parse_args()
    words = json.loads(Path(a.words).read_text(encoding="utf-8"))
    beats = split_beats(words, a.start, a.end)
    specs, planner = generate_specs(beats, use_llm=not a.no_llm)
    out = [{"start": b["start"], "end": b["end"], "text": b["text"], "spec": s}
           for b, s in zip(beats, specs)]
    Path(a.out).write_text(json.dumps({"planner": planner, "scenes": out}, indent=2), encoding="utf-8")
    print(f"gen: {len(out)} scene(s), planner={planner} -> {a.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
