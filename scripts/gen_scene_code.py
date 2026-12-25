#!/usr/bin/env python3
"""Ask NVIDIA NIM to author a semantic Three.js explainer scene for each beat.

The model receives a real WebGL scene, camera, lights and GSAP timeline. Code is
subject-checked, syntax-checked and executed in local Chromium before rendering.
Invalid scenes are sent back for repair; code mode refuses to publish placeholder
cards when a scene cannot be made runtime-valid.

    gen_scene_code.py beats.json --out codes.json
"""
from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import socket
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
MAX_TOKENS = int(os.environ.get("GEN_CODE_MAX_TOKENS", "6144"))
RETRIES = max(0, min(4, int(os.environ.get("EXPLAIN_LLM_RETRIES", "3"))))
MIN_CHARS, MAX_CHARS = 150, 9000

SYSTEM = (
    "You are a senior 3D explainer director and technical artist. Create ONE polished, "
    "subject-specific THREE-DIMENSIONAL animated scene for a 1080x1920 vertical short. "
    "Reply with raw JavaScript only.\n"
    "Available: THREE.js, scene, camera, renderer, GSAP (gsap), paused timeline tl, "
    "duration dur, W=1080, H=1920, seeded rand(), clamp(v,a,b), svg(tag,attrs,parent), "
    "headline(lines,opts), label(text,x,y,opts), popIn(mesh,at), fitCamera(subject). The renderer automatically redraws on every tl update.\n\n"
    "STORY AND SUBJECT RULES — highest priority:\n"
    "- Read the current beat and adjacent story context. This shot must explain the words, "
    "not merely decorate them. Keep recurring subjects and visual style consistent across beats.\n"
    "- Do not introduce an unrelated vehicle, person, machine, clock, building, animal or weather event. "
    "Only depict subjects explicitly named or directly implied by the beat/context.\n"
    "- For abstract ideas, build a clear 3D visual metaphor whose parts show the actual relationship "
    "in the words (for example, tangled paths resolving into one clear path). Do not invent factual props.\n"
    "- Put the main subject meshes in a named root THREE.Group (e.g. subject). Keep the ground/background outside it. "
    "Call fitCamera(subject) after building it and before animation; do not override the camera afterwards. "
    "Keep subject dimensions roughly within 2–14 world units; avoid coordinates in the hundreds.\n"
    "- Translate the meaning into a specific visual: complexity/simplification = one coherent mechanism whose parts become organized; time/duration = a readable clock, calendar or timeline with the stated intervals; focus = one central work subject while distractions recede. Reuse the same metaphor across related beats.\n"
    "- A viewer must understand the idea with the headline hidden. Do not substitute a pile of cubes, floating blocks or generic pillars for a meaningful object or relationship.\n"
    "- Build a real 3D composition from THREE.Mesh objects, geometry and materials. Use meaningful "
    "silhouettes, multiple components, depth, scale, overlap, lighting, shadows and a deliberate camera angle. "
    "At least 3 visible meshes; not three arbitrary cubes or floating geometric placeholders.\n"
    "- Physical subjects must be recognisable from their shape and components, not just a text label. "
    "Show the action being described and the relationship between the subjects.\n"
    "- Fill the central frame with the scene. Use a designed environment/background, foreground and "
    "subject lighting; avoid mostly empty black space and tiny objects.\n"
    "- Continue or evolve the previous beat's subject when the narration continues. Do not reset to "
    "a new unrelated composition on every beat.\n\n"
    "ANIMATION AND TYPE:\n"
    "- Animate the subject's action with tl (rotation, translation, deformation, interaction, lift, "
    "assembly, separation, flow, etc.). A camera push alone is not enough. The scene is rendered "
    "automatically when tl updates.\n"
    "THREE.Object3D.scale is a Vector3: never tween {scale:0} on a Mesh. Tween mesh.scale with {x,y,z}, or use popIn(mesh,at).\n"
    "- Use headline([...],{y:300,size:82,color}) for a short phrase (1–2 lines, <=22 chars/line), "
    "using only words from the beat. Use label() only when a label clarifies a real object. "
    "Keep text above y=1100; burned captions occupy the lower third.\n"
    "- Use rand() for deterministic variation; never Math.random.\n\n"
    "TECHNICAL RULES:\n"
    "- Use only THREE.js objects and the provided helpers. Add meshes/groups/lights to scene. "
    "Use standard materials with readable contrast. No external textures, URLs or network.\n"
    "- The only SVG root is stage (hidden inside svg helper); use headline/label rather than raw DOM.\n"
    "- Never use document, window, localStorage, location, navigator, fetch, XMLHttpRequest, eval, "
    "new Function, timers, requestAnimationFrame or external assets.\n"
    "- Write 40–110 lines of valid JavaScript. No markdown or explanations."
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
    if "THREE." not in code or "scene.add" not in code:
        errs.append("scene must create THREE.js objects and add them to scene")
    if not re.search(r"fitCamera\s*\(", code):
        errs.append("scene must call fitCamera(subject) so the 3D subject is framed")
    three_objects = len(re.findall(r"new\s+THREE\.", code))
    if three_objects < 3:
        errs.append(f"scene needs at least 3 THREE.js objects/geometries/materials (got {three_objects})")
    if not re.search(r"headline\s*\(|font-?size|fontSize", code):
        errs.append("scene needs a styled headline (use headline([...]))")

    if re.search(r"\bsvgStage\b|,\s*svg\s*\)", code):
        errs.append("invalid SVG root/parent: use headline() or the provided stage-backed svg() helper")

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
    mesh_count = len(re.findall(r"new\s+THREE\.Mesh\s*\(", code))
    if physical and mesh_count < 3:
        errs.append(f"physical-event scene needs at least 3 subject meshes (got {mesh_count})")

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

def normalize_three_code(code: str) -> str:
    """Repair two safe, deterministic Three.js idioms before lint/runtime checks."""
    code = re.sub(r"\bMath\.random\s*\(\s*\)", "rand()", code)

    def vectorize(props: str) -> str:
        return re.sub(
            r"\bscale\s*:\s*([^,}]+)",
            lambda m: "x:" + m.group(1).strip() + ",y:" + m.group(1).strip() + ",z:" + m.group(1).strip(),
            props,
        )

    single = re.compile(r"((?:tl|gsap)\.(?:from|to)\(\s*)([A-Za-z_$][\w$]*)\s*,\s*\{([^{}]*)\}")
    code = single.sub(lambda m: m.group(1) + m.group(2) + ".scale, {" + vectorize(m.group(3)) + "}", code)

    pair = re.compile(r"((?:tl|gsap)\.fromTo\(\s*)([A-Za-z_$][\w$]*)\s*,\s*\{([^{}]*)\}\s*,\s*\{([^{}]*)\}")
    code = pair.sub(
        lambda m: m.group(1) + m.group(2) + ".scale, {" + vectorize(m.group(3)) +
                  "}, {" + vectorize(m.group(4)) + "}",
        code,
    )
    return code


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
    """Execute the generated Three.js scene in local Chromium before accepting it."""
    node = shutil.which("node")
    if not node:
        return "Node.js is unavailable for browser runtime validation"
    template = ROOT / "animation" / "scratch" / "code_scene.html"
    if not template.is_file():
        return "code_scene.html is missing"
    with tempfile.TemporaryDirectory(prefix="scene-runtime-") as tmp:
        root = Path(tmp)
        page = root / "index.html"
        vendor = root / "vendor"
        vendor.mkdir(parents=True, exist_ok=True)
        shutil.copy2(ROOT / "animation" / "kit" / "vendor" / "gsap.min.js", vendor / "gsap.min.js")
        fonts = root / "fonts"
        fonts.mkdir(parents=True, exist_ok=True)
        for font in (ROOT / "animation" / "kit" / "fonts").glob("*.woff2"):
            shutil.copy2(font, fonts / font.name)
        three_src = ROOT / "animation" / "kit" / "node_modules" / "three" / "build"
        three_dst = vendor / "three"
        shutil.copytree(three_src, three_dst)
        html = template.read_text(encoding="utf-8")
        html = html.replace("__CODE__", code)
        html = html.replace("__DURATION__", f"{duration:.3f}")
        page.write_text(html, encoding="utf-8")

        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        server = subprocess.Popen([sys.executable, "-m", "http.server", str(port), "--bind", "127.0.0.1"],
                                  cwd=tmp, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        script = r"""
const { chromium } = require('playwright');
(async () => {
  const browser = await chromium.launch({headless:true,args:[
    '--no-sandbox','--use-gl=angle','--use-angle=swiftshader','--enable-webgl','--ignore-gpu-blocklist'
  ]});
  const page = await browser.newPage({viewport:{width:1080,height:1920}});
  const errors = [];
  page.on('pageerror', e => errors.push(String(e && e.stack || e)));
  page.on('console', m => { if (m.type() === 'error') errors.push(m.text()); });
  await page.goto(process.argv[1], {waitUntil:'load'});
  const state = await page.evaluate(() => {
    const timeline = window.__timelines && window.__timelines.main;
    if (timeline) { timeline.progress(0.5); timeline.progress(1); timeline.progress(0); }
    let meshes = 0;
    if (window.__scene3d) window.__scene3d.traverse(o => { if (o.isMesh) meshes++; });
    return {
      sceneError: window.__sceneError || null,
      cameraFitted: !!window.__cameraFitted,
      timelineDuration: timeline ? timeline.duration() : 0,
      meshes,
      renderCount: window.__renderCount || 0,
      canvasWidth: document.querySelector('#scene3d')?.width || 0
    };
  });
  await browser.close();
  if (state.sceneError || errors.length || !state.cameraFitted || state.timelineDuration <= 0 ||
      state.meshes < 3 || state.renderCount < 1 || state.canvasWidth !== 1080) {
    console.error(JSON.stringify({state, errors}));
    process.exit(2);
  }
})().catch(e => { console.error(String(e && e.stack || e)); process.exit(3); });
"""
        env = os.environ.copy()
        kit_modules = str(ROOT / "animation" / "kit" / "node_modules")
        env["NODE_PATH"] = kit_modules + (os.pathsep + env["NODE_PATH"] if env.get("NODE_PATH") else "")
        try:
            time.sleep(0.15)
            result = subprocess.run([node, "-e", script, f"http://127.0.0.1:{port}/index.html"],
                                    capture_output=True, text=True, timeout=35, env=env)
        except subprocess.TimeoutExpired:
            return "Three.js Chromium runtime validation timed out after 35 seconds"
        finally:
            server.terminate()
            try:
                server.wait(timeout=3)
            except subprocess.TimeoutExpired:
                server.kill()
        if result.returncode:
            detail = (result.stderr or result.stdout or "unknown browser error").strip()
            if "Cannot assign to read only property 'scale'" in detail:
                return ("THREE.Object3D.scale is a Vector3, not a scalar property. "
                        "Do not tween {scale:0} on a Mesh. Use tl.from(mesh.scale, "
                        "{x:0.1,y:0.1,z:0.1,duration:0.5}) or popIn(mesh, at).")
            return detail[-1600:]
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
        code = normalize_three_code(extract_code(content or ""))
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
                                        "Return corrected JavaScript only. Keep the actual 3D subject meshes, call fitCamera(subject), "
                                        "animate Three.js vectors with x/y/z, use popIn(mesh, at) for entrances, "
                                        "and preserve the transcript-grounded visual metaphor."},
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
