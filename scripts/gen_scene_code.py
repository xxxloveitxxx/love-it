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
PLAN_MAX_TOKENS = int(os.environ.get("GEN_PLAN_MAX_TOKENS", "700"))
RETRIES = max(0, min(4, int(os.environ.get("EXPLAIN_LLM_RETRIES", "3"))))
MIN_CHARS, MAX_CHARS = 150, 9000

SYSTEM = (
    "You are a senior 3D art director and technical artist for premium editorial explainers. "
    "Create ONE polished, subject-specific THREE-DIMENSIONAL animated shot for a 1080x1920 vertical short. "
    "Reply with raw JavaScript only.\n"
    "Available: THREE.js, scene, camera, renderer, GSAP (gsap), paused timeline tl, "
    "duration dur, W=1080, H=1920, seeded rand(), clamp(v,a,b), svg(tag,attrs,parent), "
    "headline(lines,opts), label(text,x,y,opts), popIn(mesh,at), fitCamera(subject). "
    "The renderer redraws on every tl update.\n\n"
    "EDITORIAL DIRECTION — follow this before adding detail:\n"
    "- Think like a director making one memorable shot for a high-end 3D motion-design film, "
    "not a programmer filling the frame with primitives. Use one clear visual idea and one dominant hero subject.\n"
    "- Interpret the whole short story, not just the current phrase. The full transcript and adjacent beats are provided. "
    "Keep the same visual world, camera style, material language and gold accent throughout the short. Reuse a hero "
    "only while the story stays with that subject; when narration shifts to a new event or actor, introduce a "
    "recognizable new hero inside the same visual world. Never repeat one physical mechanism just to create continuity. "
    "If an action truly continues, carry its previous end state forward rather than resetting it.\n"
    "- The shot must communicate the spoken idea even when every word of on-screen text is hidden. "
    "Choose a specific, instantly readable action and show its cause/effect relationship.\n"
    "- For abstract ideas, choose one precise metaphor directly supported by the story. Do not add random props, "
    "generic pillars, piles of cubes, floating blocks, decorative HUDs or unrelated scenery.\n"
    "- No low-poly game look, no stick people made from a sphere and cylinders, no tiny figures lost in a huge room, "
    "no flat wall filling the background, and no empty black void. Avoid primitive-only human or hero models.\n"
    "- Model recognizable silhouettes with purposeful components: layered/beveled forms, curved surfaces, seams, joints, "
    "page edges, strings, handles, spokes or other details that identify the subject. Use at least three purposeful "
    "Mesh objects (one clean form can be a force), but do not add detail that does not help recognition.\n"
    "- Use refined PBR materials (MeshPhysicalMaterial or MeshStandardMaterial), smooth geometry, controlled roughness, "
    "soft contact shadows, a motivated key light and a contrasting rim/fill. The look should feel like a premium product "
    "render / editorial 3D diorama, not grey clay primitives.\n"
    "- The hero must be bright: ivory, warm white or gold, clearly lighter than the deep-blue ground. Never render the "
    "hero in near-black, and never let a dark object sit on the dark background. Screens, panels and signs need an "
    "emissive or bright face so their surface reads at thumbnail size.\n\n"
    "SHOW THE LITERAL SITUATION — mandatory:\n"
    "- Depict what the beat names: the person, the room, the doorway, the group, the phone, the page. A viewer who "
    "cannot hear the audio and cannot read any label must still see who is doing what to whom.\n"
    "- One action and one visible change per shot. Choose the action the narration states, not a metaphor that needs "
    "explaining: a door closing, a crowd turning away, a light going out, a hand pulling something back.\n"
    "- Never invent labelled forces such as 'certainty bar', 'doubt weight' or 'resolve'. Abstract bars, plates, pillars "
    "and orbs are allowed only when the transcript names that object. Labels are a last resort: at most one, and only a "
    "word that appears verbatim in this beat.\n"
    "- Play the change over the whole beat: hold the BEFORE state briefly, animate the change through the middle, then "
    "hold the AFTER state. No instant jumps and no state that is already reached before the shot starts.\n"
    "- If the beat is abstract, show the concrete instance of it: someone at a door, a hand on a handle, a phone with "
    "messages. Do not draw the abstraction itself.\n"
    "- Use at most one human figure. When several people speak, show the phone, message or note that carries their words "
    "instead of a crowd; intersections of meshes read as broken geometry, so figures stand clear of doors and walls.\n"
    "- The whole action belongs inside subject: the door, the figure, the crowd, the weight. fitCamera only frames "
    "subject, so anything left outside is cut or left tiny.\n"
    "- Keep the deep-blue scene colour as the background: never add a wall, backdrop, ground plane or large panel "
    "behind the hero, and never let a floor edge cross the frame. A small plinth directly under the hero is enough.\n"
    "- Follow the SHOT PLAN exactly: its HERO, MECHANISM and CHANGE specify the geometry.\n\n"
    "PORTRAIT COMPOSITION — mandatory:\n"
    "- Design for a PHONE held vertically. The hero arrangement must be tall and compact, not a wide landscape diorama. "
    "Keep the important silhouette inside a narrow central column; stack, stagger or angle supporting elements vertically.\n"
    "- The projected hero subject must occupy 42% to 88% of the frame height after fitCamera(subject, 1.12). "
    "A wide subject may be shown in a tight 3/4 close-up or diagonal composition; do not solve framing by shrinking it.\n"
    "- Keep the hero in the middle safe band. Leave the top 150..360 px for the small headline and the bottom 1450..1850 px "
    "clear for burned captions. Keep the key object away from both zones.\n"
    "- Compose the action along the vertical axis: stack it, sink it, raise it or close it from above so it fills a 9:16 "
    "frame. Never a wide left-right standoff.\n"
    "- Do not include a huge floor, horizon, wide ring of posts or oversized environment that forces the camera far away. "
    "If a floor is needed it goes inside subject and its edge must never show in frame.\n"
    "- Put every important hero mesh in a named root THREE.Group (e.g. subject). Call fitCamera(subject, 1.12) after building "
    "it and before animation. fitCamera automatically attaches this subject root to the rendered scene, so explicit scene.add(subject) is optional. Keep the main subject roughly 2..10 world units tall; avoid coordinates in the hundreds.\n"
    "- Use a deliberate three-quarter camera angle and strong foreground/midground separation. The scene must read clearly "
    "as a thumbnail before motion starts.\n\n"
    "ANIMATION AND TYPE:\n"
    "- One action, played in three acts: hold BEFORE for the first 10-15% of dur, animate the change across 40-75% of "
    "dur, then hold AFTER to the end. Animate actual subject meshes; never snap to the after state at t=0.\n"
    "- The change must be the one the beat names. Do not loop tiny idle movement and do not stack unrelated gestures.\n"
    "- THREE.Object3D.scale is a Vector3: never tween {scale:0} on a Mesh. Tween mesh.scale with {x,y,z}, or use "
    "popIn(mesh, at).\n"
    "- Use headline([...],{y:210,size:56,color:0xf3c56b}) for one short phrase (1 or 2 lines, <=22 chars per line), "
    "using only words from the beat. The headline is secondary to the visual. Use at most one label, and only a word "
    "that appears verbatim in the beat; prefer no label at all.\n"
    "- Keep a consistent restrained palette across all beats: deep blue/slate environment, warm ivory highlights, "
    "and one muted gold accent (#f3c56b). Add a semantic warning colour only when the words justify it.\n"
    "- Use rand() for deterministic variation; never Math.random.\n\n"
    "TECHNICAL RULES:\n"
    "- Use only THREE.js objects and the provided helpers. Add meshes/groups/lights to scene. No external textures, "
    "URLs, network calls, file access or imported assets.\n"
    "- Use headline/label rather than raw DOM. Never use document, window, localStorage, location, navigator, fetch, "
    "XMLHttpRequest, eval, new Function, timers, requestAnimationFrame or external assets.\n"
    "- Write 55..140 lines of valid JavaScript. Return code only; no markdown or explanations."
)

PLAN_SYSTEM = (
    "You are the lead storyboard artist for a premium vertical 3D explainer. "
    "Plan ONE shot for the CURRENT BEAT, not a generic illustration of the whole short. "
    "The current beat's new information must determine the claim, hero and action. "
    "Use the surrounding context only to resolve pronouns and understand why this beat matters. "
    "Reply with JSON only, no markdown, with exactly these keys: claim, hero, mechanism, before, after, steps, labels. "
    "claim: the idea this beat adds, in 14 words or fewer. "
    "hero: the recognizable concrete object this beat turns on: the door, the phone, the page, the sign, the room. "
    "Prefer the object that carries the words (a phone showing messages, a note, a sign) over groups of people, which "
    "render as featureless capsules. Never more than one figure. Never an abstract bar, plate, pillar or orb unless the "
    "words name one. "
    "mechanism: the plain physical action that happens, described so a viewer could see it "
    "(the door is pulled shut, the group turns away, the light goes out). "
    "before and after: visible start and end states of this beat's action. "
    "steps: exactly three ordered visual actions that transform before into after. "
    "labels: only words that appear verbatim in this beat and name something visible, at most one; otherwise []. "
    "CONTINUITY: Keep a consistent material language, palette and cinematic world, but do not reuse the previous "
    "beat's mechanism when the narration adds a new idea. If the same action genuinely continues, set BEFORE to the "
    "previous beat's AFTER and visibly advance it; never restart from the old initial state. "
    "A different beat may require a different hero or mechanism. Do not force every idea into pressure, weights, "
    "bars, pillars, shrinking columns or generic balance metaphors. "
    "Choose the simplest concrete action that explains THIS beat without its captions. "
    "Compose the action vertically for a 9:16 frame. Avoid inventing facts or props not supported by the narration."
)


def _parse_plan(text: str) -> dict | None:
    start, end = text.find("{"), text.rfind("}")
    if start < 0 or end <= start:
        return None
    try:
        data = json.loads(text[start:end + 1])
    except Exception:  # noqa: BLE001
        return None
    if not isinstance(data, dict):
        return None
    plan = {}
    for key in ("claim", "hero", "mechanism", "before", "after"):
        value = str(data.get(key) or "").strip()
        if not value:
            return None
        plan[key] = value[:220]
    steps = data.get("steps")
    if isinstance(steps, str):
        steps = [steps]
    steps = [str(step).strip()[:120] for step in (steps or []) if str(step).strip()][:3]
    if not steps:
        return None
    while len(steps) < 3:
        steps.append("")
    plan["steps"] = steps
    labels = data.get("labels")
    if isinstance(labels, str):
        labels = [labels]
    plan["labels"] = [str(label).strip()[:28] for label in (labels or []) if str(label).strip()][:2]
    return plan


def _plan_tokens(value: str) -> set[str]:
    """Small lexical normalizer for spotting a repeated visual mechanism."""
    stop = {
        "the", "and", "for", "from", "with", "that", "this", "into", "onto",
        "its", "their", "your", "his", "her", "are", "was", "were", "has",
        "have", "had", "then", "than", "while", "when", "where", "which",
        "who", "what", "one", "same", "over", "under", "about", "through",
        "there", "here", "being", "be", "of", "to", "in", "on", "at", "by",
        "as", "a", "an", "is", "it", "or", "but", "up", "down",
    }
    tokens = []
    for word in re.findall(r"[a-z0-9]+", str(value or "").lower()):
        if len(word) < 3 or word in stop:
            continue
        if len(word) > 5 and word.endswith("ing"):
            word = word[:-3]
            if len(word) > 2 and word[-1] == word[-2]:
                word = word[:-1]
        elif len(word) > 4 and word.endswith("ies"):
            word = word[:-3] + "y"
        elif len(word) > 4 and word.endswith("ed"):
            word = word[:-2]
        elif len(word) > 4 and word.endswith("es"):
            word = word[:-2]
        elif len(word) > 3 and word.endswith("s"):
            word = word[:-1]
        tokens.append(word)
    return set(tokens)


def _overlap_ratio(a: set[str], b: set[str]) -> float:
    if not a or not b:
        return 0.0
    return len(a & b) / min(len(a), len(b))


def _plan_redundancy_reason(plan: dict, previous_plans: list[dict] | None = None) -> str | None:
    """Reject a repeated mechanism unless the previous beat's end state is carried forward."""
    current_mechanism = _plan_tokens(plan.get("mechanism", ""))
    current_hero = _plan_tokens(plan.get("hero", ""))
    current_before = _plan_tokens(plan.get("before", ""))
    for index, previous in enumerate(previous_plans or []):
        previous_mechanism = _plan_tokens(previous.get("mechanism", ""))
        previous_hero = _plan_tokens(previous.get("hero", ""))
        previous_after = _plan_tokens(previous.get("after", ""))
        shared_mechanism = len(current_mechanism & previous_mechanism)
        mechanism_overlap = _overlap_ratio(current_mechanism, previous_mechanism)
        same_mechanism = (
            shared_mechanism >= 3 and mechanism_overlap >= 0.50
        ) or (
            _overlap_ratio(current_hero, previous_hero) >= 0.75
            and shared_mechanism >= 2 and mechanism_overlap >= 0.45
        )
        if same_mechanism and _overlap_ratio(current_before, previous_after) < 0.60:
            return (
                f"repeats beat {index + 1}'s hero/mechanism without continuing its AFTER state; "
                "choose a new beat-specific action or start from the previous AFTER"
            )
    return None


def plan_shot(
    beat: dict,
    adjacent_text: str = "",
    previous_plans: list[dict] | None = None,
) -> dict | None:
    if not (LLM_ENABLED and KEY):
        return None

    history = "\n".join(
        f"BEAT {i + 1}: CLAIM={p.get('claim', '')}; HERO={p.get('hero', '')}; "
        f"MECHANISM={p.get('mechanism', '')}; AFTER={p.get('after', '')}"
        for i, p in enumerate(previous_plans or [])
    ) or "(none)"
    messages = [
        {"role": "system", "content": PLAN_SYSTEM},
        {"role": "user", "content": (
            f"CURRENT BEAT (this is the shot to explain): {beat.get('text', '')!r}\n"
            f"SHORT CONTEXT (use only to understand the current beat): {adjacent_text!r}\n"
            f"PREVIOUS SHOT PLANS:\n{history}\n"
            "Create the next distinct shot. Preserve a shared visual world, not a repeated mechanism. "
            "When this beat continues the same action, its BEFORE must match the previous AFTER and its "
            "three steps must visibly advance that state. When the narration changes subject or adds a new "
            "event, choose a new beat-specific hero/action. Return the JSON plan."
        )},
    ]
    for attempt in range(3):
        try:
            content, _ = _post(messages, PLAN_MAX_TOKENS)
        except urllib.error.HTTPError as exc:
            if exc.code not in (408, 425, 429) and exc.code < 500:
                return None
            content = None
        except Exception:  # noqa: BLE001
            content = None

        plan = _parse_plan(content or "")
        if plan:
            repetition = _plan_redundancy_reason(plan, previous_plans)
            if not repetition:
                return plan
            print(f"gen-code: storyboard rejected ({repetition})", file=sys.stderr)
            feedback = repetition
        else:
            feedback = "response was not valid JSON with all required storyboard fields"

        messages.extend([
            {"role": "assistant", "content": content or "(invalid storyboard response)"},
            {"role": "user", "content": (
                f"REJECTED: {feedback}. Generate a genuinely different, current-beat-specific shot plan. "
                "Do not merely rename the previous objects. If this is a true continuation, use the previous "
                "AFTER as this shot's BEFORE and describe the next physical change. Otherwise change the hero "
                "or the causal mechanism so the new narration is explained. Return JSON only."
            )},
        ])
    return None


def plan_brief(plan: dict) -> str:
    steps = " / ".join(f"{i + 1}) {step}" for i, step in enumerate(plan["steps"]) if step)
    labels = ", ".join(plan.get("labels") or []) or "(none)"
    return (f"CLAIM: {plan['claim']}\nHERO: {plan['hero']}\nMECHANISM: {plan['mechanism']}\n"
            f"BEFORE: {plan['before']}\nAFTER: {plan['after']}\nSTEPS: {steps}\n"
            f"LABEL (verbatim from beat, else none): {labels}")


def plan_header(plan: dict) -> str:
    return (f"// CLAIM: {plan['claim']}\n// MECHANISM: {plan['mechanism']}\n"
            f"// CHANGE: {plan['before']} -> {plan['after']}\n")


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
    if "THREE." not in code:
        errs.append("scene must create THREE.js objects")
    if not re.search(r"fitCamera\s*\(", code):
        errs.append("scene must call fitCamera(subject) so the 3D subject is framed")
    three_objects = len(re.findall(r"new\s+THREE\.", code))
    if three_objects < 6:
        errs.append(f"scene needs at least 6 purposeful THREE.js objects/geometries/materials (got {three_objects})")
    mesh_count = len(re.findall(r"new\s+THREE\.Mesh\s*\(", code))
    # Count both tl.to(...) and chained .to(...) calls.
    tween_count = len(re.findall(r"(?:tl|gsap)\s*\.\s*(?:to|from|fromTo)\s*\(|\)\s*\.\s*(?:to|from|fromTo)\s*\(", code))
    if tween_count < 3:
        errs.append(f"scene needs at least 3 deliberate timeline actions (got {tween_count})")
    if not re.search(r"headline\s*\(|font-?size|fontSize", code):
        errs.append("scene needs a styled headline (use headline([...]))")

    if re.search(r"\bsvgStage\b|,\s*svg\s*\)", code):
        errs.append("invalid SVG root/parent: use headline() or the provided stage-backed svg() helper")

    if re.search(r"\bTHREE\.(?:Font|FontLoader|TextGeometry)\b|\b(?:FontLoader|TextGeometry)\s*\(", code):
        errs.append("3D text is unavailable in the sandbox (no font loader or font asset): "
                    "use headline([...]) for the title, or build letters from Mesh geometries")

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
        # People are deliberately not linted: abstract beats ("what causes doubt?")
        # are often best told with a metaphor, and the model's naming varies too
        # much to hard-fail a scene on it.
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
    """Repair safe, deterministic Three.js idioms before lint/runtime checks."""
    code = re.sub(r"\bMath\.random\s*\(\s*\)", "rand()", code)
    # Tweens must live on the shell timeline, otherwise nothing renders.
    code = re.sub(r"\bgsap\s*\.\s*(to|from|fromTo|set)\b", r"tl.\1", code)
    # A chained .to/.from after a vars object usually means the call before it
    # never got its closing paren.
    code = re.sub(r"\}(\s*\n\s*\.(?:to|from|fromTo|set)\s*\()", r"})\1", code)
    # A Vector3 is not an Object3D: adding one throws inside three and aborts the scene.
    code = re.sub(r"\.add\(\s*new\s+THREE\.Vector3\([^()]*\)\s*\)", "", code)
    code = re.sub(r"\.add\(\s*[A-Za-z_$][\w$]*\.position\s*\)", "", code)
    # clone() is a method, not a constructor: `new mat.clone()` throws.
    code = re.sub(r"\bnew\s+([A-Za-z_$][\w$.]*)\.clone\(", r"\1.clone(", code)

    # Models often write bare `new SphereGeometry(...)`; the shell only exposes THREE.
    classes = (
        r"Sphere|Box3|Vector2|Vector3|Vector4|Euler|Quaternion|Color|Clock|MathUtils|"
        r"Object3D|Group|Mesh|Line|Curve|CatmullRomCurve3|"
        r"SphereGeometry|BoxGeometry|CylinderGeometry|ConeGeometry|TorusGeometry|"
        r"TorusKnotGeometry|PlaneGeometry|CircleGeometry|RingGeometry|CapsuleGeometry|"
        r"LatheGeometry|ExtrudeGeometry|TubeGeometry|ShapeGeometry|"
        r"MeshStandardMaterial|MeshPhysicalMaterial|MeshBasicMaterial|MeshLambertMaterial|"
        r"MeshPhongMaterial|LineBasicMaterial|"
        r"AmbientLight|DirectionalLight|PointLight|SpotLight|HemisphereLight|"
        r"PerspectiveCamera|OrthographicCamera"
    )
    code = re.sub(
        r"(?<![\w.$])(?:" + classes + r")\b(?!\s*:)",
        lambda m: "THREE." + m.group(0),
        code,
    )

    def vectorize(props: str) -> str:
        return re.sub(
            r"\bscale\s*:\s*([^,}]+)",
            lambda m: "x:" + m.group(1).strip() + ",y:" + m.group(1).strip() + ",z:" + m.group(1).strip(),
            props,
        )

    single = re.compile(r"((?:tl|gsap)\.(?:from|to|set)\(\s*)([A-Za-z_$][\w$]*)\s*,\s*(\d+(?:\.\d+)?)\s*,\s*\{([^{}]*)\}")
    code = single.sub(
        lambda m: m.group(1) + m.group(2) + ", {" + m.group(4) + "}, " + m.group(3),
        code,
    )

    def is_scale(props: str) -> bool:
        return bool(re.search(r"\bscale\s*:", props))

    def single_scale(m: re.Match) -> str:
        if not is_scale(m.group(3)):
            return m.group(0)
        return m.group(1) + m.group(2) + ".scale, {" + vectorize(m.group(3)) + "}"

    single = re.compile(r"((?:tl|gsap)\.(?:from|to)\(\s*)([A-Za-z_$][\w$]*)\s*,\s*\{([^{}]*)\}")
    code = single.sub(single_scale, code)

    def pair_scale(m: re.Match) -> str:
        if not (is_scale(m.group(3)) or is_scale(m.group(4))):
            return m.group(0)
        return m.group(1) + m.group(2) + ".scale, {" + vectorize(m.group(3)) + \
               "}, {" + vectorize(m.group(4)) + "}"

    pair = re.compile(r"((?:tl|gsap)\.fromTo\(\s*)([A-Za-z_$][\w$]*)\s*,\s*\{([^{}]*)\}\s*,\s*\{([^{}]*)\}")
    code = pair.sub(pair_scale, code)
    return code


def syntax_error(code: str) -> str | None:
    node = shutil.which("node")
    if not node:
        return None
    with tempfile.NamedTemporaryFile("w", suffix=".js", delete=False, encoding="utf-8") as fh:
        fh.write(f"(function(gsap,tl,stage,svg,clamp,dur,W,H){{\n{{\n{code}\n}}\n}});")
        path = fh.name
    try:
        r = subprocess.run([node, "--check", path], capture_output=True, text=True)
        return None if r.returncode == 0 else (r.stderr or r.stdout).strip()[:400]
    finally:
        os.unlink(path)


def _completion_content(payload: dict) -> tuple[str | None, str]:
    choices = payload.get("choices") or []
    if not choices:
        detail = payload.get("detail") or payload.get("message") or payload
        raise RuntimeError(f"NVIDIA completion contained no choices: {str(detail)[:500]}")
    choice = choices[0]
    message = choice.get("message") or {}
    content = message.get("content")
    if isinstance(content, list):
        content = "".join(
            str(part.get("text") or "") for part in content if isinstance(part, dict)
        )
    return (str(content) if content is not None else None,
            str(choice.get("finish_reason") or ""))


def _consume_openai_compatible_stream(response) -> tuple[str, str]:
    """Consume an OpenAI-compatible chat-completions SSE stream."""
    content: list[str] = []
    finish = ""
    for raw_line in response:
        line = raw_line.decode("utf-8", errors="replace").strip()
        if not line or line.startswith(":") or not line.startswith("data:"):
            continue
        data = line[5:].strip()
        if data == "[DONE]":
            break
        try:
            event = json.loads(data)
        except json.JSONDecodeError:
            continue
        for choice in event.get("choices") or []:
            delta = choice.get("delta") or {}
            fragment = delta.get("content")
            if isinstance(fragment, list):
                content.extend(
                    str(part.get("text") or "")
                    for part in fragment if isinstance(part, dict)
                )
            elif fragment is not None:
                content.append(str(fragment))
            message = choice.get("message") or {}
            final_fragment = message.get("content")
            if not fragment and final_fragment is not None:
                if isinstance(final_fragment, list):
                    content.extend(
                        str(part.get("text") or "")
                        for part in final_fragment if isinstance(part, dict)
                    )
                else:
                    content.append(str(final_fragment))
            if choice.get("finish_reason"):
                finish = str(choice["finish_reason"])
    joined = "".join(content)
    if not joined.strip():
        raise RuntimeError("OpenAI-compatible SSE stream ended without assistant content")
    return joined, finish


def _consume_nim_response(
    response,
    *,
    base_url: str | None = None,
    api_key: str | None = None,
    timeout: float = 240.0,
) -> tuple[str | None, str]:
    """Consume an NVIDIA JSON/SSE response and poll documented HTTP 202 jobs."""
    status = int(response.getcode())
    content_type = str(response.headers.get("Content-Type", "")).lower()
    if status == 202:
        pending = json.loads(response.read().decode("utf-8") or "{}")
        request_id = pending.get("requestId") or pending.get("request_id")
        if not request_id:
            raise RuntimeError(f"NVIDIA returned HTTP 202 without requestId: {pending}")
        return _poll_nim_status(
            str(request_id), base_url=base_url or URL, api_key=api_key or KEY,
            timeout=timeout,
        )

    if "text/event-stream" not in content_type:
        payload = json.loads(response.read().decode("utf-8"))
        return _completion_content(payload)

    content: list[str] = []
    finish = ""
    for raw_line in response:
        line = raw_line.decode("utf-8", errors="replace").strip()
        if not line or line.startswith(":") or not line.startswith("data:"):
            continue
        data = line[5:].strip()
        if data == "[DONE]":
            break
        try:
            event = json.loads(data)
        except json.JSONDecodeError:
            continue
        for choice in event.get("choices") or []:
            delta = choice.get("delta") or {}
            fragment = delta.get("content")
            if isinstance(fragment, list):
                content.extend(
                    str(part.get("text") or "")
                    for part in fragment if isinstance(part, dict)
                )
            elif fragment is not None:
                content.append(str(fragment))
            # Some compatible streams send a final message rather than a delta.
            message = choice.get("message") or {}
            final_fragment = message.get("content")
            if not fragment and final_fragment is not None:
                if isinstance(final_fragment, list):
                    content.extend(
                        str(part.get("text") or "")
                        for part in final_fragment if isinstance(part, dict)
                    )
                else:
                    content.append(str(final_fragment))
            if choice.get("finish_reason"):
                finish = str(choice["finish_reason"])
    joined = "".join(content)
    if not joined.strip():
        raise RuntimeError("NVIDIA SSE stream ended without assistant content")
    return joined, finish


def _poll_nim_status(
    request_id: str,
    *,
    base_url: str,
    api_key: str,
    timeout: float = 240.0,
) -> tuple[str | None, str]:
    """Poll NVIDIA's documented /status/{requestId} endpoint after HTTP 202."""
    deadline = time.monotonic() + max(10.0, timeout)
    status_url = f"{base_url.rstrip('/')}/status/{request_id}"
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(
                f"NVIDIA async inference {request_id} remained pending for {timeout:.0f}s"
            )
        req = urllib.request.Request(
            status_url, method="GET",
            headers={
                "Authorization": f"Bearer {api_key}",
                "Accept": "application/json",
            },
        )
        with urllib.request.urlopen(req, timeout=min(60.0, remaining)) as response:
            status = int(response.getcode())
            raw = response.read().decode("utf-8") or "{}"
        if status == 202:
            time.sleep(min(2.0, max(0.0, deadline - time.monotonic())))
            continue
        payload = json.loads(raw)
        return _completion_content(payload)


def _post_for_model(
    messages: list[dict], max_tokens: int, model: str, timeout: float | None = None,
) -> tuple[str | None, str]:
    """Call Gemini through Google's OpenAI-compatible Chat Completions endpoint."""
    body_data = {
        "model": str(model).strip(), "temperature": 0.5, "top_p": 0.95,
        "max_tokens": max_tokens, "stream": True, "messages": messages,
    }
    req = urllib.request.Request(
        f"{URL}/chat/completions", data=json.dumps(body_data).encode(), method="POST",
        headers={
            "Content-Type": "application/json",
            "Accept": "text/event-stream",
            "Authorization": f"Bearer {KEY}",
        })
    request_timeout = timeout or float(os.environ.get("GEMINI_REQUEST_TIMEOUT", "120"))
    with urllib.request.urlopen(req, timeout=request_timeout) as resp:
        return _consume_nim_response(resp)


def _post(messages: list[dict], max_tokens: int) -> tuple[str | None, str]:
    return _post_for_model(messages, max_tokens, MODEL)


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
        html = html.replace("__FALLBACK_BG__", '"#0a0a0f"')
        html = html.replace("__FALLBACK_TEXT__", '""')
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
    const frame = (() => {
      const r = window.__renderer3d, cam = window.__camera3d;
      if (!r || !cam || !window.__scene3d) return null;
      const gl = r.getContext();
      const w = gl.drawingBufferWidth, h = gl.drawingBufferHeight;
      if (!w || !h) return null;
      const px = new Uint8Array(w * h * 4);
      const out = {centerMean: 0, borderMean: 0, centerBright: 0};
      for (const at of [0.35, 0.6, 0.85]) {
        if (timeline) timeline.progress(at, true);
        r.render(window.__scene3d, cam);
        gl.readPixels(0, 0, w, h, gl.RGBA, gl.UNSIGNED_BYTE, px);
        let center = 0, centerN = 0, border = 0, borderN = 0, bright = 0;
        for (let y = 0; y < h; y += 8) {
          for (let x = 0; x < w; x += 8) {
            const i = (y * w + x) * 4;
            const l = (0.2126 * px[i] + 0.7152 * px[i + 1] + 0.0722 * px[i + 2]) / 255;
            const inCenter = x > w * 0.32 && x < w * 0.68 && y > h * 0.30 && y < h * 0.72;
            const inBorder = x < w * 0.12 || x > w * 0.88 || y < h * 0.08 || y > h * 0.92;
            if (inCenter) { center += l; centerN += 1; if (l > 0.5) bright += 1; }
            else if (inBorder) { border += l; borderN += 1; }
          }
        }
        out.centerMean = Math.max(out.centerMean, centerN ? center / centerN : 0);
        out.borderMean = Math.max(out.borderMean, borderN ? border / borderN : 0);
        out.centerBright = Math.max(out.centerBright, centerN ? bright / centerN : 0);
      }
      if (timeline) timeline.progress(0, true);
      return out;
    })();
    const motion = (() => {
      if (!timeline || !window.__scene3d) return 0;
      const snap = () => {
        window.__scene3d.updateMatrixWorld(true);
        const out = [];
        window.__scene3d.traverse(o => {
          if (o.isMesh) out.push([o, o.matrixWorld.elements.slice(), o.visible]);
        });
        return out;
      };
      timeline.progress(0, true);
      const before = snap();
      let max = 0;
      for (let step = 1; step < 20; step++) {
        const at = step / 20;
        timeline.progress(at, true);
        window.__scene3d.updateMatrixWorld(true);
        for (const [o, m, v] of before) {
          if (o.visible !== v) max = Math.max(max, 1.2);
          const now = o.matrixWorld.elements;
          for (let i = 0; i < 16; i++) {
            const delta = Math.abs(now[i] - m[i]);
            if (Number.isFinite(delta)) max = Math.max(max, delta);
          }
        }
        if (max >= 0.15) break;
      }
      timeline.progress(0, true);
      return max;
    })();
    return {
      sceneError: window.__sceneError || null,
      cameraFitted: !!window.__cameraFitted,
      timelineDuration: timeline ? timeline.duration() : 0,
      meshes,
      frame,
      motion,
      renderCount: window.__renderCount || 0,
      canvasWidth: document.querySelector('#scene3d')?.width || 0,
      cameraMetrics: window.__cameraFitMetrics || null
    };
  });
  await browser.close();
  if (!state.cameraMetrics) errors.push('camera fit metrics are missing');
  else {
    const cm = state.cameraMetrics;
    if (cm.height < 0.42) {
      errors.push('portrait hero is too small: projected height is ' +
        Math.round(cm.height * 100) + '% (need >= 42%). World size is ' +
        cm.worldWidth.toFixed(1) + ' x ' + cm.worldHeight.toFixed(1) + ' x ' + cm.worldDepth.toFixed(1) +
        '. Rotate the subject so its long axis is vertical (subject.rotation.z = Math.PI / 2), ' +
        'stack its parts vertically, or make the hero taller before calling fitCamera(subject, 1.12).');
    }
    if (cm.width > 1.95) {
      errors.push('portrait hero is too wide: projected width is ' +
        Math.round(cm.width * 100) + '% of frame; rotate the subject so its long axis is vertical ' +
        'or reduce its side-to-side spread');
    }
    if (Math.abs(cm.centerX) > 0.30) {
      errors.push('portrait hero is off-centre horizontally; build the hero around the origin ' +
        'instead of placing it far to one side');
    }
  }
  if (state.frame && state.frame.centerMean - state.frame.borderMean < 0.05 &&
      state.frame.centerBright < 0.12) {
    errors.push('the hero does not read: the centre of the frame is as dark as the background (centre ' +
      Math.round(state.frame.centerMean * 100) + '%, border ' + Math.round(state.frame.borderMean * 100) +
      '%). Give the hero a bright ivory or gold surface and keep the background deep blue');
  }
  if (state.meshes < 3) {
    errors.push('rendered Three.js scene contains only ' + state.meshes +
      ' meshes; fitCamera must attach the subject group and the scene must contain at least three visible meshes');
  }
  if (state.motion < 0.15) {
    errors.push('the shot barely changes over ' + state.timelineDuration.toFixed(1) + 's (max mesh motion ' +
      state.motion.toFixed(2) + ' world units): animate the subject through the plan BEFORE -> AFTER states; ' +
      'tweening the camera, headline or opacity alone is not an explanation; move, rotate or scale the hero meshes on tl');
  }
  if (state.sceneError && /setting '[a-z]'/.test(state.sceneError)) {
    errors.push('the scene threw "' + state.sceneError + '": an object used in the timeline is undefined. Declare every '
      + 'mesh and group before tweening it, and make sure .position/.scale/.rotation exist on that object');
  }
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
            if "not an instance of THREE.Object3D" in detail:
                return ("scene.add()/group.add() received a Vector3 or another non-object. Add only meshes, groups, "
                        "lights or cameras; to place something use mesh.position.set(x,y,z) or "
                        "mesh.position.copy(vec) instead of adding the vector.")
            if "Cannot assign to read only property 'scale'" in detail:
                return ("THREE.Object3D.scale is a Vector3, not a scalar property. "
                        "Do not tween {scale:0} on a Mesh. Use tl.from(mesh.scale, "
                        "{x:0.1,y:0.1,z:0.1,duration:0.5}) or popIn(mesh, at).")
            return detail[-1600:]
    return None


def ask_code(beat: dict, bg: str, accent: str, adjacent_text: str = "",
             plan: dict | None = None,
             previous_plans: list[dict] | None = None) -> str | None:
    if not (LLM_ENABLED and KEY):
        return None
    wire = {"bg": bg, "accent": accent, "duration": round(float(beat["end"]) - float(beat["start"]), 2)}
    plan_text = ""
    if plan:
        plan_text = ("SHOT PLAN — the geometry must implement this, not decorate it:\n"
                     f"{plan_brief(plan)}\n"
                     "Every hero mesh must serve the MECHANISM, and the BEFORE/AFTER states must both be visible.\n")
    previous_text = "\n".join(
        f"BEAT {i + 1}: {p.get('claim', '')}; hero={p.get('hero', '')}; "
        f"mechanism={p.get('mechanism', '')}; ending state={p.get('after', '')}"
        for i, p in enumerate(previous_plans or [])
    )
    if previous_text:
        previous_text = ("PREVIOUS VISUAL BEATS (do not repeat their action or reset their start state):\n"
                         + previous_text + "\n")
    messages = [
        {"role": "system", "content": SYSTEM},
        {"role": "user", "content": f"BEAT TEXT: {beat['text']!r}\nDURATION: {wire['duration']}s\n"
                                    f"Palette: bg {wire['bg']}, accent {wire['accent']}\n{plan_text}"
                                    f"{previous_text}"
                                    f"FULL SHORT STORY + IMMEDIATE CONTEXT (use to disambiguate this beat): {adjacent_text!r}\n"
                                    "Make this shot one moment in the same visual world as the other beats, but explain "
                                    "the CURRENT BEAT's new information. Do not reuse a previous physical mechanism. "
                                    "If this is a genuine continuation, begin from the previous ending state and advance it. "
                                    "Use the shared palette and a tall portrait composition. Design a clear action, "
                                    "not a static collection of objects. Write the scene code."},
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
        if code and plan and not code.lstrip().startswith("// CLAIM:"):
            code = plan_header(plan) + code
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
                                        "Return corrected JavaScript only. Keep the SHOT PLAN's mechanism and its "
                                        "BEFORE/AFTER states visible, keep the actual 3D subject meshes, call "
                                        "fitCamera(subject), animate Three.js vectors with x/y/z, use "
                                        "popIn(mesh, at) for entrances, and preserve the transcript-grounded "
                                        "visual metaphor."},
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
    plans: list[dict] = []
    full_story = " ".join(
        str(b.get("text", "")).strip() for b in beats
        if str(b.get("text", "")).strip()
    )
    for i, beat in enumerate(beats):
        neighbours = " | ".join(
            str(b.get("text", "")) for j, b in enumerate(beats)
            if abs(j - i) <= 1 and str(b.get("text", "")).strip()
        )
        context = f"WHOLE SHORT: {full_story}\nCURRENT NEIGHBOURS: {neighbours}"
        plan = plan_shot(beat, context, previous_plans=plans)
        if not plan:
            print(
                f"gen-code: no distinct, beat-specific storyboard for beat {i}; refusing generic scene",
                file=sys.stderr,
            )
            codes.append(None)
            continue
        print(
            f"gen-code: beat {i} plan: {plan['claim']} | hero={plan['hero']} | "
            f"mechanism={plan['mechanism']}",
            file=sys.stderr,
        )
        code = ask_code(
            beat, "#0d1724", "#f3c56b", context, plan=plan, previous_plans=plans
        )
        codes.append(code)
        plans.append(plan)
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
