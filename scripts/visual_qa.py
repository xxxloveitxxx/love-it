#!/usr/bin/env python3
"""Visual QA and bounded self-repair for rendered 2D stick-figure beats.

The workflow reviews actual rendered frames, not just the plan or DOM state.
The vision model may revise choreography data, but every revision is coerced through
the same transcript-grounding and action allowlist as the first plan.
"""
from __future__ import annotations

import base64
import json
import os
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path

import gen_scene_2d as choreography
import gen_scene_code as nim

MIN_SCORE = 76

SYSTEM = """You are the independent animation QA director for a podcast-to-short film.
You are reviewing frames extracted from the ACTUAL rendered animation, not a storyboard.
Decide whether the animation visibly and physically explains the exact spoken beat.

Review the contact sheet in chronological order (top-left, top-right, bottom-left,
bottom-right). The same protagonist must perform a readable cause-and-effect action.
Judge the visible motion, not what the plan claims it should do.

QUALITY GATES:
1. Semantic match: the physical event must explain the current spoken words, not merely
   decorate them or repeat the topic of an adjacent beat.
2. Visible action: the character must do something consequential across time. A static
   pose, generic looking/pointing, or a prop moving without meaningful interaction fails.
3. Physical plausibility: limbs remain connected and proportionate; joints bend naturally;
   hands meet the relevant object when interacting; feet support the body's weight; no
   unexplained sliding, teleporting, limb snapping, or impossible reach.
4. Causality: when the character pushes, pulls, lifts, carries, reaches, gives, receives,
   opens, or closes, the contact and response must be visually clear.
5. Timing: show a short setup, the action, and its result. Do not finish the action instantly
   or leave most of the beat motionless.
6. Readability: the main character and relevant object are clearly visible and separated.
   Headlines and labels cannot compensate for an unclear physical action.

CLASSIFY THE FAILURE BEFORE REPAIR:
- failure_layer="scene_plan" when the choreography is semantically wrong, references the wrong
  object, omits an action/target, or does not describe the spoken event.
- failure_layer="renderer" when the plan describes the correct physical action but the rendered
  character/object fails to execute it: broken joints, poor contact, sliding, no object response,
  wrong body mechanics, or missing weight transfer. Do NOT rewrite a valid plan to hide a renderer bug.
- failure_layer="none" only when the visible render genuinely passes.

If failure_layer is scene_plan, return verdict=repair and a complete revised_plan.
If failure_layer is renderer, return verdict=repair, revised_plan=null, and specific evidence.
If it passes, return verdict=pass and score >= 76. Use only these action
names: stand, walk, run, point, push, pull, push_away, shrug, nod, shake, slump,
raise_hand, turn, idle, enter, exit, look, think, jump, reach, pick_up, lift, carry,
drop, climb, give, receive, cover_ears, shield, overwhelm, celebrate, kneel, sit.
Use only these prop types: door, phone, bubble, arrow, dumbbell, barbell, goal, boulder,
crowd, volume, gift, scales, stairs, chair.
Prop actions: open, close, message, show, hide, lift, drop, turn_down, turn_up, shake, press.

Do not invent facts, names, labels or numbers. Keep all scene elements grounded in the
spoken beat. Prefer a different physical mechanism if the current one is unclear. For literal
chair/sitting language, use a chair prop and finish with the actor seated; never substitute a
door, stairs, or kneeling. Ensure the revised choreography has timed steps, at least one real
story action, and coherent actor/prop positions. The schema is:
{"headline":"VERBATIM WORDS","actors":[{"id":"you","x":0.3}],
 "props":[{"id":"object","type":"door","x":0.75}],
 "steps":[{"t":0.2,"actor":"you","action":"walk","x":0.5},
          {"t":1.4,"actor":"you","action":"reach","target":"object"}],
 "labels":[]}

Return one JSON object only:
{"verdict":"pass"|"repair","failure_layer":"none"|"scene_plan"|"renderer","score":0-100,
 "issues":[{"severity":"high"|"medium"|"low","category":"semantic"|"motion"|"physics"|"contact"|"timing"|"readability","evidence":"what is visibly wrong"}],
 "revised_plan":{...}|null}
For verdict=pass, revised_plan may be null. Be strict: do not pass a scene just because the
character or a prop is present. Evaluate the frames themselves.
"""


def make_contact_sheet(video: Path, destination: Path) -> Path:
    """Sample four moments from the rendered clip and arrange them chronologically."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    filt = (
        "fps=1,"
        "scale=360:640:force_original_aspect_ratio=decrease,"
        "pad=360:640:(ow-iw)/2:(oh-ih)/2:color=0x0b1420,"
        "tile=2x2:nb_frames=4:padding=10:margin=10:color=0x0b1420"
    )
    subprocess.run(
        ["ffmpeg", "-y", "-hide_banner", "-loglevel", "error", "-i", str(video),
         "-vf", filt, "-frames:v", "1", str(destination)],
        check=True,
    )
    if not destination.is_file() or destination.stat().st_size < 1000:
        raise RuntimeError(f"visual QA contact sheet was not produced: {destination}")
    return destination


def parse_review(content: str) -> dict:
    """Parse and normalize the strict JSON contract returned by the vision model."""
    text = (content or "").strip()
    start, end = text.find("{"), text.rfind("}")
    if start < 0 or end <= start:
        raise ValueError("visual QA returned no JSON object")
    try:
        data = json.loads(text[start:end + 1])
    except json.JSONDecodeError as exc:
        raise ValueError(f"visual QA returned invalid JSON: {exc}") from exc
    if not isinstance(data, dict):
        raise ValueError("visual QA response must be a JSON object")
    verdict = str(data.get("verdict") or "").strip().lower()
    if verdict not in {"pass", "repair"}:
        raise ValueError(f"visual QA returned unsupported verdict: {verdict!r}")
    try:
        score = max(0, min(100, int(float(data.get("score", 0)))))
    except (TypeError, ValueError):
        score = 0
    issues = data.get("issues")
    if not isinstance(issues, list):
        issues = []
    normalized_issues = []
    for issue in issues[:8]:
        if isinstance(issue, str):
            normalized_issues.append({"severity": "medium", "category": "motion",
                                      "evidence": issue[:320]})
        elif isinstance(issue, dict):
            normalized_issues.append({
                "severity": str(issue.get("severity") or "medium")[:16],
                "category": str(issue.get("category") or "motion")[:24],
                "evidence": str(issue.get("evidence") or issue.get("issue") or "")[:320],
            })
    if verdict == "pass" and score < MIN_SCORE:
        verdict = "repair"
        normalized_issues.append({
            "severity": "high", "category": "readability",
            "evidence": f"Model pass score {score} is below the required {MIN_SCORE}.",
        })
    failure_layer = str(data.get("failure_layer") or ("scene_plan" if verdict == "repair" else "none")).strip().lower()
    if failure_layer not in {"none", "scene_plan", "renderer"}:
        raise ValueError(f"visual QA returned unsupported failure_layer: {failure_layer!r}")
    revised = data.get("revised_plan")
    if verdict == "repair" and failure_layer == "scene_plan" and not isinstance(revised, dict):
        raise ValueError("scene-plan repair requires a complete revised_plan")
    if failure_layer == "renderer":
        verdict = "repair"
        revised = None
    return {
        "verdict": verdict,
        "failure_layer": failure_layer,
        "score": score,
        "issues": normalized_issues,
        "revised_plan": revised if isinstance(revised, dict) else None,
    }


def _post_for_model(messages: list[dict], model: str) -> tuple[str | None, str]:
    """Send a multimodal review request to Gemini's OpenAI-compatible endpoint."""
    payload = {
        "model": model,
        "temperature": 0.2,
        "top_p": 0.9,
        "max_tokens": 1200,
        "stream": True,
        "messages": messages,
    }
    req = urllib.request.Request(
        f"{nim.URL}/chat/completions",
        data=json.dumps(payload).encode("utf-8"),
        method="POST",
        headers={
            "Content-Type": "application/json",
            "Accept": "text/event-stream",
            "Authorization": f"Bearer {nim.KEY}",
        },
    )
    request_timeout = float(os.environ.get("VISUAL_QA_TIMEOUT", str(nim.TIMEOUT)))
    with urllib.request.urlopen(req, timeout=request_timeout) as response:
        return nim._consume_openai_compatible_stream(response)


def _retry_delay(error: Exception, attempt: int) -> float:
    """Honor Retry-After when supplied; otherwise use capped backoff."""
    if isinstance(error, urllib.error.HTTPError):
        retry_after = error.headers.get("Retry-After") if error.headers else None
        if retry_after:
            try:
                return max(0.0, min(30.0, float(retry_after)))
            except (TypeError, ValueError):
                pass
    return float(min(2 ** attempt, 16))


def request_review(
    messages: list[dict],
    attempts: int | None = None,
) -> tuple[dict, str, str]:
    """Review with Gemini Flash-Lite, then the configured Gemini fallback.

    Both models accept the same OpenAI-style image_url data URI through Google's
    compatible Chat Completions endpoint.
    """
    total = attempts if attempts is not None else max(
        1, min(8, int(os.environ.get("VISUAL_QA_API_RETRIES", "3")))
    )
    primary = os.environ.get("VISUAL_QA_MODEL", nim.MODEL).strip()
    fallback = os.environ.get(
        "VISUAL_QA_FALLBACK_MODEL",
        "gemini-3.1-flash-lite",
    ).strip()
    models = list(dict.fromkeys(model for model in (primary, fallback) if model))
    if not models:
        raise RuntimeError("No Gemini visual QA model is configured")

    failures: list[str] = []
    for model_index, model in enumerate(models):
        for index in range(total):
            try:
                content, finish = _post_for_model(messages, model)
                report = parse_review(content or "")
                return report, finish, model
            except urllib.error.HTTPError as exc:
                # Invalid credentials are global to the key; switching models
                # cannot fix them. All 5xx and rate-limit/timeouts are transient.
                if exc.code in {401, 403}:
                    raise
                retryable = exc.code in {408, 425, 429} or exc.code >= 500
                if not retryable:
                    failures.append(f"{model}: HTTP {exc.code}")
                    break
                failures.append(f"{model}: HTTP {exc.code}")
                if index + 1 < total:
                    delay = _retry_delay(exc, index)
                    print(
                        f"visual QA: {model} returned HTTP {exc.code}; "
                        f"retry {index + 1}/{total - 1} in {delay:.0f}s",
                        flush=True,
                    )
                    time.sleep(delay)
            except (urllib.error.URLError, TimeoutError, ConnectionError, ValueError) as exc:
                failures.append(f"{model}: {type(exc).__name__}: {exc}")
                if index + 1 < total:
                    delay = _retry_delay(exc, index)
                    print(
                        f"visual QA: {model} review failed ({exc}); "
                        f"retry {index + 1}/{total - 1} in {delay:.0f}s",
                        flush=True,
                    )
                    time.sleep(delay)
        if model_index + 1 < len(models):
            print(
                f"visual QA: {model} unavailable after {total} attempt(s); "
                f"switching to fallback {models[model_index + 1]}",
                flush=True,
            )
    raise RuntimeError(
        "All configured visual QA models failed: " + "; ".join(failures)
    )


def review_render(
    video: Path,
    beat: dict,
    current_plan: dict,
    context: str,
    contact_sheet: Path,
    attempt: int,
    runtime_diagnostics: dict | None = None,
) -> dict:
    """Ask the multimodal model to inspect the actual rendered beat."""
    if not nim.KEY:
        raise RuntimeError("An LLM API key is required for mandatory visual QA")
    sheet = make_contact_sheet(video, contact_sheet)
    encoded = base64.b64encode(sheet.read_bytes()).decode("ascii")
    duration = float(beat["end"]) - float(beat["start"])
    user_text = (
        f"CURRENT BEAT ({duration:.2f}s): {beat.get('text', '')}\n"
        f"FULL SHORT CONTEXT: {context}\n"
        f"CURRENT CHOREOGRAPHY:\n{json.dumps(current_plan, ensure_ascii=False)}\n"
        f"REPAIR ATTEMPT: {attempt}\n"
        f"OBJECTIVE RUNTIME DIAGNOSTICS: {json.dumps(runtime_diagnostics or {}, ensure_ascii=False)}\n\n"
        "Use measured contact/object-response data. A valid plan with failed physical metrics is a renderer failure. "
        "Inspect the attached four-frame contact sheet from the rendered clip. "
        "The frames are in chronological order. Identify what actually happens on screen. "
        "Compare it with the exact beat, then pass it or replace the choreography. "
        "Do not assume a planned interaction happened unless it is visible in the frames."
    )
    messages = [
        {"role": "system", "content": SYSTEM},
        {"role": "user", "content": [
            {"type": "text", "text": user_text},
            {"type": "image_url", "image_url": {
                "url": f"data:image/jpeg;base64,{encoded}",
            }},
        ]},
    ]
    report, finish, model_used = request_review(messages)
    if runtime_diagnostics and not runtime_diagnostics.get("ok", True):
        report["failure_layer"] = runtime_diagnostics.get("failureLayer", "renderer")
        report["verdict"] = "repair"
        if report["failure_layer"] == "renderer":
            report["revised_plan"] = None
        report["runtime_diagnostics"] = runtime_diagnostics
    report["finish_reason"] = finish
    report["model_used"] = model_used
    report["contact_sheet"] = str(sheet)
    return report


def repair_plan(report: dict, beat_text: str, previous: list[dict] | None,
                current_plan: dict) -> dict | None:
    """Accept scene-plan repairs only; renderer failures must not mutate choreography."""
    if report.get("failure_layer", "scene_plan") != "scene_plan":
        return None
    raw = report.get("revised_plan")
    if not isinstance(raw, dict):
        return None

    # Vision models occasionally describe a semantic prop (especially a crowd)
    # in the actors array, then attach its prop verb to "actor". Convert only
    # entries whose type is an explicit renderer prop, preserving their ID and
    # position so steps can be repaired without inventing choreography.
    normalized = dict(raw)
    raw_actors = raw.get("actors") if isinstance(raw.get("actors"), list) else []
    actors = []
    migrated_props = []
    migrated_ids: set[str] = set()
    for index, actor in enumerate(raw_actors[:6]):
        if not isinstance(actor, dict):
            continue
        actor_id = str(actor.get("id") or f"a{index}")[:12]
        kind = str(actor.get("type") or "").strip().lower()
        if kind in choreography.PROP_TYPES:
            prop = {"id": actor_id, "type": kind}
            if actor.get("x") is not None:
                prop["x"] = actor["x"]
            for field in ("y", "scale", "text"):
                if actor.get(field) is not None:
                    prop[field] = actor[field]
            migrated_props.append(prop)
            migrated_ids.add(actor_id)
        else:
            actors.append(actor)
    normalized["actors"] = actors
    existing_props = raw.get("props") if isinstance(raw.get("props"), list) else []
    normalized["props"] = [*existing_props, *migrated_props]

    raw_steps = raw.get("steps") if isinstance(raw.get("steps"), list) else []
    steps = []
    for raw_step in raw_steps:
        if not isinstance(raw_step, dict):
            continue
        step = dict(raw_step)
        actor_ref = str(step.get("actor") or "")
        action = str(step.get("action") or "").lower()
        if actor_ref in migrated_ids and action in choreography.PROP_ACTIONS:
            step.pop("actor", None)
            step["prop"] = actor_ref
        steps.append(step)
    normalized["steps"] = steps

    revised = choreography.coerce_plan(
        normalized, beat_text, previous, enforce_semantics=False
    )
    if not revised or not choreography._has_story_action(revised):
        return None

    # A visible crowd needs a causal event, not only a sudden "show" pose.
    # When the spoken beat describes people diminishing certainty, reuse the
    # renderer's existing crowd-pressure physics so the group presses inward
    # and the protagonist physically recoils. Preserve the model's other steps.
    crowd = next((prop for prop in revised["props"] if prop.get("type") == "crowd"), None)
    if crowd:
        crowd_id = crowd["id"]
        _, canonical_props, canonical_steps = choreography._enforce_spoken_actions(
            beat_text, revised["actors"], revised["props"], revised["steps"]
        )
        canonical_crowd = next(
            (prop for prop in canonical_props if prop.get("type") == "crowd"), None
        )
        if canonical_crowd:
            revised["props"] = [
                canonical_crowd if prop.get("id") == crowd_id else prop
                for prop in revised["props"]
            ]
            crowd_events = [
                step for step in canonical_steps
                if step.get("prop") == crowd_id or
                (step.get("actor") and step.get("target") == crowd_id)
            ]
            other_events = [
                step for step in revised["steps"]
                if step.get("prop") != crowd_id and step.get("target") != crowd_id
            ]
            revised["steps"] = sorted(
                [*other_events, *crowd_events], key=lambda step: float(step.get("t", 0))
            )

    if revised == current_plan:
        return None
    return revised
