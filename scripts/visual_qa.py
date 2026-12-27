#!/usr/bin/env python3
"""Visual QA and bounded self-repair for rendered 2D stick-figure beats.

The workflow reviews actual rendered frames, not just the plan or DOM state.
Nemotron may revise choreography data, but every revision is coerced through
the same transcript-grounding and action allowlist as the first plan.
"""
from __future__ import annotations

import base64
import json
import os
import subprocess
import time
import urllib.error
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

If it passes, return verdict=pass and score >= 76.
If it fails, return verdict=repair and provide a complete revised_plan. Repair the choreography
for THIS beat; do not write code and do not request a renderer edit. Use only these action
names: stand, walk, run, point, push, pull, push_away, shrug, nod, shake, slump,
raise_hand, turn, idle, enter, exit, look, think, jump, reach, pick_up, lift, carry,
drop, climb, give, receive, cover_ears, shield, overwhelm, celebrate, kneel.
Use only these prop types: door, phone, bubble, arrow, dumbbell, barbell, goal, boulder,
crowd, volume, gift, scales, stairs.
Prop actions: open, close, message, show, hide, lift, drop, turn_down, turn_up, shake, press.

Do not invent facts, names, labels or numbers. Keep all scene elements grounded in the
spoken beat. Prefer a different physical mechanism if the current one is unclear. Ensure
the revised choreography has timed steps, at least one real story action, and coherent
actor/prop positions. The schema is:
{"headline":"VERBATIM WORDS","actors":[{"id":"you","x":0.3}],
 "props":[{"id":"object","type":"door","x":0.75}],
 "steps":[{"t":0.2,"actor":"you","action":"walk","x":0.5},
          {"t":1.4,"actor":"you","action":"reach","target":"object"}],
 "labels":[]}

Return one JSON object only:
{"verdict":"pass"|"repair","score":0-100,
 "issues":[{"severity":"high"|"medium"|"low","category":"semantic"|"motion"|"physics"|"contact"|"timing"|"readability","evidence":"what is visibly wrong"}],
 "revised_plan":{...}}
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
    revised = data.get("revised_plan")
    if verdict == "repair" and not isinstance(revised, dict):
        raise ValueError("visual QA requested repair but supplied no revised_plan")
    return {
        "verdict": verdict,
        "score": score,
        "issues": normalized_issues,
        "revised_plan": revised if isinstance(revised, dict) else None,
    }


def request_review(messages: list[dict], attempts: int | None = None) -> tuple[dict, str]:
    """Call the vision model with bounded retries for transient service failures."""
    total = attempts or max(1, min(5, int(os.environ.get("VISUAL_QA_API_RETRIES", "3"))))
    last_error: Exception | None = None
    for index in range(total):
        try:
            content, finish = nim._post(messages, 1800)
            report = parse_review(content or "")
            return report, finish
        except urllib.error.HTTPError as exc:
            retryable = exc.code in {408, 425, 429} or exc.code >= 500
            if not retryable or index + 1 >= total:
                raise
            last_error = exc
            print(
                f"visual QA: transient NVIDIA NIM HTTP {exc.code}; "
                f"retry {index + 1}/{total - 1}",
                flush=True,
            )
        except (urllib.error.URLError, TimeoutError, ConnectionError, ValueError) as exc:
            if index + 1 >= total:
                raise
            last_error = exc
            print(
                f"visual QA: transient review error ({exc}); "
                f"retry {index + 1}/{total - 1}",
                flush=True,
            )
        time.sleep(min(2 ** index, 8))
    raise RuntimeError(f"visual QA request failed after {total} attempts: {last_error}")


def review_render(
    video: Path,
    beat: dict,
    current_plan: dict,
    context: str,
    contact_sheet: Path,
    attempt: int,
) -> dict:
    """Ask the multimodal model to inspect the actual rendered beat."""
    if not nim.KEY:
        raise RuntimeError("NVIDIA_API_KEY is required for mandatory visual QA")
    sheet = make_contact_sheet(video, contact_sheet)
    encoded = base64.b64encode(sheet.read_bytes()).decode("ascii")
    duration = float(beat["end"]) - float(beat["start"])
    user_text = (
        f"CURRENT BEAT ({duration:.2f}s): {beat.get('text', '')}\n"
        f"FULL SHORT CONTEXT: {context}\n"
        f"CURRENT CHOREOGRAPHY:\n{json.dumps(current_plan, ensure_ascii=False)}\n"
        f"REPAIR ATTEMPT: {attempt}\n\n"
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
                "url": f"data:image/jpeg;base64,{encoded}", "detail": "high",
            }},
        ]},
    ]
    report, finish = request_review(messages)
    report["finish_reason"] = finish
    report["contact_sheet"] = str(sheet)
    return report


def repair_plan(report: dict, beat_text: str, previous: list[dict] | None,
                current_plan: dict) -> dict | None:
    """Accept only a changed, grounded plan in the renderer's known vocabulary."""
    raw = report.get("revised_plan")
    if not isinstance(raw, dict):
        return None
    revised = choreography.coerce_plan(raw, beat_text, previous, enforce_semantics=False)
    if not revised or not choreography._has_story_action(revised):
        return None
    if revised == current_plan:
        return None
    return revised
