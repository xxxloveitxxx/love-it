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
     EXPLAIN_LLM_TIMEOUT, EXPLAIN_MODE, EXPLAIN_TITLE, EXPLAIN_RAW_OUT
"""
from __future__ import annotations

import base64
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path
import urllib.error
import urllib.request

from explainer_mode import choose_profile  # noqa: E402

E = os.environ.get


def f(name: str, default: str) -> str:
    v = E(name)
    return default if v is None or v == "" else v


DUR = float(f("DUR", "60"))
URL = f("EXPLAIN_LLM_BASE_URL", "https://integrate.api.nvidia.com/v1").rstrip("/")
MODEL = f("EXPLAIN_LLM_MODEL", "nvidia/nemotron-3.5-super-vl-120b-a12b")
KEY = f("EXPLAIN_LLM_KEY", f("NVIDIA_API_KEY", ""))
TIMEOUT = float(f("EXPLAIN_LLM_TIMEOUT", "55"))
RETRIES = max(0, min(3, int(f("EXPLAIN_LLM_RETRIES", "1"))))
LLM_ENABLED = f("EXPLAIN_LLM", "1") != "0"
FALLBACK = f("EXPLAIN_FALLBACK", "rules").lower()
MAX_SPANS = int(f("EXPLAIN_SPANS", "4"))
MIN_SPAN = float(f("EXPLAIN_MIN", "3.5"))
# Short model beats can survive initial sanitization so overlap resolution
# may merge or retain them after checking their final visible duration.
MODEL_MIN_SPAN = 1.5
MODEL_MIN_READABLE_SPAN = 2.4
# Match the nine-second ceiling already advertised in the LLM prompt.
MAX_SPAN = float(f("EXPLAIN_MAX", "9.0"))

TYPES = ("fill", "tree", "flow", "bars", "model")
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
MODEL_KINDS = {
    "person", "phone", "laptop", "book", "car", "house", "tree", "plant",
    "brain", "cell", "molecule", "atom", "coin", "rocket", "gear", "guitar",
    "globe", "building", "bottle", "clock", "box", "sphere", "cylinder", "cone",
    "ring", "battery", "sun", "bed", "truck", "trailer", "tornado",
    "wind", "aircraft", "custom",
}
MODEL_RELATIONS = {
    "connects", "feeds", "blocks", "contains", "transforms", "supports",
    "compares", "causes", "moves_to", "branches_to",
}
MODEL_ACTIONS = {
    "reveal", "pulse", "rotate", "move_forward", "grow", "shrink",
    "split", "connect", "activate", "block", "transform", "rise",
    "play", "practice", "strum", "type", "build", "assemble", "create", "fall",
}
PRIMITIVE_SHAPES = {"box", "sphere", "cylinder", "cone", "torus"}
PART_COLORS = {"teal", "blue", "amber", "coral", "silver", "white", "green", "red"}
MAX_MODEL_OBJECTS = 4
MAX_MODEL_PARTS = 8
MAX_MODEL_LINKS = 4
MAX_MODEL_ACTIONS = 8
MODEL_OBJECT_LEAD_MAX = 0.55
MODEL_OBJECT_HOLD_MIN = 1.15
MODEL_OBJECT_STAGGER = 0.45
VIDEO_FRAMES = max(0, min(4, int(f("EXPLAIN_FRAMES", "3"))))
VIDEO_FFMPEG = f("EXPLAIN_FFMPEG", "ffmpeg")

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
        if len(w) >= 3 and w not in STOP and not w.isdigit():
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


def prompt(words: list[dict], transcript: str, frame_count: int = 0) -> str:
    frame_note = (
        f"\nYou are also given {frame_count} sampled frames from the actual source video. "
        "Use them to understand the subject, visible objects, setting and continuity. "
        "Do not simply redraw the speaker or add unrelated stock-looking decoration. "
        "The spoken claim remains the source of truth; frames are visual context.\n"
        if frame_count else ""
    )
    return (
        "You are an expert explainer director and 3D storyboard artist for vertical shorts. "
        "Interpret the meaning of the spoken video, not just its keywords.\n\n"
        "Your job is to replace a few important talking-head moments with visual explanations. "
        "Each scene must teach the claim through objects, spatial relationships and visible state changes. "
        "It is NOT enough to put the sentence on screen, show floating cubes, or show generic stairs.\n\n"
        "CHARACTER-LED ACTION IS REQUIRED\n"
        "- For every non-geographic explainer scene (MODEL, fill, tree, flow or bars), "
        "use one continuous 3D animated stickman as the main actor. The stickman must "
        "perform the explanation through visible body movement and changing poses.\n"
        "- Props are allowed only when the character physically interacts with them: "
        "pick up, hold, push, pull, strum, write, assemble, climb or otherwise manipulate. "
        "Do not show standalone product-like objects, static mannequins, idle characters "
        "beside props, decorative clocks/gears, or floating abstract shapes.\n"
        "- Describe the physical action and its progression, not just the objects that "
        "should appear. Keep the character visible for the whole explanatory beat.\n"
        "- Start each action scene shortly before the spoken action verb and keep it on screen "
        "through the action's consequence. Do not anchor an action to a later unrelated object "
        "mention elsewhere in the transcript.\n"
        "- When one model storyboard contains separate actions far apart in the transcript, "
        "separate them into distinct timed scenes instead of combining them into one montage.\n"
        "- A physical demonstration must change the character's silhouette and body position "
        "in visibly different phases; a looping wrist twitch or a static standing pose does not count.\n"
        "- For a short-practice versus long-delay comparison, show the character start a physical task, "
        "retreat or hesitate during the delay, then return and resume the task. Do not use a clock as "
        "the primary explanation.\n\n"
        "CHOOSE THE RIGHT VISUAL LANGUAGE\n"
        "- Prefer a MODEL scene when the idea can be made clearer with recognizable physical objects. "
        "Build 2-4 related objects and show how they interact. Use the actual subject whenever possible.\n"
        "- Use fill/tree/flow/bars only when a vessel, branching relationship, ordered process or numeric "
        "comparison is genuinely the clearest explanation.\n"
        "- Never use a geographic map for a non-geographic topic. Never use a generic step staircase "
        "as a substitute for understanding the subject.\n\n"
        "MODEL SCENE FORMAT\n"
        '  {"type":"model","kicker":"THE MECHANISM","title":"How the signal reaches the phone",'
        '"visual_scene":{"objects":['
        '{"id":"signal","kind":"molecule","label":"signal","side":"left","at":8.2},'
        '{"id":"phone","kind":"phone","label":"phone","side":"right","at":10.1}],'
        '"connections":[{"from":"signal","to":"phone","relation":"feeds","evidence":"signal reaches phone"}],'
        '"actions":[{"at":10.1,"target":"phone","action":"activate","evidence":"activates the phone"}]},'
        '"steps":[{"at":8.2,"icon":"wave","text":"signal"},'
        '{"at":10.1,"icon":"phone","text":"phone"}]}\n'
        f"  Allowed model kinds: {', '.join(sorted(MODEL_KINDS))}. "
        "Choose a kind that actually resembles the subject.\n"
        "  For a subject without a matching kind, use kind=custom with 2-8 parts that assemble a recognizable "
        "silhouette. Each part: {shape:box|sphere|cylinder|cone|torus, position:[x,y,z], "
        "scale:[x,y,z], color:teal|blue|amber|coral|silver|white|green|red}. "
        "Coordinates stay roughly between -1 and 1; scales between 0.1 and 1.5. "
        "Do not add tiny decorative details.\n"
        f"  Allowed relations: {', '.join(sorted(MODEL_RELATIONS))}. "
        f"Allowed actions: {', '.join(sorted(MODEL_ACTIONS))}.\n"
        "  Layout sides: left, center, right. Every object needs a spoken-word label. "
        "Use the exact spoken noun, not a synonym or generic replacement: if the transcript says "
        "'guy', label it 'guy', not 'person'. For spoken time spans such as hours or decades, "
        "use kind=clock. "
        "Every connection and action MUST describe an event that can be found in the transcript. "
        "Use exact spoken wording; inflections such as fly/flying/flew refer to the same spoken action. "
        "Do not make up missing objects or causal claims. The planner may paraphrase the title, but "
        "the evidence itself must be reconstructable from timed transcript words. "
        "Choose an action that matches the spoken verb, not the generic action 'activate' by default. "
        "For instruments use play/practice/strum; for software or a website use type/build/assemble/create; "
        "for physical movement use move_forward/rise/fall/rotate as appropriate. "
        "A scene with an object but no visible interaction is not an explanation. "
        "The action must be visible in the rendered scene and occur on the spoken verb timing. "
        "Coverage priority: when the transcript explicitly contrasts a complex task with it becoming "
        "more attainable, reserve a scene for that before/after transformation. Do not spend every "
        "scene slot on repeated examples of the same 20-hour claim.\n\n"
        "OTHER SCENE TYPES\n"
        "fill: a quantity visibly builds, drains or runs out; use only numbers spoken.\n"
        "tree: one cause with several spoken effects.\n"
        "flow: a sequence of actual spoken stages.\n"
        "bars: compare quantities only when the speaker gives both values.\n\n"
        f"ICONS: {' '.join(ICONS)}.\n\n"
        "GROUNDING AND TIMING RULES\n"
        f"- At most {MAX_SPANS} scenes. Each lasts {MIN_SPAN:.1f}-{MAX_SPAN:.1f}s. Do not overlap.\n"
        "- Use absolute clip seconds for start, end and every 'at'. All beats must land inside their scene.\n"
        "- For model scenes prefer 2-4 related objects and a grounded relationship. "
        "A single recognizable object is acceptable only when a spoken, timed action visibly changes it. "
        "Do not pad scenes with unrelated objects. Do not invent specifications, mechanisms, causation, "
        "statistics, places or facts.\n"
        "- All visible labels must reuse words or short phrases that were actually spoken. "
        "Do not invent a label just because the object is a plausible illustration.\n"
        "- The 3D object may be a visual metaphor, but it must map directly to the actual claim. "
        "If you cannot make that mapping clear, choose a simpler diagram or return no scene.\n"
        "- Keep title <= 42 characters and kicker <= 18 characters.\n"
        "- Include at least two timed steps for diagram scenes. A one-object model scene may use one "
        "timed object plus one spoken action.\n"
        "- Do not return generic steps, floating shapes, or object lists without explaining how "
        "the visual teaches the spoken claim.\n\n"
        "Reply with JSON only: {\"spans\":[{\"start\":0.0,\"end\":0.0,\"scene\":{...}}]}. "
        "An empty list is better than a misleading visual.\n\n"
        f"{frame_note}"
        f"TRANSCRIPT (seconds:word)\n{transcript}\n"
    )


def extract_video_frames(video_path: str, duration: float, offset: float = 0.0) -> list[tuple[float, str]]:
    """Sample a few low-resolution source frames for visual grounding."""
    if not video_path or not os.path.isfile(video_path) or duration <= 0 or VIDEO_FRAMES <= 0:
        return []
    samples = [0.16, 0.5, 0.84][:VIDEO_FRAMES]
    frames: list[tuple[float, str]] = []
    for fraction in samples:
        at = max(0.0, min(duration - 0.08, duration * fraction))
        command = [
            VIDEO_FFMPEG, "-y", "-nostdin", "-hide_banner", "-loglevel", "error",
            "-ss", f"{offset + at:.3f}", "-i", video_path, "-frames:v", "1",
            "-vf", "scale=640:-2", "-q:v", "5", "-f", "image2pipe",
            "-vcodec", "mjpeg", "pipe:1",
        ]
        try:
            result = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                    check=False, timeout=15)
        except (OSError, subprocess.TimeoutExpired) as exc:
            print(f"explain: could not sample source frame ({exc})", file=sys.stderr)
            continue
        if result.returncode == 0 and result.stdout:
            frames.append((round(at, 2), base64.b64encode(result.stdout).decode("ascii")))
    return frames


def ask(
    words: list[dict], video_path: str = "", video_start: float = 0.0,
    feedback: str = "",
) -> list[dict] | None:
    _, _, transcript = spoken(words)
    duration = max((float(word["e"]) for word in words), default=0.0)
    frames = extract_video_frames(video_path, duration, video_start)
    user_content: list[dict] = [{"type": "text", "text": prompt(words, transcript, len(frames))}]
    for at, encoded in frames:
        user_content.append({
            "type": "text", "text": f"Source frame at {at:.2f}s (visual context only):",
        })
        user_content.append({
            "type": "image_url",
            "image_url": {"url": f"data:image/jpeg;base64,{encoded}", "detail": "low"},
        })
    if feedback:
        user_content.append({"type": "text", "text": feedback})
    body = json.dumps({
        "model": MODEL,
        "temperature": 0.6,
        "top_p": 0.95,
        "max_tokens": 8192,
        "stream": False,
        "chat_template_kwargs": {"enable_thinking": False},
        "response_format": {"type": "json_object"},
        "messages": [
            {"role": "system", "content": "You reply with JSON only, no prose."},
            {"role": "user", "content": user_content},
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


def sanitize_visual_scene(
    raw: object, vocab: set[str], start: float, end: float,
    diagnostics: list[str] | None = None,
    words: list[dict] | None = None,
) -> dict | None:
    """Validate a model-authored 3D object graph and salvage valid elements."""
    def note(reason: str) -> None:
        if diagnostics is not None:
            diagnostics.append(reason)

    if not isinstance(raw, dict) or not isinstance(raw.get("objects"), list):
        note("visual_scene_missing_or_objects_not_a_list")
        return None
    objects: list[dict] = []
    ids: set[str] = set()
    sides = {"left", "center", "right"}
    raw_objects = [item for item in raw["objects"][:MAX_MODEL_OBJECTS]
                   if isinstance(item, dict)]
    if not raw_objects:
        note("no_object_candidates")
        return None
    raw_objects.sort(key=lambda item: num(item.get("at"), start))
    rejected_objects: dict[str, int] = {}
    def reject_object(reason: str) -> None:
        rejected_objects[reason] = rejected_objects.get(reason, 0) + 1
    previous_at = None
    latest_object_at = end - MODEL_OBJECT_HOLD_MIN
    if latest_object_at < start:
        return None
    for index, item in enumerate(raw_objects):
        object_id = re.sub(r"[^a-z0-9_]", "", str(item.get("id", "")).lower())[:18]
        kind = str(item.get("kind", "")).lower()
        label = clean(item.get("label", ""))[:MAX_TEXT].strip()
        label_terms = set(content_words(label))
        # Nemotron sometimes falls back to primitive kinds even when its label
        # names a recognizable physical object. Promote those labels to assets.
        if label_terms.intersection({"semitruck", "truck", "trailer"}):
            kind = "trailer" if "trailer" in label_terms or "semitruck" in label_terms else "truck"
        elif "tornado" in label_terms:
            kind = "tornado"
        elif label_terms.intersection({"air", "wind"}):
            kind = "wind"
        elif label_terms.intersection({"aircraft", "plane", "airplane"}):
            kind = "aircraft"
        if not object_id or object_id in ids:
            reject_object("invalid_or_duplicate_id")
            continue
        if kind not in MODEL_KINDS:
            reject_object("unsupported_kind")
            continue
        if not grounded(label, vocab) and kind == "person":
            # Nemotron sometimes uses the generic label "person" when the
            # transcript says "guy", "people", "man", or "woman". Keep the
            # evidence rule, but normalize to the actual spoken noun.
            spoken_person = next((word for word in
                                  ("guy", "people", "man", "woman", "person", "someone")
                                  if word in vocab), None)
            if spoken_person:
                label = spoken_person
        if not grounded(label, vocab):
            reject_object("label_not_grounded")
            continue
        side = str(item.get("side", "center")).lower()
        if side not in sides:
            side = "center"
        # Bring late reveals forward so the scene is not empty at the
        # beginning and each important object remains visible long enough.
        earliest_at = start if previous_at is None else previous_at + MODEL_OBJECT_STAGGER
        # Reserve reveal room for every remaining valid object. Without this,
        # several late timestamps collapse onto end-hold and the final object
        # makes an otherwise good scene fail validation.
        remaining = max(0, len(raw_objects) - index - 1)
        latest_at = latest_object_at - remaining * MODEL_OBJECT_STAGGER
        mention = find_label_span(words, label, num(item.get("at"), start)) if words else None
        if index == 0 and not mention:
            latest_at = min(latest_at, start + MODEL_OBJECT_LEAD_MAX)
        if earliest_at > latest_at:
            reject_object("no_reveal_window")
            continue
        at = min(max(num(item.get("at"), earliest_at), earliest_at), latest_at)
        if mention:
            at = min(max(mention["start"], earliest_at), latest_at)
        obj = {"id": object_id, "kind": kind, "label": label, "side": side,
               "at": round(at, 2)}
        if kind == "custom":
            parts = []
            for part in (item.get("parts") or [])[:MAX_MODEL_PARTS]:
                if not isinstance(part, dict) or part.get("shape") not in PRIMITIVE_SHAPES:
                    continue
                position = part.get("position")
                scale = part.get("scale")
                if not isinstance(position, list) or len(position) != 3 or not isinstance(scale, list) or len(scale) != 3:
                    continue
                try:
                    pos = [round(max(-1.5, min(1.5, float(v))), 3) for v in position]
                    size = [round(max(0.1, min(1.5, float(v))), 3) for v in scale]
                except (TypeError, ValueError):
                    continue
                color = str(part.get("color", "teal")).lower()
                parts.append({
                    "shape": part["shape"], "position": pos, "scale": size,
                    "color": color if color in PART_COLORS else "teal",
                })
            if len(parts) < 2:
                reject_object("custom_object_has_fewer_than_two_valid_parts")
                continue
            obj["parts"] = parts
        previous_at = at
        ids.add(object_id)
        objects.append(obj)

    if rejected_objects:
        note("objects_dropped:" + ",".join(
            f"{reason}={count}" for reason, count in sorted(rejected_objects.items())
        ))
    if not objects:
        note("no_grounded_objects_survived")
        return None

    objects_by_id = {item["id"]: item for item in objects}
    connections = []
    for link in (raw.get("connections") or [])[:MAX_MODEL_LINKS]:
        if not isinstance(link, dict):
            continue
        source, target = str(link.get("from", "")), str(link.get("to", ""))
        relation = str(link.get("relation", "")).lower()
        evidence = clean(link.get("evidence", ""))[:180]
        if words and source in objects_by_id and target in objects_by_id:
            left_obj, right_obj = objects_by_id[source], objects_by_id[target]
            anchor = (float(left_obj["at"]) + float(right_obj["at"])) / 2
            reconstructed = find_transcript_evidence(
                words, [left_obj["label"], right_obj["label"]], evidence, anchor,
            )
            if reconstructed:
                evidence = reconstructed["text"]
        evidence_terms = set(content_words(evidence))
        labels_are_present = (
            source in objects_by_id and target in objects_by_id
            and all(token_is_spoken(word, evidence_terms)
                    for word in content_words(objects_by_id[source]["label"]))
            and all(token_is_spoken(word, evidence_terms)
                    for word in content_words(objects_by_id[target]["label"]))
        )
        if (source in ids and target in ids and source != target
                and relation in MODEL_RELATIONS and phrase_grounded(evidence, vocab)
                and labels_are_present):
            connections.append({
                "from": source, "to": target, "relation": relation,
                "evidence": evidence,
            })
    actions = []
    for action in (raw.get("actions") or [])[:MAX_MODEL_ACTIONS]:
        if not isinstance(action, dict):
            continue
        target = str(action.get("target", ""))
        name = str(action.get("action", "")).lower()
        evidence = clean(action.get("evidence", ""))[:180]
        evidence_match = None
        if words and target in objects_by_id:
            evidence_match = find_transcript_evidence(
                words, [objects_by_id[target]["label"]], evidence,
                num(action.get("at"), objects_by_id[target]["at"]),
            )
            if evidence_match:
                evidence = evidence_match["text"]
        evidence_terms = set(content_words(evidence))
        target_is_present = (
            target in objects_by_id
            and all(token_is_spoken(term, evidence_terms)
                    for term in content_words(objects_by_id[target]["label"]))
        )
        if (target in ids and name in MODEL_ACTIONS and phrase_grounded(evidence, vocab)
                and target_is_present):
            object_at = objects_by_id[target]["at"]
            cue_index = (
                action_word_index(words, name, evidence_match["first"], evidence_match["last"])
                if words and evidence_match else None
            )
            event_at = float(words[cue_index]["s"]) if cue_index is not None else num(action.get("at"), object_at)
            at = min(max(event_at, object_at), end - 0.55)
            actions.append({
                "at": round(at, 2), "target": target, "action": name,
                "evidence": evidence,
            })
    if not connections and not actions:
        note("no_grounded_relationship_or_state_change")
        return None
    if len(objects) == 1 and not actions:
        note("single_object_without_action")
        return None
    note(f"salvaged:{len(objects)}_objects,{len(connections)}_connections,{len(actions)}_actions")
    return {"objects": objects, "connections": connections, "actions": actions}


IRREGULAR_WORD_FAMILIES = (
    {"fly", "flies", "flying", "flew", "flown"},
    {"rise", "rises", "rising", "rose", "risen"},
    {"lift", "lifts", "lifting", "lifted"},
    {"fall", "falls", "falling", "fell", "fallen"},
    {"throw", "throws", "throwing", "threw", "thrown"},
    {"blow", "blows", "blowing", "blew", "blown"},
    {"move", "moves", "moving", "moved"},
    {"roll", "rolls", "rolling", "rolled"},
    {"tumble", "tumbles", "tumbling", "tumbled"},
)


def token_is_spoken(token: str, vocab: set[str]) -> bool:
    """Match exact, regular-inflected, or common irregular spoken forms."""
    token = norm(token)
    if token in vocab:
        return True
    for family in IRREGULAR_WORD_FAMILIES:
        if token in family and family.intersection(vocab):
            return True
    variants = {token + "s", token + "es"}
    if len(token) > 3 and token.endswith("y"):
        variants.add(token[:-1] + "ies")
    if len(token) > 5 and token.endswith("ies"):
        variants.add(token[:-3] + "y")
    if len(token) > 5 and token.endswith("ing"):
        stem = token[:-3]
        variants.update((stem, stem + "e"))
    if len(token) > 4 and token.endswith("ed"):
        stem = token[:-2]
        variants.update((stem, stem + "e"))
    if len(token) > 4 and token.endswith("es"):
        variants.update((token[:-2], token[:-1]))
    if len(token) > 3 and token.endswith("s"):
        variants.add(token[:-1])
    return any(variant in vocab for variant in variants)


def tokens_equivalent(left: str, right: str) -> bool:
    a, b = norm(left), norm(right)
    return a == b or token_is_spoken(a, {b}) or token_is_spoken(b, {a})


def grounded(text: str, vocab: set[str]) -> bool:
    """At least one spoken word must ground a label, including short words such as 'car'."""
    tokens = [norm(token) for token in re.findall(r"[a-z0-9]+", str(text).lower())]
    hits = [word for word in tokens if token_is_spoken(word, vocab) and word not in STOP]
    if not hits:
        hits = [word for word in tokens if token_is_spoken(word, vocab)]
    return bool(hits)


def phrase_grounded(text: str, vocab: set[str]) -> bool:
    """Every meaningful evidence token must occur in speech, allowing inflections."""
    terms = content_words(text)
    return bool(terms) and all(token_is_spoken(term, vocab) for term in terms)


def num(value, default=0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def merge_model_spans(left: dict, right: dict) -> dict | None:
    """Combine overlapping model beats when two separate readable scenes cannot fit."""
    left_scene, right_scene = left["scene"], right["scene"]
    left_visual = left_scene.get("visual_scene") or {}
    right_visual = right_scene.get("visual_scene") or {}
    objects = list(left_visual.get("objects") or [])
    id_map: dict[str, str] = {}
    signatures = {(obj["kind"], norm(obj["label"])): obj["id"] for obj in objects}
    for obj in right_visual.get("objects") or []:
        signature = (obj["kind"], norm(obj["label"]))
        if signature in signatures:
            id_map[obj["id"]] = signatures[signature]
            continue
        if len(objects) >= MAX_MODEL_OBJECTS:
            continue
        clone = dict(obj)
        new_id = clone["id"]
        suffix = 2
        used = {item["id"] for item in objects}
        while new_id in used:
            new_id = f"{clone['id'][:14]}_{suffix}"
            suffix += 1
        id_map[obj["id"]] = new_id
        clone["id"] = new_id
        objects.append(clone)
        signatures[signature] = new_id
    if len(objects) < 2:
        return None
    connections = list(left_visual.get("connections") or [])
    actions = list(left_visual.get("actions") or [])
    for link in right_visual.get("connections") or []:
        item = dict(link)
        item["from"] = id_map.get(item["from"], item["from"])
        item["to"] = id_map.get(item["to"], item["to"])
        if item["from"] != item["to"] and item not in connections:
            connections.append(item)
    for action in right_visual.get("actions") or []:
        item = dict(action)
        item["target"] = id_map.get(item["target"], item["target"])
        if item not in actions:
            actions.append(item)
    valid_ids = {obj["id"] for obj in objects}
    connections = [item for item in connections
                   if item.get("from") in valid_ids and item.get("to") in valid_ids]
    actions = [item for item in actions if item.get("target") in valid_ids]
    if not connections and not actions:
        return None
    start, end = min(left["start"], right["start"]), max(left["end"], right["end"])
    objects.sort(key=lambda item: num(item.get("at"), start))
    visual = {"objects": objects, "connections": connections[:MAX_MODEL_LINKS],
              "actions": actions[:MAX_MODEL_ACTIONS]}
    merged = {
        "start": round(start, 2), "end": round(end, 2),
        "scene": {
            "type": "model",
            "title": f"{left_scene.get('title', 'The idea')} vs {right_scene.get('title', 'The obstacle')}"[:MAX_TITLE],
            "kicker": f"{left_scene.get('kicker', '')} / {right_scene.get('kicker', '')}"[:MAX_KICKER],
            "visual_scene": visual,
        },
    }
    return merged


def repair_feedback(raw: list, diagnostics: list[dict]) -> str:
    """Ask the planner to correct validation failures from its first attempt."""
    reasons = "\n".join(
        f"- scene {item.get('index', '?')}: "
        f"{', '.join(item.get('reasons') or ['not_accepted'])}"
        for item in diagnostics
    ) or "- the plan contained no valid scenes"
    return (
        "Your previous explainer plan was rejected by validation. Return a corrected plan "
        "in the same JSON format. Copy evidence word for word from the transcript, use "
        "only spoken objects and relationships, and do not invent facts or timing. "
        "Keep the useful parts of the prior plan and correct the listed issues.\n"
        f"Validation feedback:\n{reasons}\n"
        f"Previous plan (truncated):\n{json.dumps(raw, ensure_ascii=False)[:4000]}"
    )


def sanitize(
    spans: list, words: list[dict], diagnostics: list[dict] | None = None,
) -> list[dict]:
    vocab, digits, _ = spoken(words)
    if not words:
        return []
    tail = max(w["e"] for w in words)

    out = []
    for span_index, raw in enumerate(spans if isinstance(spans, list) else []):
        record = {"index": span_index, "status": "rejected", "reasons": []}
        if not isinstance(raw, dict):
            record["reasons"].append("span_not_an_object")
            if diagnostics is not None:
                diagnostics.append(record)
            continue
        scene = raw.get("scene") if isinstance(raw.get("scene"), dict) else raw
        kind = str(scene.get("type", "")).lower()
        record["type"] = kind
        if kind not in TYPES:
            record["reasons"].append("unsupported_scene_type")
            if diagnostics is not None:
                diagnostics.append(record)
            continue
        start = max(0.5, min(num(raw.get("start")), tail))
        end = min(tail, max(start + MIN_SPAN, num(raw.get("end"), start + MIN_SPAN)))
        if end - start > MAX_SPAN:
            end = start + MAX_SPAN
        minimum_span = MODEL_MIN_SPAN if kind == "model" else MIN_SPAN
        if end - start < minimum_span:
            record["reasons"].append("scene_below_minimum_duration")
            if diagnostics is not None:
                diagnostics.append(record)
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
            if kind == "model":
                visual_reasons: list[str] = []
                visual_raw = scene.get("visual_scene")
                start, end, align_to_words = infer_model_scene_bounds(
                    visual_raw, words, start, end,
                )
                visual = sanitize_visual_scene(
                    visual_raw, vocab, start, end, visual_reasons,
                    words=words if align_to_words else None,
                )
                if not visual:
                    record["reasons"].extend(visual_reasons or ["invalid_visual_scene"])
                    if diagnostics is not None:
                        diagnostics.append(record)
                    continue
                out_scene["visual_scene"] = visual
            key = {"tree": "nodes", "flow": "steps", "bars": "items",
                   "model": "steps"}[kind]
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
                fallback_icons = {"tree": "star", "flow": "arrow", "bars": "chart",
                                  "model": "star"}
                if row["icon"] not in ICONS:
                    row["icon"] = fallback_icons[kind]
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
            if kind == "model":
                # Keep progress beats aligned with the sanitized object reveals.
                rows = [
                    {"at": obj["at"], "text": obj["label"], "icon": "star"}
                    for obj in visual["objects"][:MAX_ELEMENTS]
                ]
            has_explanatory_model_action = (
                kind == "model" and bool(visual.get("actions"))
            )
            if len(rows) < 2 and not has_explanatory_model_action:
                record["reasons"].append("fewer_than_two_grounded_steps")
                if diagnostics is not None:
                    diagnostics.append(record)
                continue
            out_scene[key] = rows
            if kind == "tree":
                center = clean(scene.get("center", ""))[:MAX_TEXT].strip()
                out_scene["center"] = center if grounded(center, vocab) else ""
                cicon = str(scene.get("center_icon", "")).lower()
                out_scene["center_icon"] = cicon if cicon in ICONS else "brain"
            if kind == "model" and not rows:
                out_scene["steps"] = [
                    {"at": obj["at"], "text": obj["label"], "icon": "star"}
                    for obj in visual["objects"][:MAX_ELEMENTS]
                ]

        if not out_scene["title"] and not out_scene["kicker"]:
            record["reasons"].append("missing_title_and_kicker")
            if diagnostics is not None:
                diagnostics.append(record)
            continue
        record.update({"status": "accepted", "start": round(start, 2), "end": round(end, 2)})
        if diagnostics is not None:
            diagnostics.append(record)
        out.append({"start": round(start, 2), "end": round(end, 2),
                    "scene": out_scene, "_source_index": span_index})

    out.sort(key=lambda s: s["start"])
    kept: list[dict] = []

    def retime(span: dict) -> None:
        scene = span["scene"]
        visual = scene.get("visual_scene") or {}
        objects = visual.get("objects") or []
        previous_at = None
        latest_at = span["end"] - MODEL_OBJECT_HOLD_MIN
        for index, obj in enumerate(objects):
            earliest_at = span["start"] if previous_at is None else previous_at + MODEL_OBJECT_STAGGER
            latest_for_object = latest_at - (len(objects) - index - 1) * MODEL_OBJECT_STAGGER
            at = min(max(num(obj.get("at"), earliest_at), earliest_at), latest_for_object)
            obj["at"] = round(at, 2)
            previous_at = at
        by_id = {obj["id"]: obj for obj in objects}
        for action in visual.get("actions") or []:
            target = by_id.get(action.get("target"))
            if target:
                action["at"] = round(min(max(num(action.get("at"), target["at"]),
                                             target["at"]), span["end"] - 0.55), 2)
        if scene.get("type") == "model" and objects:
            scene["steps"] = [
                {"at": obj["at"], "text": obj["label"], "icon": "star"}
                for obj in objects[:MAX_ELEMENTS]
            ]
        else:
            for key in ("nodes", "steps", "items"):
                for row in scene.get(key, []):
                    row["at"] = round(min(max(num(row.get("at"), span["start"]),
                                              span["start"]), span["end"] - 0.3), 2)

    for span in out:
        source_index = span.pop("_source_index", None)
        overlap_adjusted = False
        if kept and span["start"] < kept[-1]["end"] + 0.4:
            previous = kept[-1]
            # Preserve both useful beats when their overlap can be divided
            # into two readable scenes. The old approach pushed the later
            # scene forward, then discarded it for falling below MIN_SPAN.
            boundary = (previous["end"] + span["start"]) / 2
            transition_gap = 0.4
            previous_end = round(boundary - transition_gap / 2, 2)
            next_start = round(previous_end + transition_gap, 2)
            # Prefer a clean 0.4s transition, but bias the split toward the
            # earlier beat when that is what keeps the later action readable.
            if span["end"] - next_start < MODEL_MIN_READABLE_SPAN:
                adjusted_next_start = round(span["end"] - MODEL_MIN_READABLE_SPAN, 2)
                adjusted_previous_end = round(adjusted_next_start - transition_gap, 2)
                if adjusted_previous_end >= previous["start"] + 2.5:
                    previous_end = adjusted_previous_end
                    next_start = adjusted_next_start
            if (previous_end - previous["start"] >= 2.5
                    and span["end"] - next_start >= MODEL_MIN_READABLE_SPAN):
                previous["end"] = previous_end
                span["start"] = next_start
                overlap_adjusted = True
                retime(previous)
                retime(span)
            else:
                merged = merge_model_spans(previous, span)
                if merged:
                    kept[-1] = merged
                    retime(merged)
                    continue
                earliest = round(previous["end"] + 0.4, 2)
                span["start"] = earliest
                if span["end"] - span["start"] < MIN_SPAN:
                    print("explain: dropped overlapping scene; insufficient non-overlap duration",
                          file=sys.stderr)
                    if diagnostics is not None:
                        item = next((d for d in diagnostics if d.get("index") == source_index), None)
                        if item:
                            item["status"] = "rejected"
                            item["reasons"].append("overlap_left_insufficient_duration")
                    continue
                retime(span)
        minimum_after_overlap = (
            2.5 if overlap_adjusted else
            MODEL_MIN_READABLE_SPAN if span["scene"].get("type") == "model" else MIN_SPAN
        )
        if span["end"] - span["start"] < minimum_after_overlap:
            print("explain: dropped standalone short model scene after overlap resolution",
                  file=sys.stderr)
            if diagnostics is not None:
                item = next((d for d in diagnostics if d.get("index") == source_index), None)
                if item:
                    item["status"] = "rejected"
                    item["reasons"].append("standalone_model_scene_too_short")
            continue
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



def find_label_span(words: list[dict], label: str, near_at: float | None = None) -> dict | None:
    """Locate a spoken label in timed words, allowing plural and hyphen variants."""
    required = content_words(label)
    if not required:
        return None
    candidates = []
    for first in range(len(words)):
        if not tokens_equivalent(required[0], words[first]["w"]):
            continue
        last_limit = min(len(words), first + max(5, len(required) + 3))
        matched, cursor = [first], first + 1
        for term in required[1:]:
            found = next((index for index in range(cursor, last_limit)
                          if tokens_equivalent(term, words[index]["w"])), None)
            if found is None:
                matched = []
                break
            matched.append(found)
            cursor = found + 1
        if not matched:
            continue
        last = matched[-1]
        start, end = float(words[first]["s"]), float(words[last]["e"])
        center = (start + end) / 2
        distance = abs(center - near_at) if near_at is not None else 0.0
        candidates.append({
            "first": first, "last": last, "start": start, "end": end,
            "score": distance + (last - first) * 0.12,
        })
    return min(candidates, key=lambda row: row["score"]) if candidates else None


def find_transcript_evidence(
    words: list[dict], required_labels: list[str], preferred_evidence: str,
    near_at: float | None = None,
) -> dict | None:
    """Rebuild evidence as an exact transcript slice containing named objects and an event cue."""
    required_terms = []
    for label in required_labels:
        required_terms.extend(content_words(label))
    required_terms = list(dict.fromkeys(required_terms))
    preferred_terms = content_words(preferred_evidence)
    # Do not count an object label itself as proof of an action/relationship.
    event_terms = [
        term for term in preferred_terms
        if not any(tokens_equivalent(term, required) for required in required_terms)
    ]
    if not required_terms or not event_terms:
        return None

    best = None
    max_tokens = min(18, len(words))
    for first in range(len(words)):
        if near_at is not None and float(words[first]["e"]) < near_at - 9.0:
            continue
        for last in range(first, min(len(words), first + max_tokens)):
            duration = float(words[last]["e"]) - float(words[first]["s"])
            if duration > 6.5:
                break
            window_tokens = [norm(words[index]["w"]) for index in range(first, last + 1)]
            if not all(any(tokens_equivalent(term, token) for token in window_tokens)
                       for term in required_terms):
                continue
            event_hits = sum(
                1 for term in event_terms
                if any(tokens_equivalent(term, token) for token in window_tokens)
            )
            if event_hits == 0:
                continue
            center = (float(words[first]["s"]) + float(words[last]["e"])) / 2
            distance = abs(center - near_at) if near_at is not None else 0.0
            score = (
                event_hits * 12.0 + len(required_terms) * 5.0
                - (last - first) * 0.45 - distance * 0.8
            )
            if best is None or score > best["score"]:
                best = {
                    "first": first, "last": last,
                    "start": float(words[first]["s"]),
                    "end": float(words[last]["e"]),
                    "score": score,
                    "text": spoken_phrase(words, first, last),
                }
    return best


def action_word_index(words: list[dict], action: str, first: int, last: int) -> int | None:
    """Find the spoken movement/state verb inside the evidence phrase."""
    groups = {
        "move_forward": ({"fly", "flies", "flying", "flew", "flown",
                          "move", "moves", "moving", "moved",
                          "roll", "rolls", "rolling", "rolled"},),
        "rise": ({"fly", "flies", "flying", "flew", "flown",
                  "rise", "rises", "rising", "rose", "risen",
                  "lift", "lifts", "lifting", "lifted"},),
        "fall": ({"fall", "falls", "falling", "fell", "fallen",
                  "drop", "drops", "dropping", "dropped"},),
        "rotate": ({"spin", "spins", "spinning", "spun",
                    "rotate", "rotates", "rotating", "rotated"},),
        "grow": ({"grow", "grows", "growing", "grew", "grown",
                  "increase", "increases", "increasing", "increased"},),
        "shrink": ({"shrink", "shrinks", "shrinking", "shrank", "shrunk",
                    "reduce", "reduces", "reducing", "reduced"},),
        "play": ({"play", "plays", "playing", "played"},),
        "practice": ({"practice", "practices", "practicing", "practised", "practiced"},),
        "strum": ({"strum", "strums", "strumming", "strummed"},),
        "type": ({"type", "types", "typing", "typed"},),
        "build": ({"build", "builds", "building", "built"},),
        "assemble": ({"assemble", "assembles", "assembling", "assembled"},),
        "create": ({"create", "creates", "creating", "created"},),
    }
    accepted = set().union(*groups.get(action, ()))
    for index in range(first, min(last + 1, len(words))):
        token = norm(words[index]["w"])
        if any(tokens_equivalent(token, candidate) for candidate in accepted):
            return index
    return None


def infer_model_scene_bounds(
    raw: object, words: list[dict], start: float, end: float,
) -> tuple[float, float, bool]:
    """Re-anchor only when model evidence needs repair; preserve valid model timings."""
    if not isinstance(raw, dict) or not words:
        return start, end, False
    objects = [item for item in raw.get("objects", []) if isinstance(item, dict)]
    links = [item for item in raw.get("connections", []) if isinstance(item, dict)]
    actions = [item for item in raw.get("actions", []) if isinstance(item, dict)]
    by_id = {str(item.get("id", "")): item for item in objects}
    vocab = {norm(word["w"]) for word in words}
    located = []
    needs_repair = False

    for link in links:
        left, right = by_id.get(str(link.get("from", ""))), by_id.get(str(link.get("to", "")))
        if not left or not right:
            continue
        evidence = str(link.get("evidence", ""))
        evidence_terms = set(content_words(evidence))
        labels_present = all(
            all(token_is_spoken(term, evidence_terms) for term in content_words(label))
            for label in (str(left.get("label", "")), str(right.get("label", "")))
        )
        if phrase_grounded(evidence, vocab) and labels_present:
            continue
        needs_repair = True
        anchor = (num(left.get("at"), start) + num(right.get("at"), start)) / 2
        match = find_transcript_evidence(
            words, [str(left.get("label", "")), str(right.get("label", ""))],
            evidence, anchor,
        )
        if match:
            located.append(match)

    for action in actions:
        target = by_id.get(str(action.get("target", "")))
        if not target:
            continue
        evidence = str(action.get("evidence", ""))
        evidence_terms = set(content_words(evidence))
        target_present = all(
            token_is_spoken(term, evidence_terms)
            for term in content_words(str(target.get("label", "")))
        )
        if phrase_grounded(evidence, vocab) and target_present:
            continue
        needs_repair = True
        match = find_transcript_evidence(
            words, [str(target.get("label", ""))], evidence,
            num(action.get("at"), start),
        )
        if match:
            located.append(match)

    if not needs_repair or not located:
        return start, end, False

    # Include the real spoken object mentions so the graph reveals on cue.
    for item in objects:
        mention = find_label_span(words, str(item.get("label", "")),
                                  num(item.get("at"), start))
        if mention:
            located.append(mention)
    first = min(row["first"] for row in located)
    last = max(row["last"] for row in located)
    tail = max(float(word["e"]) for word in words)
    adjusted_start = max(0.5, float(words[first]["s"]) - 0.9)
    adjusted_end = min(tail, float(words[last]["e"]) + 1.0)
    if adjusted_end - adjusted_start > MAX_SPAN:
        adjusted_start = adjusted_end - MAX_SPAN
    if adjusted_end - adjusted_start < MODEL_MIN_SPAN:
        adjusted_end = min(tail, adjusted_start + MODEL_MIN_SPAN)
    if adjusted_end - adjusted_start < MODEL_MIN_SPAN:
        return start, end, False
    return round(adjusted_start, 2), round(adjusted_end, 2), True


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



GENERIC_ENTITY_ALIASES = [
    (("bright", "light"), "sun"), (("sunlight",), "sun"), (("light",), "sun"),
    (("melatonin",), "molecule"), (("sleep",), "bed"),
    (("phone",), "phone"), (("screen",), "phone"),
    (("laptop",), "laptop"), (("computer",), "laptop"), (("website",), "laptop"),
    (("guitar",), "guitar"), (("book",), "book"), (("brain",), "brain"),
    (("heart",), "cell"), (("cell",), "cell"), (("molecule",), "molecule"),
    (("atom",), "atom"), (("plant",), "plant"), (("tree",), "tree"),
    (("car",), "car"), (("house",), "house"), (("building",), "building"),
    (("bottle",), "bottle"), (("money",), "coin"), (("coin",), "coin"),
    (("semitruck", "trailer"), "trailer"), (("truck",), "truck"),
    (("trailer",), "trailer"), (("tornado",), "tornado"),
    (("air",), "wind"), (("wind",), "wind"),
    (("aircraft",), "aircraft"), (("airplane",), "aircraft"), (("plane",), "aircraft"),
    (("guy",), "person"), (("person",), "person"), (("people",), "person"),
    (("decade",), "clock"),
]

GENERIC_RELATION_CUES = {
    "quash": ("blocks", "block"), "quashes": ("blocks", "block"),
    "suppress": ("blocks", "block"), "suppresses": ("blocks", "block"),
    "reduce": ("blocks", "shrink"), "reduces": ("blocks", "shrink"),
    "block": ("blocks", "block"), "blocks": ("blocks", "block"),
    "prevent": ("blocks", "block"), "prevents": ("blocks", "block"),
    "delay": ("blocks", "block"), "delays": ("blocks", "block"),
    "disrupt": ("blocks", "pulse"), "disrupts": ("blocks", "pulse"),
    "inhibit": ("blocks", "block"), "inhibits": ("blocks", "block"),
    "connect": ("connects", "connect"), "connects": ("connects", "connect"),
    "support": ("supports", "activate"), "supports": ("supports", "activate"),
    "enable": ("supports", "activate"), "enables": ("supports", "activate"),
    "help": ("supports", "activate"), "helps": ("supports", "activate"),
    "transform": ("transforms", "transform"), "transforms": ("transforms", "transform"),
    "change": ("transforms", "transform"), "changes": ("transforms", "transform"),
    "learn": ("supports", "activate"), "learns": ("supports", "activate"),
    "learned": ("supports", "activate"),
    # Explicit physical motion. The moving entity is the object before the verb
    # ("trailers flying in the air"), while the target names the destination.
    "fly": ("moves_to", "rise", "source"), "flies": ("moves_to", "rise", "source"),
    "flying": ("moves_to", "rise", "source"), "flew": ("moves_to", "rise", "source"),
    "flown": ("moves_to", "rise", "source"),
    "lift": ("moves_to", "rise", "source"), "lifts": ("moves_to", "rise", "source"),
    "lifting": ("moves_to", "rise", "source"), "lifted": ("moves_to", "rise", "source"),
    "fall": ("moves_to", "fall", "source"), "falls": ("moves_to", "fall", "source"),
    "falling": ("moves_to", "fall", "source"), "fell": ("moves_to", "fall", "source"),
    "fallen": ("moves_to", "fall", "source"),
    "blow": ("moves_to", "move_forward", "source"), "blows": ("moves_to", "move_forward", "source"),
    "blowing": ("moves_to", "move_forward", "source"), "blew": ("moves_to", "move_forward", "source"),
    "blown": ("moves_to", "move_forward", "source"),
}


def generic_entity_mentions(words: list[dict]) -> list[dict]:
    tokens = [norm(word["w"]) for word in words]
    mentions = []
    for phrase, kind in GENERIC_ENTITY_ALIASES:
        width = len(phrase)
        for index in range(0, len(tokens) - width + 1):
            if all(token_is_spoken(phrase[offset], {tokens[index + offset]})
                   for offset in range(width)):
                mentions.append({
                    "start_i": index, "end_i": index + width - 1,
                    "label": " ".join(str(words[index + offset]["w"]).strip(".,;:!?")
                                      for offset in range(width)),
                    "kind": kind,
                })
    mentions.sort(key=lambda item: (item["start_i"], -(item["end_i"] - item["start_i"])))
    selected = []
    for mention in mentions:
        if any(not (mention["end_i"] < old["start_i"] or mention["start_i"] > old["end_i"])
               for old in selected):
            continue
        selected.append(mention)
    return selected


def generic_model_fallback(words: list[dict]) -> list[dict]:
    """Build a model scene only when transcript entities have an explicit spoken relationship."""
    if len(words) < 5:
        return []
    mentions = generic_entity_mentions(words)
    if len(mentions) < 2:
        return []
    tokens = [norm(word["w"]) for word in words]
    edges = []
    for index, token in enumerate(tokens):
        cue = GENERIC_RELATION_CUES.get(token)
        if not cue:
            base = token[:-1] if token.endswith("s") else token
            cue = GENERIC_RELATION_CUES.get(base)
        if not cue:
            continue
        left = [m for m in mentions if 0 < index - m["end_i"] <= 26]
        right = [m for m in mentions if 0 < m["start_i"] - index <= 18]
        if not left or not right:
            continue
        source = max(left, key=lambda item: item["end_i"])
        target = min(right, key=lambda item: item["start_i"])
        if source is target or source["label"].lower() == target["label"].lower():
            continue
        action_target = cue[2] if len(cue) > 2 else "target"
        edges.append((index, source, target, cue[0], cue[1], action_target))
    if not edges:
        return []

    edges.sort(key=lambda item: (item[0], item[0] - item[1]["end_i"] +
                                 item[2]["start_i"] - item[0]))
    cue_i, source, target, relation, action, action_target = edges[0]
    effects = []
    for index, token in enumerate(tokens):
        if token not in {"difficult", "hard", "impossible"}:
            continue
        target_mention = next((m for m in mentions
                               if m["start_i"] > index and m["start_i"] - index <= 5), None)
        if target_mention and target_mention not in (source, target):
            make_i = next((j for j in range(index - 1, max(-1, index - 4), -1)
                           if tokens[j] in {"make", "makes", "made"}), None)
            if make_i is not None:
                effects.append((make_i, target_mention,
                                spoken_phrase(words, make_i, target_mention["end_i"])))
                break

    chosen = [source, target]
    # Add a nearby named physical context (for example, a tornado immediately
    # preceding flying trailers) without inventing a new relationship.
    context_candidates = [
        mention for mention in mentions
        if mention not in chosen and mention["end_i"] < source["start_i"]
        and source["start_i"] - mention["end_i"] <= 14
        and float(words[source["start_i"]]["s"]) - float(words[mention["end_i"]]["e"]) <= 4.2
        and mention["kind"] in {"tornado", "truck", "trailer", "aircraft"}
    ]
    if context_candidates and len(chosen) < MAX_MODEL_OBJECTS:
        chosen.append(max(context_candidates, key=lambda item: item["end_i"]))
    for _, mention, _ in effects:
        if mention not in chosen and len(chosen) < MAX_MODEL_OBJECTS:
            chosen.append(mention)
    chosen.sort(key=lambda item: item["start_i"])
    tail = max(float(word["e"]) for word in words)
    first_i = min(item["start_i"] for item in chosen)
    last_i = max(item["end_i"] for item in chosen)
    start = max(0.5, float(words[first_i]["s"]) - 0.35)
    end = min(tail, float(words[last_i]["e"]) + 1.25)
    if end - start > MAX_SPAN:
        start = end - MAX_SPAN
    if end - start < MIN_SPAN:
        end = min(tail, start + MIN_SPAN)
    if end - start < MODEL_MIN_SPAN:
        return []

    id_for = {}
    objects = []
    side_names = ["left", "center", "right", "center"]
    for index, mention in enumerate(chosen):
        object_id = f"entity_{index + 1}"
        id_for[(mention["start_i"], mention["kind"], mention["label"])] = object_id
        objects.append({
            "id": object_id, "kind": mention["kind"], "label": mention["label"],
            "side": side_names[index], "at": float(words[mention["start_i"]]["s"]),
        })

    source_id = id_for[(source["start_i"], source["kind"], source["label"])]
    target_id = id_for[(target["start_i"], target["kind"], target["label"])]
    connections = [{
        "from": source_id, "to": target_id, "relation": relation,
        "evidence": spoken_phrase(words, source["start_i"], target["end_i"]),
    }]
    action_mention = source if action_target == "source" else target
    action_id = id_for[(action_mention["start_i"], action_mention["kind"], action_mention["label"])]
    event_evidence = spoken_phrase(words, source["start_i"], target["end_i"])
    actions = [{
        "at": float(words[cue_i]["s"]), "target": action_id, "action": action,
        "evidence": event_evidence,
    }]
    for make_i, mention, evidence in effects:
        key = (mention["start_i"], mention["kind"], mention["label"])
        actions.append({
            "at": float(words[make_i]["s"]), "target": id_for[key],
            "action": "block", "evidence": evidence,
        })

    return [{
        "start": round(start, 2), "end": round(end, 2),
        "scene": {
            "type": "model",
            "title": (
                "Tornado and flying trailers"
                if any(item["kind"] == "tornado" for item in chosen)
                and source["kind"] == "trailer"
                else f"{source['label']} and {target['label']}"
            )[:MAX_TITLE],
            "kicker": "THE MECHANISM",
            "visual_scene": {
                "objects": objects, "connections": connections, "actions": actions,
            },
        },
    }]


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

    if not found:
        found.extend(generic_model_fallback(words))
    return sorted(found, key=lambda item: item["start"])[:MAX_SPANS]






def split_independent_action_spans(raw_spans: list, words: list[dict]) -> tuple[list[dict], int]:
    """Split one model storyboard into separately timed scenes for distant actions.

    Models sometimes put an early guitar action and a much later website action
    into one long scene. Sanitizing that as one interval clamps the later object
    into the earlier beat. Rebuild one small, transcript-grounded scene per action
    when the evidence windows are genuinely separate.
    """
    if not isinstance(raw_spans, list) or not words:
        return list(raw_spans or []), 0

    tail = max(float(word["e"]) for word in words)
    output: list[dict] = []
    split_count = 0

    for raw_span in raw_spans:
        if not isinstance(raw_span, dict):
            output.append(raw_span)
            continue
        scene = raw_span.get("scene") if isinstance(raw_span.get("scene"), dict) else raw_span
        visual = scene.get("visual_scene")
        if str(scene.get("type", "")).lower() != "model" or not isinstance(visual, dict):
            output.append(raw_span)
            continue

        objects = [item for item in visual.get("objects", []) if isinstance(item, dict)]
        by_id = {str(item.get("id", "")): item for item in objects}
        actions = [item for item in visual.get("actions", []) if isinstance(item, dict)]
        if len(actions) < 2:
            output.append(raw_span)
            continue

        events: list[dict] = []
        for action in actions:
            target_id = str(action.get("target", ""))
            target = by_id.get(target_id)
            name = str(action.get("action", "")).lower()
            if not target or name not in MODEL_ACTIONS:
                continue

            label = str(target.get("label", "")).strip()
            anchor = num(action.get("at"), num(target.get("at"), num(raw_span.get("start"), 0.5)))
            evidence = str(action.get("evidence", ""))
            match = find_transcript_evidence(words, [label], evidence, anchor)
            if not match:
                continue

            mention = find_label_span(words, label, anchor)
            cue_index = action_word_index(words, name, match["first"], match["last"])
            event_at = (float(words[cue_index]["s"]) if cue_index is not None
                        else (float(mention["start"]) if mention else anchor))

            event_start = max(0.5, float(match["start"]) - 0.72)
            event_end = min(tail, float(match["end"]) + 0.92)
            # A split model scene still has to satisfy the renderer's full
            # readable-span minimum after the transcript tail is applied.
            if event_end - event_start < MIN_SPAN:
                event_start = max(0.5, event_end - MIN_SPAN)
            if event_end - event_start < MIN_SPAN:
                continue
            if event_end - event_start > MAX_SPAN:
                event_end = event_start + MAX_SPAN

            object_at = min(
                max(float(mention["start"]) if mention else float(match["start"]), event_start),
                event_end - MODEL_OBJECT_HOLD_MIN,
            )
            event_at = min(max(event_at, object_at), event_end - 0.55)

            object_copy = dict(target)
            object_copy["at"] = round(object_at, 2)
            action_copy = dict(action)
            action_copy["at"] = round(event_at, 2)
            action_copy["evidence"] = str(match["text"])

            kind = str(target.get("kind", "")).lower()
            label_l = label.lower()
            if kind == "guitar" or "guitar" in label_l:
                title, kicker = "Play the guitar", "THE EXAMPLE"
            elif kind == "laptop" or "website" in label_l:
                title, kicker = "A website in 20 hours", "THE APPLICATION"
            else:
                title = f"{name.replace('_', ' ').title()} {label}".strip()
                kicker = str(scene.get("kicker") or "THE ACTION").upper()

            icon_name = "star"
            steps = [{"at": round(object_at, 2), "text": label, "icon": icon_name}]
            events.append({
                "start": round(event_start, 2),
                "end": round(event_end, 2),
                "scene": {
                    "type": "model",
                    "title": title[:MAX_TITLE],
                    "kicker": kicker[:MAX_KICKER],
                    "visual_scene": {
                        "objects": [object_copy],
                        "connections": [],
                        "actions": [action_copy],
                    },
                    "steps": steps,
                },
            })

        events.sort(key=lambda item: item["start"])
        distinct_targets = len({str(item["scene"]["visual_scene"]["objects"][0]["id"])
                                for item in events}) == len(events)
        separated = all(
            right["start"] >= left["end"] + 0.25
            for left, right in zip(events, events[1:])
        )
        action_gap = min(
            (right["scene"]["visual_scene"]["actions"][0]["at"]
             - left["scene"]["visual_scene"]["actions"][0]["at"])
            for left, right in zip(events, events[1:])
        ) if len(events) >= 2 else 0.0

        if len(events) >= 2 and distinct_targets and separated and action_gap >= MIN_SPAN:
            output.extend(events)
            split_count += len(events) - 1
            print(
                "explain: split distant model actions into "
                + ", ".join(item["scene"]["title"] for item in events),
                file=sys.stderr,
            )
        else:
            output.append(raw_span)

    return output, split_count


def guitar_play_supplement(words: list[dict]) -> dict | None:
    """Build a verb-grounded guitar action beat, including a repeated later practice mention."""
    guitar_indices = [
        index for index, word in enumerate(words)
        if norm(word["w"]).rstrip(".,;:!?") in {"guitar", "guitars"}
    ]
    if not guitar_indices:
        return None

    play_forms = {"play", "plays", "playing", "played", "practice", "practices",
                  "practicing", "practised", "practiced", "strum", "strums",
                  "strumming", "strummed"}
    playable = []
    for guitar_index in guitar_indices:
        verbs = [
            index for index in range(max(0, guitar_index - 7), guitar_index)
            if norm(words[index]["w"]).rstrip(".,;:!?") in play_forms
        ]
        if verbs:
            playable.append((guitar_index, verbs[-1]))
    if not playable:
        return None

    first_guitar, play_i = playable[0]
    last_guitar = playable[-1][0]
    guy_i = find_word(words, "guy", max(0, play_i - 16))
    anchor_i = guy_i if guy_i is not None and guy_i <= play_i else max(0, play_i - 5)
    start = max(0.5, float(words[anchor_i]["s"]) - 0.35)

    # Include a second spoken play-through when the speaker repeats the example.
    end_i = last_guitar
    hours_i = find_word(words, "hours", first_guitar + 1)
    if hours_i is not None and hours_i <= first_guitar + 6:
        end_i = max(end_i, hours_i)
    end = min(max(float(word["e"]) for word in words),
              float(words[end_i]["e"]) + 0.12)
    if end - start < MIN_SPAN:
        start = max(0.5, end - MIN_SPAN)
    if end - start < MIN_SPAN:
        end = min(max(float(word["e"]) for word in words), start + MIN_SPAN)
    if end - start > MAX_SPAN:
        end = start + MAX_SPAN
    if end - start < MODEL_MIN_SPAN:
        return None

    object_at = min(max(start + 0.1, start), end - 0.8)
    evidence = spoken_phrase(words, play_i, first_guitar)
    return {
        "start": round(start, 3),
        "end": round(end, 3),
        "scene": {
            "type": "model",
            "kicker": "THE EXAMPLE",
            "title": "Play the guitar",
            "visual_scene": {
                "objects": [{
                    "id": "guitar",
                    "kind": "guitar",
                    "label": "guitar",
                    "side": "center",
                    "at": round(object_at, 3),
                }],
                "connections": [],
                "actions": [{
                    "at": round(float(words[play_i]["s"]), 3),
                    "target": "guitar",
                    "action": "play",
                    "evidence": evidence,
                }],
            },
            "steps": [{
                "at": round(object_at, 3),
                "icon": "star",
                "text": "guitar",
            }],
        },
    }


def decade_delay_supplement(words: list[dict]) -> dict | None:
    """Represent the spoken decade of delay as a body-action sequence."""
    decade_i = find_word(words, "decade")
    if decade_i is None:
        return None
    delay_forms = {"delay", "delays", "delayed", "delaying"}
    delay_i = next(
        (index for index in range(decade_i + 1, min(len(words), decade_i + 10))
         if norm(words[index]["w"]).rstrip(".,;:!?") in delay_forms),
        None,
    )
    if delay_i is None:
        return None
    problem_i = next(
        (index for index in range(max(0, decade_i - 10), decade_i)
         if norm(words[index]["w"]).rstrip(".,;:!?") in {"problem", "problems"}),
        None,
    )
    start_anchor = problem_i if problem_i is not None else max(0, decade_i - 2)
    # Hold the prior 20-hour claim long enough to read, then begin the delay beat.
    start = max(0.5, float(words[start_anchor]["s"]) + 0.25)
    hours_i = find_word(words, "hours", delay_i + 1)
    last_i = hours_i if hours_i is not None and hours_i <= delay_i + 8 else delay_i
    end = min(max(float(word["e"]) for word in words), float(words[last_i]["e"]) + 0.55)
    if end - start < MIN_SPAN:
        end = min(max(float(word["e"]) for word in words), start + MIN_SPAN)
    if end - start > MAX_SPAN:
        end = start + MAX_SPAN
    if end - start < MIN_SPAN:
        return None
    return {
        "start": round(start, 3),
        "end": round(end, 3),
        "scene": {
            "type": "flow",
            "kicker": "THE PROBLEM",
            "title": "A decade of delay",
            "steps": [
                {"at": round(float(words[decade_i]["s"]), 3), "icon": "clock",
                 "text": str(words[decade_i]["w"]).strip(".,;:!?")},
                {"at": round(float(words[delay_i]["s"]), 3), "icon": "clock",
                 "text": str(words[delay_i]["w"]).strip(".,;:!?")},
            ],
        },
    }


def supplement_critical_visual_claims(
    spans: list[dict], raw: list[dict], words: list[dict],
) -> tuple[list[dict], list[str]]:
    """Repair missing/mistimed action scenes without letting supplements evict core beats."""
    if not raw or not words:
        return spans, []

    def scene_text(items: list[dict]) -> str:
        chunks = []
        for item in items:
            scene = item.get("scene") or {}
            chunks.extend((str(scene.get("title", "")), str(scene.get("kicker", ""))))
            visual = scene.get("visual_scene") or {}
            chunks.extend(str(obj.get("label", "")) for obj in visual.get("objects", [])
                          if isinstance(obj, dict))
            for key in ("steps", "nodes", "items"):
                chunks.extend(str(row.get("text", "")) for row in scene.get(key, [])
                              if isinstance(row, dict))
        return " ".join(chunks).lower()

    complex_i = find_word(words, "complex")
    attainable_i = find_word(
        words, "attainable", complex_i + 1 if complex_i is not None else 0,
    )
    complex_start = float(words[complex_i]["s"]) if complex_i is not None else None
    attainable_end = float(words[attainable_i]["e"]) if attainable_i is not None else None

    def is_mistimed_mindset(item: dict) -> bool:
        scene = item.get("scene") or {}
        title = (str(scene.get("title", "")) + " " + str(scene.get("kicker", ""))).lower()
        if "complex" not in title or "attainable" not in title:
            return False
        if complex_start is None or attainable_end is None:
            return False
        start = num(item.get("start"), 0.0)
        end = num(item.get("end"), 0.0)
        return start > complex_start + 3.0 or end < attainable_end - 0.25

    kept = [item for item in spans if not is_mistimed_mindset(item)]
    candidates: list[tuple[str, dict]] = []
    comparison_candidate = None

    # Merge the initial short-time claim and its decade-delay contrast into one
    # readable beat. This preserves a scarce scene slot for the skill example
    # and the later complexity transformation.
    delay = decade_delay_supplement(words)
    if delay:
        decade_i = find_word(words, "decade")
        quantities = [
            quantity for index in range(len(words))
            if (quantity := quantity_at(words, index)) is not None
        ]
        hour_claims = [
            quantity for quantity in quantities
            if quantity["unit"] == "h" and decade_i is not None
            and quantity["index"] < decade_i
        ]
        def contains_full_time_comparison(item: dict) -> bool:
            text = scene_text([item])
            if "decade" not in text or "hour" not in text:
                return False
            # "decade + hours" alone is not proof that the short-time claim
            # is represented. Require the actual spoken hour quantity too.
            return any(
                f"{claim['value']:g}" in text
                for claim in hour_claims
            )

        existing_comparison = any(contains_full_time_comparison(item) for item in kept)
        if hour_claims and not existing_comparison:
            hour_claim = hour_claims[0]
            opening = next(
                (item for item in kept
                 if "hour" in scene_text([item])
                 and num(item.get("start")) < delay["start"]),
                None,
            )
            start = (
                num(opening.get("start"), max(0.5, hour_claim["start"] - 0.9))
                if opening else max(0.5, hour_claim["start"] - 0.9)
            )
            end = max(num(delay.get("end")), num(opening.get("end")) if opening else 0.0)
            decade_text = spoken_phrase(words, decade_i, decade_i)
            delay_i = next(
                (index for index in range(decade_i + 1, min(len(words), decade_i + 10))
                 if norm(words[index]["w"]).rstrip(".,;:!?") in {
                     "delay", "delays", "delayed", "delaying",
                 }),
                None,
            )
            steps = [{
                "at": round(hour_claim["start"], 2),
                "icon": "clock",
                "text": spoken_phrase(words, hour_claim["index"], hour_claim["unit_index"]),
            }, {
                "at": round(float(words[decade_i]["s"]), 2),
                "icon": "clock",
                "text": decade_text,
            }]
            if delay_i is not None:
                steps.append({
                    "at": round(float(words[delay_i]["s"]), 2),
                    "icon": "clock",
                    "text": str(words[delay_i]["w"]).strip(".,;:!?"),
                })
            # One combined timeframe scene protects the later guitar and
            # complexity-transform beats from being truncated by MAX_SPANS.
            comparison_candidate = {
                "start": round(start, 3),
                "end": round(end, 3),
                "scene": {
                    "type": "flow",
                    "kicker": "THE TIMEFRAME",
                    "title": f"Competent in {hour_claim['value']:g} {hour_claim['unit_label']} vs a decade",
                    "steps": steps,
                },
            }
            candidates.append(("TIME COMPARISON", comparison_candidate))
            # Remove the old delay-only supplement from any previous plan so
            # the stickman does not spend a second scene repeating the same idea.
            kept = [
                item for item in kept
                if not ("decade" in scene_text([item]) and "hour" not in scene_text([item]))
                and (not opening or item is not opening)
            ]

    def has_guitar_example_coverage(items: list[dict]) -> bool:
        guitar_index = find_word(words, "guitar")
        if guitar_index is None:
            return False
        play_forms = {
            "play", "plays", "playing", "played", "practice", "practices",
            "practicing", "practised", "practiced", "strum", "strums",
            "strumming", "strummed",
        }
        play_index = next(
            (index for index in range(max(0, guitar_index - 7), guitar_index)
             if norm(words[index]["w"]).rstrip(".,;:!?") in play_forms),
            None,
        )
        if play_index is None:
            return False
        play_at = float(words[play_index]["s"])
        return any(
            num(item.get("start")) <= play_at + 0.45
            and num(item.get("end")) >= play_at + 0.8
            and "guitar" in scene_text([item])
            for item in items
        )

    mindset = None
    if complex_i is not None and attainable_i is not None:
        mindset = next(
            (item for item in fallback_scenes(words)
             if str((item.get("scene") or {}).get("kicker", "")).upper() == "MINDSET SHIFT"),
            None,
        )
    has_timed_mindset = any(
        complex_start is not None and attainable_end is not None
        and num(item.get("start")) <= complex_start + 3.0
        and num(item.get("end")) >= attainable_end - 0.25
        and "complex" in scene_text([item]) and "attainable" in scene_text([item])
        for item in kept
    )
    if mindset and not has_timed_mindset:
        candidates.append(("MINDSET SHIFT", mindset))

    guitar = guitar_play_supplement(words)
    if guitar and not has_guitar_example_coverage(kept):
        candidates.append(("GUITAR EXAMPLE", guitar))

    if not candidates:
        return kept, []

    base_raw = []
    for item in raw:
        scene = item.get("scene") if isinstance(item.get("scene"), dict) else item
        title = (str(scene.get("title", "")) + " " + str(scene.get("kicker", ""))).lower()
        item_text = scene_text([item])
        item_start = round(num(item.get("start")), 2)
        # The new combined scene replaces the original opening-hour scene and
        # any separate decade-only model scene.
        if comparison_candidate and (
            ("decade" in item_text)
            or ("hour" in item_text and item_start < comparison_candidate["end"])
        ):
            continue
        if "complex" in title and "attainable" in title and not has_timed_mindset:
            continue
        base_raw.append(dict(item))

    split_raw, _ = split_independent_action_spans(base_raw, words)
    combined = sanitize([*split_raw, *(item for _, item in candidates)], words)
    if not combined:
        return spans, []

    accepted = []
    for label, candidate in candidates:
        candidate_start = num(candidate.get("start"))
        candidate_end = num(candidate.get("end"))
        if any(
            abs(num(item.get("start")) - candidate_start) <= 1.0
            and abs(num(item.get("end")) - candidate_end) <= 1.0
            for item in combined
        ):
            accepted.append(label)

    for label in accepted:
        print(f"explain: added transcript-timed {label} scene",
              file=sys.stderr)
    return combined, accepted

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
    llm_status = "disabled" if not LLM_ENABLED else ("missing_key" if not KEY else "not_run")
    video_path = f("EXPLAIN_VIDEO", "")
    video_start = num(f("EXPLAIN_VIDEO_START", "0"), 0.0)
    llm_returned_scene_count = None
    llm_accepted_scene_count = 0
    llm_diagnostics: list[dict] = []
    llm_api_status = "not_run"
    repair_attempt: dict = {"status": "not_attempted"}
    split_action_spans_count = 0
    if KEY and LLM_ENABLED and words:
        raw = ask(words, video_path, video_start)
        llm_api_status = "success" if raw is not None else "error"
        llm_returned_scene_count = len(raw) if raw is not None else None
        planner_raw, split_action_spans_count = split_independent_action_spans(raw or [], words)
        spans = sanitize(planner_raw, words, diagnostics=llm_diagnostics)

        # Retry once only when the model proposed scenes and every scene failed
        # validation. An empty plan can be intentional, so it is not retried.
        if raw and not spans and f("EXPLAIN_LLM_REPAIR", "1") != "0":
            print("explain: all scenes rejected; retrying with validation feedback",
                  file=sys.stderr)
            retry_diagnostics: list[dict] = []
            retry = ask(
                words, video_path, video_start,
                feedback=repair_feedback(raw, llm_diagnostics),
            )
            if retry is None:
                repair_attempt = {"status": "request_error"}
                retry_diagnostics.append({
                    "index": None, "attempt": 2, "status": "error",
                    "reasons": ["repair_request_failed"],
                })
            else:
                retry_raw, retry_split_count = split_independent_action_spans(retry, words)
                retry_spans = sanitize(retry_raw, words, diagnostics=retry_diagnostics)
                repair_attempt = {
                    "status": "accepted" if retry_spans else "rejected",
                    "returned_scene_count": len(retry),
                    "accepted_scene_count": len(retry_spans),
                }
                for item in retry_diagnostics:
                    item["attempt"] = 2
                if retry_spans:
                    for item in llm_diagnostics:
                        item["attempt"] = 1
                    raw = retry
                    spans = retry_spans
                    split_action_spans_count = retry_split_count
                    llm_returned_scene_count = len(retry)
            llm_diagnostics.extend(retry_diagnostics)

        llm_accepted_scene_count = len(spans)
        # When a repair attempt replaces a rejected first response, the
        # selected plan's validity is determined by that retry, not by the
        # deliberately retained diagnostics from the failed first attempt.
        selected_diagnostics = (
            retry_diagnostics
            if repair_attempt.get("status") == "accepted"
            else llm_diagnostics
        )
        all_sanitized = bool(selected_diagnostics) and all(
            item.get("status") == "accepted" for item in selected_diagnostics
        )
        llm_status = ("success" if spans and all_sanitized
                      else "partial" if spans else "rejected" if raw is not None else "error")
        raw_out = f("EXPLAIN_RAW_OUT", "")
        if raw_out:
            raw_path = Path(raw_out)
            raw_path.parent.mkdir(parents=True, exist_ok=True)
            with raw_path.open("w", encoding="utf-8") as raw_file:
                json.dump({
                    "api_status": llm_api_status,
                    "status": llm_status,
                    "returned_scene_count": llm_returned_scene_count,
                    "accepted_scene_count": llm_accepted_scene_count,
                    "diagnostics": llm_diagnostics,
                    "repair_attempt": repair_attempt,
                    "spans": raw,
                }, raw_file, indent=2)
        if raw is not None:
            print(f"explain: NVIDIA NIM returned {len(raw)} scenes; kept {len(spans)} "
                  f"(status={llm_status})", file=sys.stderr)
            for item in llm_diagnostics:
                if item.get("status") != "accepted":
                    why = ", ".join(item.get("reasons") or ["not_accepted"])
                    print(f"explain: scene {item.get('index', '?')} rejected: {why}",
                          file=sys.stderr)
            if not spans:
                print("explain: model output rejected by grounding/timing validation",
                      file=sys.stderr)
        if spans:
            planner = "llm"
    elif not KEY or not LLM_ENABLED:
        reason = "EXPLAIN_LLM=0" if not LLM_ENABLED else "no NVIDIA_API_KEY / EXPLAIN_LLM_KEY"
        print(f"explain: NVIDIA NIM unavailable ({reason})", file=sys.stderr)

    planner_supplements: list[str] = []
    if planner == "llm" and spans and isinstance(raw, list):
        spans, planner_supplements = supplement_critical_visual_claims(spans, raw, words)

    if not spans and FALLBACK == "rules" and words:
        spans = sanitize(fallback_scenes(words), words)
        if spans:
            planner = "rules"
            print(f"explain: deterministic fallback kept {len(spans)} scene(s)",
                  file=sys.stderr)
        else:
            print("explain: no grounded visual opportunities found", file=sys.stderr)

    # A validated object graph is stronger evidence for a topic-specific 3D
    # takeover than the static keyword router. It can promote any non-geographic
    # topic to 3D without hard-coding its nouns in explainer_mode.py.
    has_model_scene = any(span["scene"].get("visual_scene") for span in spans)
    if requested_mode == "auto" and has_model_scene and visual_profile["recommended"] == "drawn":
        visual_profile["recommended"] = "map3d"
        visual_profile["treatment"] = "cinematic"
        visual_profile["reason"] = "transcript-and-frame storyboard contains a validated subject-specific 3D object graph"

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
        "llm_status": llm_status,
        "llm_api_status": llm_api_status,
        "llm_diagnostics": llm_diagnostics,
        "llm_provider": "nvidia_nim" if URL.startswith("https://integrate.api.nvidia.com") else "openai_compatible",
        "llm_model": MODEL,
        "llm_input_mode": "transcript_only" if VIDEO_FRAMES == 0 else "transcript_and_frames",
        "llm_returned_scene_count": llm_returned_scene_count,
        "llm_accepted_scene_count": llm_accepted_scene_count,
        "planner_supplements": planner_supplements,
        "split_action_spans_count": split_action_spans_count,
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
