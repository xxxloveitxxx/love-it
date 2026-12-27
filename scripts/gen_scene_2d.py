#!/usr/bin/env python3
"""Direct 2D stick-figure explainer scenes from a beat.

The renderer (animation/scratch/scene2d.html) is a fixed SVG stage: a rigged
stick figure, a door, a phone, speech bubbles and arrows. This module only
writes the choreography — who moves where, which prop changes, what the
headline says — so a bad model response can never break the renderer.

    plan, _ = plan_beat(beat, context)
    spec = scene_spec(beat, plan, "#0d1724", "#f3c56b")
"""
from __future__ import annotations

import json
import os
import re
import sys
import time
import urllib.error
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import gen_scene_code as gc  # noqa: E402  (LLM config, _post, split helpers)
import scene_plan_validator as plan_validator  # noqa: E402

ACTOR_ACTIONS = {
    "stand", "walk", "run", "point", "push", "pull", "push_away", "shrug", "nod", "shake",
    "slump", "raise_hand", "turn", "idle", "enter", "exit", "look", "think", "jump",
    "reach", "pick_up", "lift", "carry", "drop", "climb", "give", "receive",
    "cover_ears", "shield", "overwhelm", "celebrate", "kneel", "sit",
}
PROP_TYPES = {
    "door", "phone", "bubble", "arrow", "dumbbell", "barbell", "goal",
    "boulder", "crowd", "volume", "gift", "scales", "stairs", "chair",
}
PROP_ACTIONS = {"open", "close", "message", "show", "hide", "lift", "drop", "turn_down", "turn_up", "shake", "press"}
MOVES = {
    "walk", "run", "push", "pull", "push_away", "overwhelm", "shrug", "shake", "slump",
    "raise_hand", "turn", "enter", "exit", "point", "look", "think", "jump",
    "reach", "pick_up", "lift", "carry", "drop", "climb", "give", "receive",
    "cover_ears", "shield", "celebrate", "kneel", "sit",
}
STORY_ACTIONS = {
    "run", "push", "pull", "push_away", "jump", "reach", "pick_up",
    "lift", "carry", "drop", "climb", "give", "receive", "cover_ears",
    "shield", "overwhelm", "celebrate", "kneel", "enter", "exit", "raise_hand", "sit",
}

SYSTEM = """You are the physical-action storyboard director for a podcast-to-animation short.
You do not write code. Return one JSON choreography and nothing else.

The same recurring stick-figure character must physically ACT OUT the current spoken beat.
Treat the transcript as the script, not as a topic label. A viewer with the sound muted must
understand the beat from the character's body action and the objects they interact with.

Available character actions:
  stand, walk, run, point, push, pull, push_away, shrug, nod, shake, slump,
  raise_hand, turn, enter, exit, look, think, jump, reach, pick_up, lift,
  carry, drop, climb, give, receive, cover_ears, shield, overwhelm, celebrate, kneel, sit.

Available props:
  door, phone, bubble, arrow, dumbbell, barbell, goal, boulder, crowd,
  volume, gift, scales, stairs, chair.
Prop actions: open, close, message, show, hide, lift, drop, turn_down, turn_up, shake.

Storyboarding rules:
- Every beat needs a specific physical event, not a sequence of generic reactions.
  Use at least one story action such as lifting, carrying, climbing, pushing, giving,
  reaching, shielding, running, or interacting with a meaningful prop.
- Abstract language still needs a concrete visual. Turn the spoken idea into a simple
  physical metaphor the audience can read immediately, without inventing facts:
    "hard thing / effort" -> move or lift a heavy object toward a visible goal;
    "sacrifice / trade-off" -> balance or carry competing weights;
    "doubt" -> the character physically hesitates, folds inward or struggles under pressure;
    "people judging / outside opinions" -> a crowd visibly encroaches, points or surrounds;
    "turn down the volume" -> the character reaches for and rotates a volume control down;
    "gift" -> the character picks up and hands over a gift.
  These are examples, not fixed templates. Choose the metaphor that best fits the exact words.
- Workout, exercise, lifting, gym or training should use a dumbbell or barbell and a real lift,
  carry, pick-up or deliberate decision to leave it. Do not depict workout as just thinking.
- Use a goal when the line describes something being pursued, achieved or worked toward.
  Use a crowd when the line refers to other people or outside pressure. Use volume for audio,
  noise or turning people down. Use scales for explicit trade-offs/balance. Use a gift when
  the line describes giving a gift. Use boulder/stairs when effort or an obstacle is central.
  When the narration says "pull up a chair", "sit down", or "take a seat", use a chair prop,
  pull it toward the character, and finish with a clear seated pose. Never substitute stairs,
  a door, or kneeling for a chair/sitting action.
- The hero action must change over time: establish the starting situation, perform the action,
  and hold the result. Do not snap to the final pose at t=0.
- Use 3-5 timed steps across the beat, including at least two actor steps. Avoid leaving most
  of the beat as a static hold. At least one actor step must be a story action, not nod/look/think.
- Prefer different action and prop combinations in adjacent beats. Do not reset a continuous
  object or repeat the same gesture merely to fill time. Keep positions coherent with the prior beat.
- Props should be positioned where the character can physically reach them. Actor and prop
  coordinates use a 0-1 horizontal axis; 0.15-0.45 is left, 0.55-0.85 is right.
  Keep clear space between the character and prop until the character approaches it.
- Use one main character and, when needed, a crowd prop for background people. Do not create
  a second lead character unless dialogue explicitly requires one.
- A step that interacts with an object should include "target": the matching prop id.
  Give, receive, pick_up, lift, carry, drop and reach should target the relevant prop.
- Use phone only for phone/text/SMS/DM/messages. Use a door for leaving/entering/staying in.
  Friends speaking is not automatically a phone scene.
- Do not use shrug as a generic ending. Use it only for uncertainty explicitly in the line.
  Never repeat shrug in adjacent beats.
- A point action must target a prop or a different position from the actor.
- headline: at most 5 words taken verbatim from the beat, uppercase, broken with \\n into at most 2 lines.
- labels: usually empty. Only a word that appears verbatim in the beat, at most one.

Return JSON:
{"headline":"TURN DOWN THE VOLUME","actors":[{"id":"you","x":0.30}],
 "props":[{"id":"volume","type":"volume","x":0.76}],
 "steps":[
   {"t":0.2,"actor":"you","action":"walk","x":0.48},
   {"t":1.1,"actor":"you","action":"reach","target":"volume"},
   {"t":2.0,"actor":"you","action":"turn","target":"volume"},
   {"t":2.8,"prop":"volume","action":"turn_down"}
 ],
 "labels":[]}"""


def _json_object(text: str) -> dict | None:
    text = text.strip()
    if text.startswith("```"):
        text = re.sub(r"^```[a-zA-Z]*\s*|\s*```$", "", text)
    start, end = text.find("{"), text.rfind("}")
    if start < 0 or end <= start:
        return None
    try:
        value = json.loads(text[start:end + 1])
    except json.JSONDecodeError:
        return None
    return value if isinstance(value, dict) else None


def _words(text: str) -> list[str]:
    return re.findall(r"[A-Za-z']+", text)


def _verbatim(text: str, phrase: str) -> bool:
    want = [w.lower() for w in _words(phrase)]
    have = " " + " ".join(w.lower() for w in _words(text)) + " "
    return bool(want) and f" {' '.join(want)} " in have


TAIL_STOPWORDS = {"the", "a", "an", "to", "of", "in", "for", "at", "on", "with", "it", "is", "are", "was", "and"}
PROFANITY = {"fuck", "fucked", "fucking", "shit", "shits", "bitch", "cunt", "dick", "pussy", "asshole"}


def _content_words(clause: str) -> list[str]:
    words = [w for w in _words(clause)
             if w.lower() not in {"and", "but", "so", "because", "that", "like", "just", "well"} and w.lower() not in PROFANITY]
    while len(words) > 2 and words[-1].lower() in TAIL_STOPWORDS:
        words.pop()
    return words


def _bubble_excerpt(text: str) -> str:
    """Choose a short phrase actually spoken in this beat for a speech bubble."""
    sentences = [part.strip() for part in re.split(r"(?<=[.!?])\s+", text) if part.strip()]
    source = sentences[0] if sentences else text
    words = [word for word in _words(source) if word.lower() not in PROFANITY][:7]
    return " ".join(words)[:44]


def headline_for(beat_text: str, proposed: str | None = None) -> str:
    """A short headline built from words the narrator actually says."""
    if proposed and _verbatim(beat_text, proposed.replace("\n", " ")) \
            and not (set(w.lower() for w in _words(proposed)) & PROFANITY):
        lines = [line.strip().upper() for line in str(proposed).split("\n") if line.strip()][:2]
        if lines and len(" ".join(lines)) <= 42:
            return "\n".join(lines)
    clauses = [c.strip() for c in re.split(r"[.!;:,\u2014]", beat_text) if c.strip()]
    if "?" in beat_text:
        before = beat_text.split("?")[0]
        clauses = [c.strip() for c in re.split(r"[.!;:,\u2014]", before) if c.strip()]
    words: list[str] = []
    for clause in clauses[::-1]:
        candidate = _content_words(clause)
        if 2 <= len(candidate) <= 8:
            words = candidate
            break
    if not words:
        words = _content_words(" ".join(clauses))[-6:]
    words = words[:6]
    if not words:
        return ""
    if len(words) <= 3:
        return " ".join(words).upper()
    half = (len(words) + 1) // 2
    return f"{' '.join(words[:half]).upper()}\n{' '.join(words[half:]).upper()}"


def _clamp(value, lo: float, hi: float, fallback: float) -> float:
    try:
        return max(lo, min(hi, float(value)))
    except (TypeError, ValueError):
        return fallback


def _enforce_spoken_actions(beat_text: str, actors: list[dict], props: list[dict],
                            steps: list[dict]) -> tuple[list[dict], list[dict], list[dict]]:
    """Keep only transcript-grounded objects and give them a readable action sequence."""
    lower = beat_text.lower()
    requested: dict[str, int] = {}

    def need(kind: str, priority: int) -> None:
        requested[kind] = max(priority, requested.get(kind, 0))

    workout = bool(re.search(r"\b(workout|work out|gym|exercise|training|weights?)\b", lower))
    volume = bool(re.search(r"\b(turn down|volume|loud|noise|sound)\b", lower))
    people = bool(re.search(r"\b(people|friends|everyone|everybody|outside|opinions|judg(?:e|es|ing|ment)|critics)\b", lower))
    diminished = bool(re.search(
        r"\b(diminish(?:ed|es|ing)?|undermin(?:e|es|ed|ing)|weaken(?:ed|s|ing)?)\b", lower
    ))
    doubt = bool(re.search(r"\b(doubt|uncertain|uncertainty|hesitat(?:e|ion)|not sure)\b", lower))
    effort = bool(re.search(r"\b(efforts?|sacrific(?:e|es)|trade.?offs?|hard thing|challenges?|obstacles?|difficult(?:y)?)\b", lower))
    door = bool(re.search(r"\b(stay(?:ing)? in|get out|leave|leaving|door|room)\b", lower))
    gift = bool(re.search(r"\b(gift|give everybody|give everyone|give them)\b", lower))
    tradeoff = bool(re.search(r"\b(trade.?offs?|sacrific(?:e|es)|balance)\b", lower))
    desire = bool(re.search(r"\b(want|wants|wanted|wanting|desire|desiring|hope|hoping)\b", lower))
    goal = bool(re.search(r"\b(goal|achiev(?:e|es|ed|ing)|pursu(?:e|es|ed|ing)|aim(?:ing)?|get there)\b", lower)) or (desire and not door)
    missed_workout = workout and bool(re.search(r"\b(miss|missed|skip|skipped)\b", lower)) and not desire
    phone = bool(re.search(r"\b(phone|text|texting|sms|dm|messages?)\b", lower))
    dialogue = bool(re.search(r"\b(friends?|saying|said|asked|told|telling|talking|speaking)\b", lower))
    progression = bool(re.search(r"\b(increase|increased|increasing|multiply|multiplied|multiplying|more|less|grow|growing|rise|fall)\b", lower))

    seating = bool(re.search(
        r"\bchair\b|\bsit(?:ting)?\s+down\b|\b(?:take|have)\s+(?:a\s+)?seat\b",
        lower,
    ))
    if seating:
        need("chair", 155)
    if workout:
        weight_type = next((p.get("type") for p in props if p.get("type") in {"dumbbell", "barbell"}), "dumbbell")
        need(weight_type, 135)
    if volume: need("volume", 145)
    if gift and not volume: need("gift", 100)
    if people and not (door and workout): need("crowd", 115)
    if doubt and not people: need("boulder", 130)
    if effort and not tradeoff and not workout: need("boulder", 120)
    if tradeoff: need("scales", 125)
    if door: need("door", 142 if workout else 105)
    if goal: need("goal", 95)
    if phone: need("phone", 85)

    priority = {
        "chair": 155, "dumbbell": 135, "barbell": 135, "volume": 145, "crowd": 115,
        "boulder": 120, "scales": 125, "door": 142, "goal": 95,
        "gift": 100, "stairs": 75, "phone": 85, "bubble": 35, "arrow": 20,
    }
    grounded_existing = {
        "dumbbell": workout, "barbell": workout,
        "volume": volume, "crowd": people,
        "boulder": (doubt and not people) or (effort and not tradeoff and not workout),
        "scales": tradeoff, "door": door,
        "goal": goal, "gift": gift, "phone": phone,
        "stairs": bool(re.search(r"\b(stairs?|climb(?:ing)?)\b", lower)),
        "chair": seating,
        "bubble": (dialogue or "?" in beat_text or any(
            prop.get("type") == "bubble" and _verbatim(beat_text, prop.get("text", ""))
            for prop in props
        )),
        "arrow": progression,
    }
    candidates: dict[str, dict] = {}
    for prop in props:
        kind = prop.get("type")
        if kind in PROP_TYPES and grounded_existing.get(kind, False) and kind not in candidates:
            candidates[kind] = dict(prop)
    for kind, score in requested.items():
        if kind not in candidates:
            candidates[kind] = {"id": kind, "type": kind, "x": 0.72}
        priority[kind] = max(score, priority.get(kind, 0))

    ranked = sorted(candidates.values(),
                    key=lambda prop: priority.get(prop["type"], 10),
                    reverse=True)
    if not ranked:
        # For a beat that contains no concrete event noun, represent the
        # actual spoken line as dialogue rather than silently dropping it.
        excerpt = _bubble_excerpt(beat_text)
        if excerpt:
            ranked = [{"id": "speech", "type": "bubble", "x": 0.78, "text": excerpt}]
    selected = ranked[:2]
    selected_ids = {prop["id"] for prop in selected}
    selected_types = {prop["type"] for prop in selected}

    # Put paired objects on distinct sides of the stage. The actor starts left
    # of them, so walking, lifting and reaching can read as separate events.
    if len(selected) == 1:
        prop = selected[0]
        actor_x = float(actors[0].get("x", 0.3))
        prop_x = float(prop.get("x", 0.72))
        if prop["type"] in {"dumbbell", "barbell"}:
            prop["x"] = 0.58 if actor_x < 0.5 else 0.42
        elif prop["type"] == "crowd":
            prop["x"] = 0.38 if actor_x > 0.5 else 0.62
        elif abs(prop_x - actor_x) < 0.22:
            prop["x"] = 0.78 if actor_x < 0.5 else 0.22
    if len(selected) == 1 and doubt and not people and not effort and selected[0]["type"] == "boulder":
        selected[0]["x"] = min(0.88, max(0.12, float(actors[0].get("x", 0.3)) + 0.10))
        selected[0]["y"] = 870
        selected[0]["scale"] = 0.62
    if len(selected) == 2:
        pair_x = {
            frozenset({"dumbbell", "goal"}): {"dumbbell": 0.48, "goal": 0.82},
            frozenset({"barbell", "goal"}): {"barbell": 0.48, "goal": 0.82},
            frozenset({"boulder", "goal"}): {"boulder": 0.48, "goal": 0.82},
            frozenset({"scales", "goal"}): {"scales": 0.48, "goal": 0.82},
            frozenset({"boulder", "crowd"}): {"boulder": 0.48, "crowd": 0.83},
            frozenset({"volume", "crowd"}): {"volume": 0.48, "crowd": 0.83},
            frozenset({"door", "crowd"}): {"door": 0.58, "crowd": 0.84},
            frozenset({"door", "dumbbell"}): {"door": 0.48, "dumbbell": 0.82},
            frozenset({"door", "barbell"}): {"door": 0.48, "barbell": 0.82},
        }.get(frozenset(selected_types), {
            selected[0]["type"]: 0.48, selected[1]["type"]: 0.83,
        })
        for prop in selected:
            if prop["type"] in pair_x:
                prop["x"] = pair_x[prop["type"]]
        actors[0]["x"] = 0.24

    # Drop steps aimed at objects that did not survive the grounding check;
    # also discard model-invented action/prop combinations that make no sense.
    target_actions = {
        "dumbbell": {"look", "point", "walk", "run", "reach", "pick_up", "lift", "carry", "drop", "give", "receive"},
        "barbell": {"look", "point", "walk", "run", "reach", "pick_up", "lift", "carry", "drop", "give", "receive"},
        "goal": {"look", "point", "reach", "climb", "celebrate", "walk", "run", "enter", "exit"},
        "boulder": {"look", "point", "push", "pull", "push_away", "shield", "walk", "run", "climb"},
        "crowd": {"look", "point", "shield", "overwhelm", "cover_ears", "push_away", "walk", "run", "turn"},
        "volume": {"look", "point", "reach", "turn", "cover_ears", "walk"},
        "scales": {"look", "point", "reach", "carry", "push", "pull", "walk"},
        "door": {"look", "point", "walk", "run", "push", "pull", "enter", "exit"},
        "gift": {"look", "point", "reach", "pick_up", "carry", "give", "receive", "drop"},
        "chair": {"look", "point", "walk", "reach", "pull", "push", "sit"},
        "phone": {"look", "point", "reach", "walk", "turn", "think"},
        "stairs": {"look", "point", "walk", "run", "climb", "reach"},
        "bubble": {"look", "point", "think", "nod", "walk", "turn", "raise_hand"},
        "arrow": {"look", "point", "walk", "turn", "think"},
    }
    cleaned_steps = []
    for raw_step in steps:
        step = dict(raw_step)
        if step.get("prop") and step["prop"] not in selected_ids:
            continue
        if step.get("target"):
            target_prop = next((p for p in selected if p["id"] == step["target"]), None)
            if not target_prop:
                step.pop("target", None)
            elif step.get("action") not in target_actions.get(target_prop["type"], MOVES):
                continue
        if step.get("actor"):
            action = step.get("action")
            if action == "walk" and not step.get("target"):
                continue
            if action == "push_away" and not ({"crowd", "boulder"} & selected_types):
                continue
            if action in {"shield", "cover_ears"} and not ({"crowd", "volume"} & selected_types):
                continue
            if action == "climb" and not ({"stairs", "boulder", "goal"} & selected_types):
                continue
            if action in {"enter", "exit"} and "door" not in selected_types:
                continue
        cleaned_steps.append(step)
    steps = cleaned_steps
    if selected_types & {"dumbbell", "barbell", "door", "boulder", "crowd", "volume",
                         "scales", "goal", "gift", "stairs", "chair"}:
        generic_filler = {"stand", "idle", "nod", "shake", "shrug", "think", "slump", "turn"}
        steps = [step for step in steps if not (
            step.get("actor") and step.get("action") in generic_filler
        )]

    def actor_event(action: str, at: float, target: str | None = None,
                    x: float | None = None) -> None:
        for existing in steps:
            if not existing.get("actor") or existing.get("action") != action:
                continue
            same_target = target is None or existing.get("target") == target
            if action not in {"walk", "run"} and same_target:
                # Canonical event ordering wins over timestamps guessed by the
                # model; otherwise a lift could be scheduled before the walk
                # that is supposed to bring the character to the object.
                existing["t"] = at
                if target is not None:
                    existing["target"] = target
                if x is not None:
                    existing["x"] = x
                return
            close_in_time = abs(float(existing.get("t", -99)) - at) < 0.35
            same_x = x is None or (existing.get("x") is not None and abs(float(existing["x"]) - x) < 0.10)
            if close_in_time and same_target and same_x:
                return
        entry = {"t": at, "actor": actors[0]["id"], "action": action}
        if target and target in selected_ids:
            entry["target"] = target
        if x is not None:
            entry["x"] = x
        steps.append(entry)

    def prop_event(kind: str, action: str, at: float) -> None:
        prop = next((p for p in selected if p["type"] == kind), None)
        if not prop:
            return
        for existing in steps:
            if existing.get("prop") == prop["id"] and existing.get("action") == action:
                existing["t"] = at
                return
        steps.append({"t": at, "prop": prop["id"], "action": action})

    # People become a visible crowd. When a door is also present, the character
    # leaves rather than trying to move through the crowd and the doorway at once.
    if "crowd" in selected_types:
        prop_event("crowd", "show", 0.15)
        if volume:
            actor_event("cover_ears", 0.45, "crowd")
        elif door:
            actor_event("shield", 0.65, "crowd")
        elif people and (diminished or progression):
            # Here the narration says the crowd reduces somebody's certainty.
            # Let the crowd press inward while the character recoils and folds;
            # do not reuse the opposite action of pushing the crowd away.
            steps = [s for s in steps if not (
                s.get("actor") and s.get("action") in {
                    "point", "walk", "push_away", "push", "shield", "look", "kneel",
                } and s.get("target") in {None, "crowd"}
            )]
            prop_event("crowd", "press", 0.90)
            actor_event("overwhelm", 1.15, "crowd")
        elif people:
            # Social pressure is an external force: the crowd itself approaches
            # and the actor pushes it away. push_away performs its own measured
            # approach; a separate walk would move the actor through the crowd.
            steps = [s for s in steps if not (
                s.get("actor") and s.get("target") == "crowd"
                and s.get("action") in {"point", "walk"}
            )]
            actor_event("push_away", 1.35, "crowd", 0.60)
            prop_event("crowd", "shake", 2.20)
        elif doubt:
            actor_event("shield", 2.15, "crowd")

    if "dumbbell" in selected_types or "barbell" in selected_types:
        weight = next(p["id"] for p in selected if p["type"] in {"dumbbell", "barbell"})
        if missed_workout:
            # A missed workout is an avoidance action: do not also lift the weight.
            steps = [s for s in steps if not (
                s.get("actor") and s.get("target") == weight and
                s.get("action") in {"reach", "pick_up", "lift", "carry", "drop", "give", "receive"}
            )]
            steps = [s for s in steps if not (
                s.get("actor") and s.get("action") in {"nod", "shrug", "shake", "think", "slump"}
            )]
            actor_event("look", 0.25, weight)
            actor_event("turn", 0.95)
            actor_event("walk", 1.65, x=0.16)
        else:
            if "door" in selected_types:
                # The spoken situation is leaving home to pursue the workout:
                # cross the doorway first, then approach and pick up the weight.
                door_id = next(p["id"] for p in selected if p["type"] == "door")
                actor_event("walk", 0.25, door_id, 0.40)
                actor_event("exit", 1.55, door_id, 0.58)
                # Exit fades the actor out; re-enter at the gym side before
                # the weight interaction so the later action stays visible.
                actor_event("enter", 2.05, x=0.62)
                actor_event("walk", 2.35, weight, 0.78)
                actor_event("pick_up", 2.95, weight)
                actor_event("lift", 3.60, weight)
            else:
                actor_event("walk", 0.30, x=0.50)
                actor_event("pick_up", 1.15, weight)
                actor_event("lift", 2.10, weight)
                if "goal" in selected_types:
                    actor_event("carry", 2.85, weight, 0.62)

    if "volume" in selected_types:
        volume_id = next(p["id"] for p in selected if p["type"] == "volume")
        if "crowd" in selected_types:
            actor_event("walk", 1.55, volume_id, 0.42)
            actor_event("reach", 2.25, volume_id)
            actor_event("turn", 2.85)
            prop_event("volume", "turn_down", 3.45)
        else:
            actor_event("walk", 0.35, volume_id, 0.42)
            actor_event("reach", 1.25, volume_id)
            actor_event("turn", 1.95)
            prop_event("volume", "turn_down", 2.65)

    if "gift" in selected_types:
        gift_id = next(p["id"] for p in selected if p["type"] == "gift")
        prop_event("gift", "show", 0.15)
        actor_event("walk", 0.30, gift_id, 0.42)
        actor_event("pick_up", 1.15, gift_id)
        actor_event("give", 2.25, gift_id, 0.84)

    if "door" in selected_types:
        door_id = next(p["id"] for p in selected if p["type"] == "door")
        if "dumbbell" not in selected_types and "barbell" not in selected_types:
            actor_event("walk", 0.30, door_id, 0.45)
            prop_event("door", "open", 1.35)
            actor_event("exit", 2.45, door_id, 0.90)
        else:
            # Workout-plus-door beats are scheduled in the weight sequence
            # above, with the door opened before exiting.
            prop_event("door", "open", 1.05)

    if "boulder" in selected_types:
        rock_id = next(p["id"] for p in selected if p["type"] == "boulder")
        prop_event("boulder", "show", 0.15)
        if doubt and not people and not effort:
            # Internal doubt is shown as a load overhead; the person buckles,
            # rather than trying to push an external obstacle.
            steps = [s for s in steps if not (
                s.get("actor") and (
                    s.get("action") in {
                        "push", "pull", "push_away", "climb", "walk",
                        "pick_up", "lift", "carry", "drop", "give", "receive",
                    }
                    and s.get("target") in {None, rock_id}
                )
            )]
            actor_event("look", 0.55, rock_id)
            prop_event("boulder", "shake", 1.10)
            actor_event("kneel", 1.35)
        else:
            explicit_climb = bool(re.search(r"\b(climb(?:ing|ed)?|stairs?)\b", lower))
            steps = [s for s in steps if not (
                s.get("actor") and (
                    s.get("action") in {"walk", "reach", "pick_up", "lift", "carry", "drop", "give", "receive"}
                    or (s.get("action") == "climb" and not explicit_climb)
                )
            )]
            actor_event("walk", 0.55, rock_id, 0.30)
            actor_event("push", 1.45, rock_id, 0.62)
            if "goal" in selected_types:
                goal_id = next(p["id"] for p in selected if p["type"] == "goal")
                if explicit_climb:
                    actor_event("climb", 2.60, goal_id, 0.78)
                else:
                    steps = [s for s in steps if not (
                        s.get("actor") and s.get("action") == "climb"
                        and s.get("target") == goal_id
                    )]
                    actor_event("point", 3.05, goal_id)

    if "scales" in selected_types:
        scale_id = next(p["id"] for p in selected if p["type"] == "scales")
        prop_event("scales", "show", 0.15)
        # The scale remains planted while its balance beam rocks around the mast.
        steps = [s for s in steps if not (
            s.get("actor") and s.get("target") == scale_id
            and s.get("action") in {"pick_up", "lift", "carry", "drop"}
        )]
        steps = [s for s in steps if not (
            s.get("actor") and s.get("action") == "walk"
        )]
        actor_event("walk", 0.55, scale_id, 0.30)
        actor_event("reach", 1.55, scale_id)
        prop_event("scales", "shake", 2.30)
        if "goal" in selected_types:
            goal_id = next(p["id"] for p in selected if p["type"] == "goal")
            steps = [s for s in steps if not (
                s.get("actor") and s.get("target") == goal_id and s.get("action") == "reach"
            )]
            actor_event("point", 3.05, goal_id)
            actor_event("celebrate", 3.90, goal_id)

    if "bubble" in selected_types:
        bubble = next(p for p in selected if p["type"] == "bubble")
        bubble.setdefault("text", _bubble_excerpt(beat_text))
        prop_event("bubble", "show", 0.8)
        actor_event("raise_hand", 0.35)

    if "goal" in selected_types:
        goal_id = next(p["id"] for p in selected if p["type"] == "goal")
        prop_event("goal", "show", 0.15)
        if "boulder" not in selected_types and "scales" not in selected_types:
            if "dumbbell" in selected_types or "barbell" in selected_types:
                actor_event("reach", 3.65, goal_id)
                actor_event("celebrate", 4.10, goal_id)
            else:
                actor_event("walk", 0.55, goal_id, 0.40)
                actor_event("reach", 1.65, goal_id)
                actor_event("celebrate", 2.75, goal_id)

    if len(steps) > 8:
        filler = {"stand", "idle", "nod", "shake", "shrug", "think", "slump"}
        kept = [step for step in steps if not (step.get("actor") and step.get("action") in filler)]
        steps = kept[:8]
    steps.sort(key=lambda item: float(item.get("t", 0)))
    return actors, selected, steps

def coerce_plan(raw: dict | None, beat_text: str, previous: list[dict] | None = None,
                enforce_semantics: bool = True) -> dict | None:
    """Keep only the vocabulary the renderer knows; drop everything else."""
    if not isinstance(raw, dict):
        return None

    # Literal seating language is not an open-ended metaphor. Force the real
    # renderer primitive and its complete causal sequence even if the model
    # repeatedly substitutes a door/stairs or leaves out the seated result.
    seating_beat = bool(re.search(
        r"\bchair\b|\bsit(?:ting)?\s+down\b|\b(?:take|have)\s+(?:a\s+)?seat\b",
        beat_text.lower(),
    ))
    if seating_beat:
        raw = dict(raw)
        source_props = raw.get("props") if isinstance(raw.get("props"), list) else []
        chair_x = 0.68
        for candidate in source_props:
            if isinstance(candidate, dict) and candidate.get("x") is not None:
                chair_x = _clamp(candidate.get("x"), 0.58, 0.82, 0.68)
                break
        source_actors = raw.get("actors") if isinstance(raw.get("actors"), list) else []
        actor_id = str(
            next((actor.get("id") for actor in source_actors if isinstance(actor, dict)
                  and actor.get("id")), "you")
        )[:12]
        actor_x = 0.30
        for candidate in source_actors:
            if isinstance(candidate, dict) and str(candidate.get("id") or "") == actor_id:
                actor_x = _clamp(candidate.get("x"), 0.12, 0.50, 0.30)
                break
        approach_x = _clamp(chair_x - 0.18, 0.38, 0.58, 0.50)
        raw["actors"] = [{"id": actor_id, "x": actor_x}]
        raw["props"] = [{"id": "chair", "type": "chair", "x": chair_x}]
        raw["steps"] = [
            {"t": 0.20, "actor": actor_id, "action": "walk", "x": approach_x},
            {"t": 1.05, "actor": actor_id, "action": "reach", "target": "chair"},
            {"t": 1.90, "actor": actor_id, "action": "pull", "target": "chair"},
            {"t": 2.90, "actor": actor_id, "action": "sit", "target": "chair"},
        ]
    actors = []
    for index, actor in enumerate((raw.get("actors") or [])[:2]):
        if not isinstance(actor, dict):
            continue
        actors.append({"id": str(actor.get("id") or f"a{index}")[:12],
                       "x": _clamp(actor.get("x"), 0.12, 0.88, 0.35 + index * 0.2)})
    if not actors:
        return None
    ids = {actor["id"] for actor in actors}

    props, prop_ids, prop_types = [], set(), set()
    # Keep a few model candidates until transcript grounding selects the two
    # relevant props; truncating here can discard the actual object of an action.
    for index, prop in enumerate((raw.get("props") or [])[:6]):
        if not isinstance(prop, dict):
            continue
        kind = str(prop.get("type") or "").lower()
        if kind not in PROP_TYPES:
            continue
        pid = str(prop.get("id") or kind)[:12]
        entry = {"id": pid, "type": kind, "x": _clamp(prop.get("x"), 0.12, 0.88, 0.74)}
        if kind == "boulder":
            if prop.get("y") is not None:
                entry["y"] = _clamp(prop.get("y"), 620, 1250, 870)
            if prop.get("scale") is not None:
                entry["scale"] = _clamp(prop.get("scale"), 0.35, 1.25, 0.62)
        if kind == "bubble":
            text = str(prop.get("text") or "").strip()[:44]
            if not text or not _verbatim(beat_text, text):
                text = " ".join(w for w in _words(beat_text) if w.lower() not in PROFANITY)[:44]
            if not text:
                continue
            entry["text"] = text
        props.append(entry)
        prop_ids.add(pid)
        prop_types.add(kind)

    steps = []
    for step in (raw.get("steps") or [])[:6]:
        if not isinstance(step, dict):
            continue
        action = str(step.get("action") or "").lower()
        t = _clamp(step.get("t"), 0.0, 30.0, 0.0)
        if step.get("actor") in ids and action in ACTOR_ACTIONS:
            entry = {"t": t, "actor": step["actor"], "action": action}
            if step.get("x") is not None:
                entry["x"] = _clamp(step.get("x"), 0.05, 0.95, 0.5)
            if step.get("target") in prop_ids:
                entry["target"] = str(step["target"])
            if action == "jump" and step.get("height") is not None:
                entry["height"] = _clamp(step.get("height"), 64, 170, 112)
            steps.append(entry)
        elif step.get("prop") in prop_ids and action in PROP_ACTIONS:
            entry = {"t": t, "prop": step["prop"], "action": action}
            if step.get("count") is not None:
                entry["count"] = int(_clamp(step.get("count"), 1, 4, 3))
            steps.append(entry)
    if not steps:
        return None
    steps.sort(key=lambda item: item["t"])

    if enforce_semantics:
        # Repair semantically wrong prop choices from the model. In particular,
        # "friends are saying" is dialogue, not a phone scene; "getting out" is
        # a doorway scene. Keep only the one strongest prop for a readable shot.
        lower_text = beat_text.lower()
        explicit_phone = bool(re.search(r"\b(phone|text|texting|sms|dm|messages?)\b", lower_text))
        door_theme = bool(re.search(
            r"\b(stay(?:ing)? in|want(?:ing)? to get out|get out|leave|leaving|out of it)\b",
            lower_text,
        ))
        dialogue_theme = bool(re.search(r"\b(friends?|saying|said|asked|told|telling)\b", lower_text))
        preferred_type = "door" if door_theme else ("phone" if explicit_phone else ("bubble" if dialogue_theme else None))
        generic_prop_types = {"door", "phone", "bubble", "arrow"}
        if props and preferred_type:
            preferred_prop = next((prop for prop in props if prop["type"] == preferred_type), None)
            if preferred_prop is None:
                preferred_prop = next((prop for prop in props if prop["type"] in generic_prop_types), None)
            if preferred_prop is not None:
                preferred_prop["type"] = preferred_type
        elif props and props[0]["type"] == "phone" and not explicit_phone:
            props[0]["type"] = "bubble"
            preferred_type = "bubble"
        for bubble_prop in props:
            if bubble_prop["type"] == "bubble":
                existing_text = bubble_prop.get("text", "")
                if not existing_text or not _verbatim(beat_text, existing_text) or preferred_type == "bubble":
                    bubble_prop["text"] = _bubble_excerpt(beat_text)
        if props:
            active_prop = props[0]
            active_id = active_prop["id"]
            active_type = active_prop["type"]
            for step in steps:
                if step.get("prop") != active_id:
                    continue
                action = step.get("action")
                if active_type == "bubble" and action in {"message", "open", "close"}:
                    step["action"] = "show"
                elif active_type == "door" and action in {"message", "show", "hide"}:
                    step["action"] = "open"
                elif active_type == "phone" and action in {"show", "open", "close"}:
                    step["action"] = "message"
    
        # A point at the actor's own x is not a direction. Redirect it to the
        # strongest available visual target, or to clear space away from the body.
        actor_by_id = {actor["id"]: actor for actor in actors}
        for step in steps:
            action = step.get("action")
            actor = actor_by_id.get(step.get("actor"))
            if not actor:
                continue
            if action == "point":
                target = step.get("x")
                if target is None or abs(float(target) - actor["x"]) < 0.12:
                    visible_targets = [p for p in props if abs(p["x"] - actor["x"]) >= 0.18]
                    if visible_targets:
                        target = max(visible_targets, key=lambda p: abs(p["x"] - actor["x"]))["x"]
                    else:
                        target = actor["x"] + (0.30 if actor["x"] <= 0.62 else -0.30)
                    step["x"] = _clamp(target, 0.08, 0.92, 0.72)
            elif action == "look" and step.get("x") is None:
                visible_targets = [p for p in props if abs(p["x"] - actor["x"]) >= 0.12]
                if visible_targets:
                    step["x"] = max(visible_targets, key=lambda p: abs(p["x"] - actor["x"]))["x"]
    
        # Keep emotionally loud gestures rare. If a shrug is not grounded in the
        # line, or appeared in one of the last three shots, make the actor think
        # or look at the prop instead of replaying the same wide-arm silhouette.
        recent_actions = {
            step.get("action")
            for prior in (previous or [])[-3:]
            for step in prior.get("steps", [])
            if step.get("actor") and step.get("action")
        }
        uncertainty = bool(re.search(
            r"\b(doubt|uncertain|uncertainty|confus(?:ed|ion)|not sure|don't know|do not know|what causes|why am i|why are you)\b",
            beat_text.lower(),
        ))
        visual_attention = bool(re.search(
            r"\b(can't see|cannot see|see|notice|look|looking|watch|watching|message|messages|phone|friends?)\b",
            beat_text.lower(),
        ))
        for step in steps:
            if step.get("action") == "shrug" and (not uncertainty or "shrug" in recent_actions):
                if uncertainty:
                    step["action"] = "think"
                elif visual_attention and props:
                    step["action"] = "look"
                    actor = actor_by_id.get(step.get("actor"))
                    if actor:
                        target = max(props, key=lambda p: abs(p["x"] - actor["x"]))
                        step["x"] = target["x"]
                else:
                    step["action"] = "nod"
    
        # Do not spend the opening of a beat in a dead neutral pose when the
        # character has a prop and a meaningful action later. Turn that setup into
        # an intentional look, then vary a repeated look later in the same beat.
        actor_steps = [step for step in steps if step.get("actor")]
        has_later_action = any(step.get("action") not in {"stand", "idle"} for step in actor_steps[1:])
        if actor_steps and actor_steps[0].get("action") in {"stand", "idle"} and has_later_action:
            first = actor_steps[0]
            if props:
                first["action"] = "look"
                actor = actor_by_id.get(first.get("actor"))
                if actor:
                    first["x"] = max(props, key=lambda p: abs(p["x"] - actor["x"]))["x"]
            else:
                first["action"] = "think" if uncertainty else "nod"
    
        seen_expressive = set()
        for step in steps:
            if not step.get("actor"):
                continue
            action = step.get("action")
            if action in {"look", "think", "nod", "shrug"} and action in seen_expressive:
                if action in {"look", "shrug"}:
                    step["action"] = "nod"
                elif action == "nod":
                    step["action"] = "think" if uncertainty else ("look" if props else "turn")
                else:
                    step["action"] = "look" if props else "nod"
            seen_expressive.add(step.get("action"))
    
    
    if steps[0]["t"] > 1.2:
        steps[0]["t"] = 0.2
    if not any(step.get("action") in MOVES for step in steps) and not any(step.get("prop") for step in steps):
        return None

    labels = []
    for label in (raw.get("labels") or [])[:1]:
        text = str((label or {}).get("text") or "").strip() if isinstance(label, dict) else ""
        if text and _verbatim(beat_text, text):
            labels.append({"text": text, "x": _clamp((label or {}).get("x"), 0.2, 0.8, 0.5), "y": 560})

    if enforce_semantics:
        actors, props, steps = _enforce_spoken_actions(beat_text, actors, props, steps)

    # Enforce renderer-level interaction contracts even for fully LLM-authored
    # plans. Semantic normalization can be disabled, but unsupported contacts
    # must never reach the animation timeline (e.g. pushing away a speech bubble).
    prop_by_id = {prop["id"]: prop for prop in props}
    target_actions = {
        "door": {"look", "point", "walk", "run", "push", "pull", "enter", "exit"},
        "phone": {"look", "point", "reach", "walk", "turn", "think"},
        "bubble": {"look", "point", "think", "nod", "walk", "turn", "raise_hand"},
        "arrow": {"look", "point", "walk", "turn", "think"},
        "dumbbell": {"look", "point", "walk", "run", "reach", "pick_up", "lift", "carry", "drop", "give", "receive"},
        "barbell": {"look", "point", "walk", "run", "reach", "pick_up", "lift", "carry", "drop", "give", "receive"},
        "goal": {"look", "point", "reach", "climb", "celebrate", "walk", "run", "enter", "exit"},
        "boulder": {"look", "point", "push", "pull", "push_away", "shield", "walk", "run", "climb"},
        "crowd": {"look", "point", "shield", "overwhelm", "cover_ears", "push_away", "walk", "run", "turn"},
        "volume": {"look", "point", "reach", "turn", "cover_ears", "walk"},
        "gift": {"look", "point", "reach", "pick_up", "carry", "give", "receive", "drop"},
        "scales": {"look", "point", "reach", "carry", "push", "pull", "walk"},
        "stairs": {"look", "point", "walk", "run", "climb", "reach"},
        "chair": {"look", "point", "walk", "reach", "pull", "push", "sit"},
    }
    compatible_steps = []
    for step in steps:
        target_id = step.get("target")
        if target_id:
            target = prop_by_id.get(target_id)
            if not target or step.get("action") not in target_actions.get(target["type"], set()):
                continue
        if step.get("actor") and step.get("action") == "push_away":
            if not (step.get("target") and prop_by_id.get(step["target"], {}).get("type") in {"crowd", "boulder"}):
                continue
        compatible_steps.append(step)
    # A boulder is a planted obstacle, not a free-floating handheld prop.
    # Its only prop-level actions are visibility/state changes; physical effort
    # must be authored by the actor pushing it.
    compatible_steps = [
        step for step in compatible_steps
        if not (
            step.get("prop")
            and prop_by_id.get(step["prop"], {}).get("type") == "boulder"
            and step.get("action") not in {"show", "hide", "shake"}
        )
    ]
    steps = compatible_steps

    # Keep "hard thing / effort" choreography causal even when a visual-QA
    # repair proposes an unsupported actor lift or detached prop lift. Rebuild
    # this semantic beat with the existing planted-foot boulder-push sequence.
    lower_text = beat_text.lower()
    hard_effort = bool(re.search(
        r"\b(hard thing|efforts?|obstacles?|challenges?|difficult(?:y)?)\b",
        lower_text,
    ))
    workout_theme = bool(re.search(r"\b(workout|work out|gym|exercise|training|weights?)\b", lower_text))
    tradeoff_theme = bool(re.search(r"\b(trade.?offs?|sacrific(?:e|es)|balance)\b", lower_text))
    boulder = next((prop for prop in props if prop.get("type") == "boulder"), None)
    if hard_effort and not workout_theme and not tradeoff_theme and boulder:
        actors, props, steps = _enforce_spoken_actions(beat_text, actors, props, steps)

    # Speech bubbles are born hidden in the SVG. Make their visibility and
    # character response explicit, including on the LLM-authored path.
    for prop in props:
        if prop.get("type") != "bubble":
            continue
        if not any(step.get("prop") == prop["id"] and step.get("action") == "show" for step in steps):
            steps.append({"t": 0.15, "prop": prop["id"], "action": "show"})
        if not any(step.get("actor") and step.get("action") in {"raise_hand", "point", "look"}
                   and step.get("target") in {None, prop["id"]} for step in steps):
            steps.append({"t": 0.55, "actor": actors[0]["id"], "action": "raise_hand"})
    steps.sort(key=lambda item: float(item.get("t", 0)))

    headline = headline_for(beat_text, raw.get("headline"))
    if not headline:
        return None
    plan = {"headline": headline, "actors": actors, "props": props, "steps": steps, "labels": labels}
    if previous:
        plan = _advance_from_previous(plan, previous[-1])
    return plan


def _advance_from_previous(plan: dict, previous: dict) -> dict:
    """Start where the last shot ended instead of resetting the world."""
    if not previous or not previous.get("props") or not plan.get("props"):
        return plan
    prev_prop = previous["props"][0]
    prop = plan["props"][0]
    if prev_prop.get("type") != prop.get("type"):
        return plan
    last_state = None
    for step in previous.get("steps", []):
        if step.get("prop") == prev_prop.get("id") and step.get("action") in {"open", "close", "show", "hide"}:
            last_state = step["action"]
    if last_state in {"open", "close", "show", "hide"}:
        t = plan["steps"][0]["t"]
        plan["steps"].insert(0, {"t": max(0.0, t - 0.05), "prop": prop["id"], "action": last_state})
    return plan


def fallback_plan(beat_text: str, previous: list[dict] | None = None) -> dict:
    """A literal plan built from the words, used when the model returns nothing usable."""
    lower = beat_text.lower()
    if re.search(r"\b(turn down|volume|loud|noise|sound)\b", lower):
        props = [{"id": "volume", "type": "volume", "x": 0.58}]
        if re.search(r"\b(people|friends|everyone|everybody)\b", lower):
            props.append({"id": "crowd", "type": "crowd", "x": 0.82})
            steps = [
                {"t": 0.2, "prop": "crowd", "action": "show"},
                {"t": 0.7, "actor": "you", "action": "cover_ears", "target": "crowd"},
                {"t": 1.7, "actor": "you", "action": "walk", "x": 0.43},
                {"t": 2.3, "actor": "you", "action": "reach", "target": "volume"},
                {"t": 3.1, "prop": "volume", "action": "turn_down"},
            ]
        else:
            steps = [
                {"t": 0.2, "actor": "you", "action": "walk", "x": 0.45},
                {"t": 1.0, "actor": "you", "action": "reach", "target": "volume"},
                {"t": 1.9, "actor": "you", "action": "turn", "target": "volume"},
                {"t": 2.5, "prop": "volume", "action": "turn_down"},
            ]
    elif re.search(r"\b(gift|give everybody|give everyone|give them)\b", lower):
        props = [{"id": "gift", "type": "gift", "x": 0.72}]
        steps = [
            {"t": 0.2, "actor": "you", "action": "walk", "x": 0.49},
            {"t": 1.1, "actor": "you", "action": "pick_up", "target": "gift"},
            {"t": 2.1, "actor": "you", "action": "give", "target": "gift", "x": 0.86},
            {"t": 3.0, "prop": "gift", "action": "show"},
        ]
    elif re.search(r"\bchair\b|\bsit(?:ting)?\s+down\b|\b(?:take|have)\s+(?:a\s+)?seat\b", lower):
        props = [{"id": "chair", "type": "chair", "x": 0.68}]
        steps = [
            {"t": 0.2, "actor": "you", "action": "walk", "x": 0.50},
            {"t": 1.05, "actor": "you", "action": "reach", "target": "chair"},
            {"t": 1.9, "actor": "you", "action": "pull", "target": "chair"},
            {"t": 2.9, "actor": "you", "action": "sit", "target": "chair"},
        ]
    elif re.search(r"\b(people|friends|everyone|everybody|outside opinions|judg(?:e|es|ing|ment))\b", lower) and not re.search(r"\b(stay(?:ing)? in|get out|leave|leaving|inside)\b", lower):
        props = [{"id": "crowd", "type": "crowd", "x": 0.78}]
        if re.search(r"\b(diminish\w*|undermin\w*|weaken\w*|multipli\w*|increas\w*|amplif\w*)\b", lower):
            steps = [
                {"t": 0.2, "prop": "crowd", "action": "show"},
                {"t": 0.9, "prop": "crowd", "action": "press"},
                {"t": 1.2, "actor": "you", "action": "overwhelm", "target": "crowd"},
            ]
        else:
            steps = [
                {"t": 0.2, "prop": "crowd", "action": "show"},
                {"t": 0.7, "actor": "you", "action": "look", "target": "crowd"},
                {"t": 1.7, "actor": "you", "action": "shield", "target": "crowd"},
                {"t": 2.7, "actor": "you", "action": "push_away", "target": "crowd", "x": 0.56},
            ]
    elif re.search(r"\b(workout|work out|gym|exercise|training|dumbbell|barbell|weight lifting)\b", lower):
        props = [{"id": "weight", "type": "dumbbell", "x": 0.75}]
        if re.search(r"\b(miss|skip|missed)\b", lower):
            steps = [
                {"t": 0.2, "actor": "you", "action": "look", "target": "weight"},
                {"t": 1.1, "actor": "you", "action": "turn", "x": 0.22},
                {"t": 2.0, "actor": "you", "action": "walk", "x": 0.16},
            ]
        else:
            steps = [
                {"t": 0.2, "actor": "you", "action": "walk", "x": 0.52},
                {"t": 1.1, "actor": "you", "action": "pick_up", "target": "weight"},
                {"t": 2.0, "actor": "you", "action": "lift", "target": "weight"},
            ]
    elif re.search(r"\b(want|wants|wanted|goal|achieve|achieving|pursue|pursuing)\b", lower):
        props = [{"id": "goal", "type": "goal", "x": 0.78}]
        steps = [
            {"t": 0.2, "actor": "you", "action": "walk", "x": 0.55},
            {"t": 1.3, "actor": "you", "action": "reach", "target": "goal"},
            {"t": 2.5, "actor": "you", "action": "celebrate", "target": "goal"},
        ]
    elif re.search(r"\b(efforts?|sacrific(?:e|es)|trade.?offs?|hard thing|challenges?|obstacles?|difficult(?:y)?)\b", lower):
        props = [{"id": "boulder", "type": "boulder", "x": 0.59},
                 {"id": "goal", "type": "goal", "x": 0.85}]
        steps = [
            {"t": 0.2, "actor": "you", "action": "walk", "x": 0.43},
            {"t": 1.0, "actor": "you", "action": "push", "target": "boulder", "x": 0.66},
        ]
        if re.search(r"\b(climb(?:ing|ed)?|stairs?)\b", lower):
            steps.append({"t": 2.4, "actor": "you", "action": "climb", "target": "goal", "x": 0.78})
        else:
            steps.append({"t": 2.4, "actor": "you", "action": "point", "target": "goal", "x": 0.78})
    elif re.search(r"\b(doubt|uncertain|not sure|hesitat)\b", lower):
        props = [{"id": "pressure", "type": "boulder", "x": 0.58}]
        steps = [
            {"t": 0.2, "actor": "you", "action": "look", "target": "pressure"},
            {"t": 1.0, "actor": "you", "action": "shield", "target": "pressure"},
            {"t": 2.0, "actor": "you", "action": "push", "target": "pressure", "x": 0.72},
        ]
    elif re.search(r"\b(jump(?:ing)?|leap(?:ing)?)\b", lower):
        props = []
        steps = [{"t": 0.2, "actor": "you", "action": "jump"}]
    elif re.search(r"\b(door|room|stay(ing)? in|leave|leaving|get out|out of it|gym)\b", lower):
        props = [{"id": "door", "type": "door", "x": 0.76}]
        steps = [
            {"t": 0.2, "actor": "you", "action": "walk", "x": 0.54},
            {"t": 1.0, "prop": "door", "action": "open"},
            {"t": 1.6, "actor": "you", "action": "point", "x": 0.76},
            {"t": 2.3, "prop": "door", "action": "close"},
        ]
    elif re.search(r"\b(phone|text|texting|sms|dm|messages?)\b", lower):
        props = [{"id": "phone", "type": "phone", "x": 0.7}]
        steps = [
            {"t": 0.2, "actor": "you", "action": "walk", "x": 0.44},
            {"t": 0.9, "prop": "phone", "action": "message", "count": 3},
            {"t": 2.0, "actor": "you", "action": "look", "x": 0.7},
        ]
    else:
        props = [{"id": "bubble", "type": "bubble", "x": 0.66}]
        props[0]["text"] = _bubble_excerpt(beat_text)
        steps = [
            {"t": 0.2, "actor": "you", "action": "walk", "x": 0.46},
            {"t": 1.0, "prop": "bubble", "action": "show"},
            {"t": 2.0, "actor": "you", "action": "look", "x": 0.66},
        ]
    actors = [{"id": "you", "x": 0.3}]
    plan = {"headline": headline_for(beat_text), "actors": actors, "props": props, "steps": steps, "labels": []}
    return _advance_from_previous(plan, previous[-1]) if previous else plan


def _has_story_action(plan: dict) -> bool:
    """Reject valid-looking plans that only gesture instead of illustrating the words."""
    actor_steps = [step for step in plan.get("steps", []) if step.get("actor")]
    prop_steps = [step for step in plan.get("steps", []) if step.get("prop")]
    has_actor_event = any(step.get("action") in STORY_ACTIONS for step in actor_steps)
    has_interaction = any(step.get("action") in {"open", "close", "message", "lift", "drop",
                                                  "turn_down", "turn_up", "shake"}
                          for step in prop_steps)
    semantic_props = any(prop.get("type") in {"dumbbell", "barbell", "goal", "boulder",
                                               "crowd", "volume", "gift", "scales", "stairs"}
                         for prop in plan.get("props", []))
    # A meaningful physical actor verb is sufficient; a semantic prop is also
    # sufficient when the actor approaches, looks at, points to or reaches it.
    actor_interacts = any(step.get("action") in {"run", "reach", "pick_up", "lift",
                                                  "carry", "give", "receive", "push", "pull",
                                                  "push_away", "cover_ears", "shield", "climb",
                                                  "jump", "exit", "enter"}
                          for step in actor_steps)
    purposeful_walk = semantic_props and any(
        step.get("action") == "walk" and step.get("x") is not None
        for step in actor_steps
    )
    return bool(has_actor_event or (semantic_props and actor_interacts) or
                purposeful_walk or has_interaction)


def _plan_model_order() -> list[str]:
    fallback = os.environ.get(
        "GEN_SCENES_FALLBACK_MODEL",
        "nvidia/nemotron-3-nano-omni-30b-a3b-reasoning",
    ).strip()
    return list(dict.fromkeys(model for model in (gc.MODEL.strip(), fallback) if model))


def _call_plan_model(messages: list[dict], max_tokens: int, model: str,
                     is_primary: bool) -> str:
    attempts_env = "GEN_SCENES_MODEL_RETRIES" if is_primary else "GEN_SCENES_FALLBACK_RETRIES"
    default_attempts = "2" if is_primary else "1"
    attempts = max(1, min(3, int(os.environ.get(attempts_env, default_attempts))))
    last_error: Exception | None = None
    for attempt in range(attempts):
        try:
            if is_primary:
                content, _ = gc._post(messages, max_tokens)
            else:
                content, _ = gc._post_for_model(messages, max_tokens, model)
            if not content:
                raise ValueError("empty choreography response")
            return content
        except Exception as exc:
            if isinstance(exc, urllib.error.HTTPError) and exc.code in {401, 403}:
                raise
            last_error = exc
            print(
                f"2D choreography: {model} failed "
                f"({type(exc).__name__}: {exc}); attempt {attempt + 1}/{attempts}",
                file=sys.stderr, flush=True,
            )
            if attempt + 1 < attempts:
                time.sleep(min(2 ** attempt, 4))
    raise RuntimeError(f"{model} could not author choreography: {last_error}") from last_error


def plan_beat(beat: dict, context: str = "", previous: list[dict] | None = None) -> tuple[dict, bool]:
    if not (gc.LLM_ENABLED and gc.KEY):
        print("2D choreography: NVIDIA credentials/config missing; using rules fallback",
              file=sys.stderr, flush=True)
        return fallback_plan(beat["text"], previous), False
    prior = "\n".join(
        f"BEAT {i + 1}: {p.get('headline', '').replace(chr(10), ' ')}; props={[x['type'] for x in p.get('props', [])]}; "
        f"last={p.get('steps', [{}])[-1]}"
        for i, p in enumerate(previous or [])
    )
    messages = [
        {"role": "system", "content": SYSTEM},
        {"role": "user", "content": (
            f"BEAT TEXT: {beat['text']!r}\n"
            f"DURATION: {round(float(beat['end']) - float(beat['start']), 2)}s\n"
            f"FULL SHORT (context): {context!r}\n"
            + (f"PREVIOUS SHOTS (do not repeat their action, keep the same world):\n{prior}\n" if prior else "")
            + "Return the JSON choreography for this beat only.")},
    ]
    models = _plan_model_order()
    for model_index, model in enumerate(models):
        is_primary = model_index == 0
        try:
            content = _call_plan_model(messages, 1000, model, is_primary)
        except Exception as exc:
            print(f"2D choreography: {model} unavailable for beat {beat['text'][:72]!r}: {exc}",
                  file=sys.stderr, flush=True)
            continue
        plan = coerce_plan(_json_object(content or ""), beat["text"], previous,
                           enforce_semantics=False)
        if plan:
            plan = plan_validator.resolve_single_prop_targets(plan)
        findings = plan_validator.validate_plan(
            plan, beat["text"], float(beat["end"]) - float(beat["start"])
        ) if plan else ["model did not produce a usable scene plan"]
        if plan and _has_story_action(plan) and not findings:
            print(f"2D choreography: authored and validated beat with {model}",
                  file=sys.stderr, flush=True)
            return plan, True

        repair_instruction = (
            "REPAIR REQUIRED: the last plan failed generic scene-plan validation. "
            "Return a complete corrected scene plan, not a different renderer implementation. "
            "Keep actor and prop IDs consistent, use supported actions, give physical interactions "
            "an unambiguous target, keep step times inside the beat, and use only words from the "
            "spoken beat in the headline. Ensure one concrete story action is present. "
            "Validation findings: " + "; ".join(findings) + ". Return corrected JSON only."
        )
        repair_messages = messages + [
            {"role": "assistant", "content": content or ""},
            {"role": "user", "content": repair_instruction},
        ]
        try:
            repaired = _call_plan_model(repair_messages, 1200, model, is_primary)
        except Exception as exc:
            print(f"2D choreography: {model} structural repair failed for beat "
                  f"{beat['text'][:72]!r}: {exc}", file=sys.stderr, flush=True)
            continue
        repaired_plan = coerce_plan(_json_object(repaired or ""), beat["text"], previous,
                                    enforce_semantics=False)
        if repaired_plan:
            repaired_plan = plan_validator.resolve_single_prop_targets(repaired_plan)
        repaired_findings = plan_validator.validate_plan(
            repaired_plan, beat["text"], float(beat["end"]) - float(beat["start"])
        ) if repaired_plan else ["repair did not produce a usable scene plan"]
        if repaired_plan and _has_story_action(repaired_plan) and not repaired_findings:
            print(f"2D choreography: repaired and validated beat with {model}",
                  file=sys.stderr, flush=True)
            return repaired_plan, True
        print(f"2D choreography: {model} returned no validated plan for "
              f"{beat['text'][:72]!r}; findings={repaired_findings}",
              file=sys.stderr, flush=True)

    print(f"2D choreography: no model produced a structurally valid story action for "
          f"beat {beat['text'][:72]!r}; using rules fallback (short will be rejected)",
          file=sys.stderr, flush=True)
    return fallback_plan(beat["text"], previous), False


def scene_spec(beat: dict, plan: dict, bg: str, accent: str) -> dict:
    return {
        "duration": round(float(beat["end"]) - float(beat["start"]), 3),
        "actorRig": "third-party",
        "accent": accent,
        "ink": "#f4ead8",
        "headline": plan.get("headline", ""),
        "plan": plan,
    }


def generate_scenes(beats: list[dict], use_llm: bool = True, context: str = "") -> tuple[list[dict], str]:
    plans, authored_flags = [], []
    for beat in beats:
        if use_llm:
            plan, authored = plan_beat(beat, context, plans)
        else:
            plan, authored = fallback_plan(beat["text"], plans), False
        plans.append(plan)
        authored_flags.append(bool(authored))
    if authored_flags and all(authored_flags):
        planner = "2d"
    elif any(authored_flags):
        planner = "2d-partial"
    else:
        planner = "2d-rules"
    return plans, planner
