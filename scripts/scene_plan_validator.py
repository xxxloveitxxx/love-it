"""Generic, topic-independent validation for generated 2D choreography."""
from __future__ import annotations
import math
import re

ACTOR_ACTIONS = {
    "stand", "walk", "run", "point", "push", "pull", "push_away", "shrug", "nod", "shake",
    "slump", "raise_hand", "turn", "idle", "enter", "exit", "look", "think", "jump",
    "reach", "pick_up", "lift", "carry", "drop", "climb", "give", "receive",
    "cover_ears", "shield", "overwhelm", "celebrate", "kneel", "sit",
}
PROP_ACTIONS = {"open", "close", "message", "show", "hide", "lift", "drop", "turn_down", "turn_up", "shake", "press"}
TARGETED_ACTIONS = {"push", "pull", "push_away", "reach", "pick_up", "lift", "carry", "give", "receive", "climb"}


def _words(text: str) -> list[str]:
    return re.findall(r"[a-z0-9']+", str(text or "").lower())


def validate_plan(plan: dict, beat_text: str, duration: float) -> list[str]:
    """Catch invalid references and impossible timelines before renderer debugging."""
    if not isinstance(plan, dict):
        return ["plan is not an object"]
    errors: list[str] = []
    actors = plan.get("actors") if isinstance(plan.get("actors"), list) else []
    props = plan.get("props") if isinstance(plan.get("props"), list) else []
    steps = plan.get("steps") if isinstance(plan.get("steps"), list) else []
    actor_ids = [str(a.get("id") or "") for a in actors if isinstance(a, dict)]
    prop_ids = [str(p.get("id") or "") for p in props if isinstance(p, dict)]
    if not actor_ids:
        errors.append("plan has no actor")
    if len(actor_ids) != len(set(actor_ids)):
        errors.append("actor IDs are not unique")
    if len(prop_ids) != len(set(prop_ids)):
        errors.append("prop IDs are not unique")
    if not steps:
        errors.append("plan has no timed actions")
    spoken = set(_words(beat_text))
    if set(_words(plan.get("headline", ""))) - spoken:
        errors.append("headline contains words not present in the spoken beat")
    last_t = -math.inf
    for index, step in enumerate(steps):
        if not isinstance(step, dict):
            errors.append(f"step {index} is not an object")
            continue
        try:
            t = float(step.get("t", 0))
        except (TypeError, ValueError):
            errors.append(f"step {index} has a nonnumeric time")
            continue
        if not math.isfinite(t) or t < 0 or t > max(0.1, float(duration)):
            errors.append(f"step {index} time is outside the beat")
        if t < last_t:
            errors.append("steps are not chronologically ordered")
        last_t = t
        action = str(step.get("action") or "").lower()
        actor_id = str(step.get("actor") or "")
        prop_id = str(step.get("prop") or "")
        target_id = str(step.get("target") or "")
        if actor_id:
            if actor_id not in actor_ids:
                errors.append(f"step {index} references unknown actor {actor_id!r}")
            if action not in ACTOR_ACTIONS:
                errors.append(f"step {index} uses unsupported actor action {action!r}")
            if target_id and target_id not in prop_ids:
                errors.append(f"step {index} targets unknown prop {target_id!r}")
            if action in TARGETED_ACTIONS and not target_id and len(prop_ids) != 1:
                errors.append(f"step {index} action {action!r} has no unambiguous target")
        elif prop_id:
            if prop_id not in prop_ids:
                errors.append(f"step {index} references unknown prop {prop_id!r}")
            if action not in PROP_ACTIONS:
                errors.append(f"step {index} uses unsupported prop action {action!r}")
        else:
            errors.append(f"step {index} has neither actor nor prop")
    return list(dict.fromkeys(errors))


def resolve_single_prop_targets(plan: dict) -> dict:
    """Resolve omitted interaction targets only when the scene has one possible prop."""
    result = dict(plan)
    props = result.get("props") if isinstance(result.get("props"), list) else []
    steps = result.get("steps") if isinstance(result.get("steps"), list) else []
    if len(props) == 1 and isinstance(props[0], dict):
        target_id = str(props[0].get("id") or "")
        normalized = []
        for item in steps:
            step = dict(item) if isinstance(item, dict) else item
            if isinstance(step, dict) and step.get("actor") and step.get("action") in TARGETED_ACTIONS and not step.get("target"):
                step["target"] = target_id
            normalized.append(step)
        result["steps"] = normalized
    return result
