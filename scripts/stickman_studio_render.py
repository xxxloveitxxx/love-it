#!/usr/bin/env python3
"""Render the MIT-licensed Stickman Studio rig as an alpha video layer."""
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

WIDTH, HEIGHT, FPS, GROUND = 1080, 1920, 30, 1250
FIGURE_SCALE = 5.0
INK = "#111111"
ENGINE_ROOT = Path(__file__).resolve().parents[1] / "animation" / "stickman-studio" / "src"

POSES = {
    "stand": ("STAND_BREATHE", "HAPPY"),
    "idle": ("STAND_BREATHE", "HAPPY"),
    "walk": ("WALK_RIGHT", "HAPPY"),
    "point": ("POINT_RIGHT", "CONFIDENT"),
    "push": ("PUSH", None),
    "pull": ("PULL", None),
    "shrug": ("SHRUG", "CONFUSED"),
    "nod": ("THINK", "HAPPY"),
    "shake": ("CONFUSED", "CONFUSED"),
    "slump": ("DISAPPOINTED", "SAD"),
    "raise_hand": ("WAVE", "HAPPY"),
    "turn": ("STAND", "HAPPY"),
    "enter": ("WAVE", "HAPPY"),
    "exit": ("WALK_RIGHT", "HAPPY"),
}


def _clamp(value, low, high):
    return max(low, min(high, value))


def _number(value, fallback):
    try:
        return float(value)
    except (TypeError, ValueError):
        return fallback


def _px(fraction):
    return _clamp(_number(fraction, 0.5), 0.12, 0.88) * WIDTH


def schedule_steps(plan, duration):
    """Mirror scene2d.html's timing so the character and SVG props stay in sync."""
    steps = plan.get("steps") or []
    end = max(0.6, duration - 0.15)
    result = []
    for index, step in enumerate(steps):
        at = _clamp(_number(step.get("t"), 0.2 + index * 0.6), 0, max(0, duration - 0.35))
        next_at = _number(steps[index + 1].get("t"), at + 0.8) if index + 1 < len(steps) else end
        span = _clamp((next_at - at) * 0.8, 0.35, 1.15)
        result.append((step, at, span))
    return result


def character_state(actor, schedule, now, props=()):
    actor_id = str(actor.get("id") or "you")
    x = _px(actor.get("x"))
    walk_origin = x
    facing = "left" if actor.get("flip") else "right"
    pose, emotion, pose_time, progress = "STAND_BREATHE", "HAPPY", now, 1.0
    opacity = 1.0
    for step, at, span in schedule:
        if step.get("actor") != actor_id or at > now:
            continue
        action = str(step.get("action") or "").lower()
        pose, emotion = POSES.get(action, POSES["stand"])
        pose_time = max(0, now - at)
        progress = _clamp(pose_time / span, 0, 1)
        if action == "walk":
            target = _px(step.get("x", 0.5))
            distance = target - walk_origin
            facing = "right" if distance >= 0 else "left"
            travel = _clamp(abs(distance) / 700, 0.4, 1.5)
            walk_progress = _clamp((now - at) / travel, 0, 1)
            eased = walk_progress * walk_progress * (3 - 2 * walk_progress)
            x = walk_origin + distance * eased
            progress = walk_progress
            pose_time = max(0, now - at)
            walk_origin = target
            if walk_progress >= 1:
                pose, emotion = POSES["stand"]
        elif action == "point":
            target = step.get("x")
            if target is None and props:
                target = props[0].get("x", 0.5)
            if target is not None and _px(target) < x:
                pose = "POINT_LEFT"
        elif action == "turn":
            if "flip" in step:
                facing = "left" if step["flip"] else "right"
            else:
                facing = "left" if facing == "right" else "right"
        elif action == "enter":
            x = _px(step.get("x", actor.get("x", 0.5)))
            opacity = _clamp(pose_time / max(0.01, span * 0.5), 0, 1)
        elif action == "exit":
            target = _number(step.get("x"), 1.05 if x < WIDTH / 2 else -0.05)
            target_x = _clamp(target, 0.02, 0.98) * WIDTH
            travel = span * 1.4
            move_progress = _clamp(pose_time / max(0.01, travel), 0, 1)
            eased = move_progress * move_progress * (3 - 2 * move_progress)
            x += (target_x - x) * eased
            opacity = 1 - _clamp((pose_time - span) / max(0.01, span * 0.4), 0, 1)
            facing = "right" if target_x >= x else "left"
    return {
        "x": int(round(x)),
        "facing": facing,
        "pose": pose,
        "emotion": emotion,
        "pose_time": pose_time,
        "progress": progress,
        "opacity": opacity,
    }


def render_layer(spec, base_video):
    """Render character poses and composite them over the already-rendered SVG scene."""
    try:
        from PIL import Image
    except ImportError as exc:
        raise RuntimeError("Pillow is required to render the Stickman Studio character layer") from exc

    sys.path.insert(0, str(ENGINE_ROOT))
    from animation.stickman import StickmanRenderer

    plan = spec.get("plan") or {}
    duration = max(0.1, _number(spec.get("duration"), 4.0))
    actors = plan.get("actors") or []
    schedule = schedule_steps(plan, duration)
    props = plan.get("props") or []
    renderer = StickmanRenderer("s4_notion_startup")
    renderer.params["happy_sparkle"] = False
    frame_count = max(1, round(duration * FPS))
    base_video = Path(base_video).resolve()

    with tempfile.TemporaryDirectory(prefix="stickman-studio-", dir=str(base_video.parent)) as temp_dir:
        frame_dir = Path(temp_dir)
        composite = frame_dir / "composite.mp4"
        for frame_index in range(frame_count):
            now = frame_index / FPS
            frame = Image.new("RGBA", (WIDTH, HEIGHT), (0, 0, 0, 0))
            for actor in actors:
                state = character_state(actor, schedule, now, props)
                if state["opacity"] <= 0:
                    continue
                character = Image.new("RGBA", (WIDTH, HEIGHT), (0, 0, 0, 0))
                scale = FIGURE_SCALE * _clamp(_number(actor.get("scale"), 1.0), 0.65, 1.4)
                joints = renderer.get_animated_joints(
                    state["pose"], state["progress"], time_sec=state["pose_time"],
                    scale=scale, facing=state["facing"],
                )
                renderer.render_character_on_frame(
                    character, state["x"], GROUND, pose=state["pose"], scale=scale,
                    facing=state["facing"], color_override=INK,
                    emotion_override=state["emotion"], joints_override=joints,
                    time_sec=now + 0.13,
                )
                if state["opacity"] < 1:
                    alpha = character.getchannel("A").point(lambda value: round(value * state["opacity"]))
                    character.putalpha(alpha)
                frame.alpha_composite(character)
            frame.save(frame_dir / f"frame-{frame_index + 1:06d}.png")

        command = [
            "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
            "-i", str(base_video),
            "-framerate", str(FPS), "-i", str(frame_dir / "frame-%06d.png"),
            "-filter_complex", "[0:v][1:v]overlay=0:0:shortest=1:format=auto[v]",
            "-map", "[v]", "-an", "-c:v", "libx264", "-preset", "veryfast",
            "-crf", "18", "-pix_fmt", "yuv420p", "-r", str(FPS),
            "-t", f"{duration:.3f}", str(composite),
        ]
        subprocess.run(command, check=True)
        os.replace(composite, base_video)


def main():
    if len(sys.argv) != 3:
        raise SystemExit("usage: stickman_studio_render.py <scene.json> <scene.mp4>")
    spec = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
    render_layer(spec, sys.argv[2])


if __name__ == "__main__":
    main()
