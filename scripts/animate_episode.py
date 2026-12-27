#!/usr/bin/env python3
"""Animate a whole episode: continuous animation-skill scenes + captions + audio.

Unlike scripts/anim_skills.py (which renders sparse explainer cutaways), this
covers the entire runtime: it tiles the episode into short, contiguous scenes,
renders each with a vendored skill, stitches them to the audio length, burns the
word-synced captions and muxes the narration.

    python3 scripts/animate_episode.py \
        --words words.json --audio voice.mp4 --out episode.mp4

Scene text comes from the transcript, so nothing is invented. Where an NVIDIA
NIM plan (--explain explain.json) names a scene it is used; every other beat is
a caption-card filler in a fast 2D style. The full word-synced subtitles are
burned on top, so the on-clip headline is a short fragment, not the whole line.
"""
from __future__ import annotations

import argparse
import json
import math
import os
import subprocess
import sys
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
ROOT = SCRIPTS.parent
sys.path.insert(0, str(SCRIPTS))
import anim_skills as anim  # noqa: E402

FILLER_SKILLS = ("minimalistic-graphics", "kurzgesagt")


def _word_end(word: dict) -> float:
    return float(word.get("e", word.get("s", 0.0)))


def episode_duration(words: list[dict], audio: Path | None) -> float:
    ends = [_word_end(w) for w in words if "s" in w]
    from_words = max(ends) if ends else 0.0
    if audio and Path(audio).is_file():
        probe = subprocess.run(
            ["ffprobe", "-v", "error", "-show_entries", "format=duration", "-of", "csv=p=0", str(audio)],
            capture_output=True, text=True)
        try:
            from_audio = float(probe.stdout.strip())
        except ValueError:
            from_audio = 0.0
        # Cap to the audio when both are known so captions/scenes do not run past it.
        if from_audio and from_words:
            return min(from_audio, from_words)
        return from_audio or from_words
    return from_words


def _windows(limit: float, step: float) -> list[tuple[float, float]]:
    count = max(1, math.ceil(limit / step - 1e-9))
    out = []
    for i in range(count):
        start = round(i * step, 3)
        end = round(min((i + 1) * step, limit), 3)
        if end > start:
            out.append((start, end))
    return out


def _best_span(spans: list[dict], start: float, end: float) -> dict | None:
    best, best_overlap = None, 0.0
    for span in spans:
        overlap = min(end, float(span.get("end", 0))) - max(start, float(span.get("start", 0)))
        if overlap > best_overlap:
            best, best_overlap = span, overlap
    return best


def _filler(text: str, skill: str, index: int) -> dict:
    text = (text or "").strip()
    if skill == "kurzgesagt":
        lines = anim._wrap_to(text, 32, 3) or ["—"]
        return {"lines": lines, "tag": anim._short(text, 18) or "IDEA"}
    # Default: a calm, neutral caption card.
    lines = anim._wrap_to(text, 34, 2) or ["—"]
    steps = max(3, min(7, 3 + len(text) // 45 + index % 2))
    return {"lines": lines, "steps": steps}


def plan_episode(words: list[dict], spans: list[dict], limit: float,
                 scene_seconds: float, filler_skill: str) -> list[dict]:
    """A contiguous scene plan covering [0, limit]; no gaps, no overlaps."""
    plan = []
    for index, (start, end) in enumerate(_windows(limit, scene_seconds)):
        in_window = [w for w in words if start <= (w.get("s", 0) + _word_end(w)) / 2 < end]
        text = " ".join(str(w.get("w", "")) for w in in_window).strip()
        span = _best_span(spans, start, end)

        skill = spec = None
        if span is not None:
            resolved = anim.plan_scene(index, {
                "start": float(span.get("start", start)),
                "end": float(span.get("end", end)),
                "payload": span.get("payload") or {},
            })
            if resolved["skill"] and resolved["spec"]:
                skill, spec = resolved["skill"], resolved["spec"]
        if spec is None:
            skill, spec = filler_skill, _filler(text, filler_skill, index)

        plan.append({"index": index, "start": start, "end": round(end, 3),
                     "skill": skill, "spec": spec, "text": text})
    return plan


def write_captions(words: list[dict], limit: float, work: Path,
                   primary_color: str | None = None) -> Path:
    trimmed = [w for w in words if float(w.get("s", 0)) < limit]
    words_path = work / "words.json"
    words_path.write_text(json.dumps(trimmed), encoding="utf-8")
    ass_path = work / "captions.ass"
    env = dict(os.environ)
    env.update({"OUT_W": "1080", "OUT_H": "1920", "DUR": f"{limit:g}"})
    if primary_color is not None:
        env["PRIMARY"] = primary_color
    subprocess.run([sys.executable, str(SCRIPTS / "words_to_ass.py"), str(words_path), str(ass_path)],
                   check=True, env=env)
    return ass_path


def finalize(silent_video: Path, out: Path, work: Path, captions: Path | None, audio: Path | None,
             limit: float) -> None:
    """Burn captions and mux narration onto the stitched, silent scene video."""
    cmd = ["ffmpeg", "-y", "-hide_banner", "-loglevel", "error", "-i", str(silent_video)]
    if audio:
        cmd += ["-i", str(audio)]
    if captions:
        cmd += ["-vf", f"ass={captions.name}"]  # resolved relative to cwd below
    cmd += ["-map", "0:v"]
    if audio:
        cmd += ["-map", "1:a", "-c:a", "aac", "-b:a", "192k", "-shortest"]
    cmd += ["-c:v", "libx264", "-pix_fmt", "yuv420p", "-r", "30", "-t", f"{limit:.3f}", str(out)]
    subprocess.run(cmd, check=True, cwd=str(work))


def run(args: argparse.Namespace) -> int:
    words = json.loads(Path(args.words).read_text(encoding="utf-8"))
    if not isinstance(words, list) or not words:
        raise SystemExit("no words in the transcript")
    if not args.allow_3d:
        os.environ.setdefault("ANIM_MAP_SKILL", "kurzgesagt")
        os.environ.setdefault("ANIM_NOIR_SKILL", "minimalistic-graphics")

    spans = anim.load_explain(Path(args.explain)) if args.explain else []
    audio = Path(args.audio).resolve() if args.audio else None
    if audio is not None and not audio.is_file():
        raise SystemExit(f"narration audio not found: {audio}")
    duration = episode_duration(words, audio)
    limit = min(duration, args.max_seconds) if args.max_seconds else duration
    if limit <= 0:
        raise SystemExit("episode duration is zero")

    plan = plan_episode(words, spans, limit, args.scene_seconds, args.filler_skill)
    work = Path(args.work_dir).resolve()
    out_dir = work / "scenes"
    out_dir.mkdir(parents=True, exist_ok=True)
    print(f"episode: {limit:.1f}s, {len(plan)} scene(s)")

    records = []
    for scene in plan:
        out_path = out_dir / f"scene_{scene['index']:03d}_{scene['skill']}.mp4"
        if args.dry_run:
            rendered = anim.render_skill(scene["skill"], scene["spec"], out_path, dry_run=True)
            mp4 = None
        else:
            rendered = anim.render_skill(scene["skill"], scene["spec"], out_path)
            mp4 = rendered["mp4"]
        records.append({**scene, "spec_path": rendered["spec"], "mp4": mp4})
        print(f"  {scene['start']:6.1f}-{scene['end']:6.1f}  {scene['skill']}"
              f"  {'(dry)' if args.dry_run else ''}", file=sys.stderr)

    plan_path = work / "episode_plan.json"
    plan_path.write_text(json.dumps({"duration": limit, "scenes": records}, indent=2), encoding="utf-8")
    print(f"wrote {plan_path}")
    if args.dry_run:
        return 0

    silent = work / "episode_silent.mp4"
    anim.assemble(records, silent, total=limit)
    if args.captions == "none":
        captions = None
    elif args.captions == "auto":
        captions = write_captions(words, limit, work)
    else:
        import shutil
        captions = work / "captions.ass"
        shutil.copy(args.captions, captions)
    finalize(silent, Path(args.out).resolve(), work, captions, audio, limit)
    print(f"wrote {args.out} ({limit:.1f}s, captions={bool(captions)}, audio={bool(audio)})")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--words", required=True, help="transcript words.json (w/s/e)")
    ap.add_argument("--audio", default="", help="narration audio/video to mux")
    ap.add_argument("--explain", default="", help="optional NVIDIA NIM plan (explain.json)")
    ap.add_argument("--out", default="episode_animated.mp4")
    ap.add_argument("--work-dir", default="anim_episode")
    ap.add_argument("--scene-seconds", type=float, default=4.0)
    ap.add_argument("--max-seconds", type=float, default=0.0, help="0 = full episode")
    ap.add_argument("--filler-skill", default="minimalistic-graphics", choices=FILLER_SKILLS)
    ap.add_argument("--captions", default="auto", help="auto, none, or a path to an existing .ass")
    ap.add_argument("--allow-3d", action="store_true", help="permit heavy 3D skills (slow)")
    ap.add_argument("--dry-run", action="store_true")
    return run(ap.parse_args())


if __name__ == "__main__":
    raise SystemExit(main())
