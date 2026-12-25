#!/usr/bin/env python3
"""Turn a picked short into an animation generated from scratch.

Runs after scripts/pick_moment.py: reads the chosen window, splits it into beats,
asks NVIDIA NIM to author a scene per beat (deterministic fallback), renders each
with the /scratch runtime, stitches them to the window, burns the word-synced
captions and muxes the narration.

    pick_moment.py words.json 45 pick.json
    animate_short.py --pick pick.json --words words.json --audio source.mp4 --out short.mp4
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
ROOT = SCRIPTS.parent
sys.path.insert(0, str(SCRIPTS))
import anim_skills as anim  # noqa: E402
import animate_episode as episode  # noqa: E402
import gen_scene_specs as gen  # noqa: E402

SCRATCH = ROOT / "animation" / "scratch"


def window_words(words: list[dict], start: float, end: float) -> list[dict]:
    """Words overlapping [start, end], rebased so the window begins at 0."""
    out = []
    for w in words:
        s, e = float(w.get("s", 0)), float(w.get("e", w.get("s", 0)))
        if e <= start or s >= end:
            continue
        out.append({"w": w.get("w", ""), "s": round(max(0.0, s - start), 3),
                    "e": round(min(end - start, e - start), 3)})
    return out


def trim_audio(audio: Path, start: float, duration: float, work: Path) -> Path:
    dst = work / "narration.m4a"
    subprocess.run(["ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
                    "-ss", f"{start:.3f}", "-t", f"{duration:.3f}", "-i", str(audio),
                    "-vn", "-c:a", "aac", "-b:a", "192k", str(dst)], check=True)
    return dst


def render_spec(spec: dict, out_path: Path, work: Path) -> Path:
    spec_path = out_path.with_suffix(".json")
    spec_path.write_text(json.dumps({**spec, "out": str(out_path.resolve())}, indent=2), encoding="utf-8")
    subprocess.run([sys.executable, str(SCRATCH / "build.py"), str(spec_path)], check=True, cwd=str(work))
    if not out_path.is_file():
        raise SystemExit(f"scratch render produced no output: {out_path}")
    return out_path


def run(args: argparse.Namespace) -> int:
    pick = json.loads(Path(args.pick).read_text(encoding="utf-8"))
    start, end = float(pick["start"]), float(pick["end"])
    duration = round(end - start, 3)
    if duration <= 0:
        raise SystemExit("pick window is empty")

    words = json.loads(Path(args.words).read_text(encoding="utf-8"))
    windowed = window_words(words, start, end)
    if not windowed:
        raise SystemExit("no transcript words inside the picked window")

    beats = gen.split_beats(windowed, 0.0, duration, max_beat=args.beat_seconds)
    specs, planner = gen.generate_specs(beats, use_llm=not args.no_llm)

    work = Path(args.work_dir).resolve()
    scenes = work / "scenes"
    scenes.mkdir(parents=True, exist_ok=True)
    print(f"short: {duration:.1f}s, {len(beats)} beat(s), planner={planner}")

    plan = []
    for i, (beat, spec) in enumerate(zip(beats, specs)):
        out_path = scenes / f"beat_{i:03d}.mp4"
        entry = {"index": i, "start": beat["start"], "end": beat["end"],
                 "text": beat["text"], "spec": spec, "mp4": None}
        if not args.dry_run:
            entry["mp4"] = str(render_spec(spec, out_path, work))
        plan.append(entry)
        print(f"  {beat['start']:6.1f}-{beat['end']:6.1f}  {beat['text'][:44]!r}", file=sys.stderr)

    (work / "short_plan.json").write_text(
        json.dumps({"start": start, "end": end, "duration": duration, "planner": planner,
                    "beats": plan}, indent=2), encoding="utf-8")
    if args.dry_run:
        print(f"wrote {work / 'short_plan.json'} (dry run)")
        return 0

    silent = work / "short_silent.mp4"
    anim.assemble(plan, silent, total=duration)
    captions = episode.write_captions(windowed, duration, work)
    audio = None
    if args.audio:
        audio = trim_audio(Path(args.audio).resolve(), start, duration, work)
    out = Path(args.out).resolve()
    episode.finalize(silent, out, work, captions, audio, duration)
    print(f"wrote {out} ({duration:.1f}s, planner={planner}, captions=True, audio={bool(audio)})")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--pick", required=True, help="pick.json from scripts/pick_moment.py")
    ap.add_argument("--words", required=True, help="full transcript words.json")
    ap.add_argument("--audio", default="", help="source audio/video for narration")
    ap.add_argument("--out", default="short_animated.mp4")
    ap.add_argument("--work-dir", default="anim_short")
    ap.add_argument("--beat-seconds", type=float, default=4.5)
    ap.add_argument("--no-llm", action="store_true", help="use the deterministic fallback only")
    ap.add_argument("--dry-run", action="store_true")
    return run(ap.parse_args())


if __name__ == "__main__":
    raise SystemExit(main())
