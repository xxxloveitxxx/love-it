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
import os
import subprocess
import sys
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
ROOT = SCRIPTS.parent
sys.path.insert(0, str(SCRIPTS))
import anim_skills as anim  # noqa: E402
import animate_episode as episode  # noqa: E402
import gen_scene_2d  # noqa: E402
import gen_scene_code  # noqa: E402
import gen_scene_specs as gen  # noqa: E402
import visual_qa  # noqa: E402
import scene_plan_validator  # noqa: E402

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


def fallback_text(spec: dict) -> str:
    lines: list[str] = []
    for element in spec.get("elements", []):
        if element.get("type") == "text":
            text = element.get("text")
            lines.extend(text if isinstance(text, list) else [str(text)])
    return "\n".join(line for line in lines if str(line).strip())[:120]


def render_code(code: str, spec: dict, out_path: Path, work: Path) -> Path:
    bg = spec.get("bg") if isinstance(spec.get("bg"), str) else "#0a0a0f"
    spec_path = out_path.with_suffix(".code.json")
    spec_path.write_text(json.dumps({
        "duration": round(float(spec["duration"]), 3), "code": code,
        "fallback_text": fallback_text(spec), "fallback_bg": bg,
        "out": str(out_path.resolve()),
    }, indent=2), encoding="utf-8")
    subprocess.run([sys.executable, str(SCRATCH / "build_code.py"), str(spec_path)], check=True, cwd=str(work))
    if not out_path.is_file():
        raise SystemExit(f"code render produced no output: {out_path}")
    return out_path


def render_scene2d(plan: dict, spec: dict, out_path: Path, work: Path) -> Path:
    spec_path = out_path.with_suffix(".scene2d.json")
    spec_path.write_text(json.dumps({**spec, "out": str(out_path.resolve())}, indent=2), encoding="utf-8")
    subprocess.run([sys.executable, str(SCRATCH / "build_scene2d.py"), str(spec_path)], check=True, cwd=str(work))
    if not out_path.is_file():
        raise SystemExit(f"2d render produced no output: {out_path}")
    return out_path


def interaction_diagnostics(video_path: Path) -> dict:
    """Measure the actual rendered timeline's object response and hand contact."""
    html_path = video_path.parent / ".work" / video_path.stem / "index.html"
    checker = ROOT / "animation" / "kit" / "interaction_check.js"
    if not html_path.is_file():
        return {"ok": False, "failureLayer": "renderer",
                "reason": f"browser render document missing: {html_path}"}
    result = subprocess.run(
        ["node", str(checker), str(html_path)],
        capture_output=True, text=True, cwd=str(ROOT / "animation" / "kit"),
    )
    lines = [line.strip() for line in result.stdout.splitlines() if line.strip()]
    if not lines:
        return {"ok": False, "failureLayer": "renderer",
                "reason": (result.stderr or result.stdout or "interaction checker returned no report")[-1200:]}
    try:
        report = json.loads(lines[-1])
    except json.JSONDecodeError:
        return {"ok": False, "failureLayer": "renderer",
                "reason": "interaction checker returned invalid JSON: " + lines[-1][-800:]}
    if result.returncode not in (0, 1):
        report["ok"] = False
        report["failureLayer"] = "renderer"
        report["reason"] = (result.stderr or "interaction checker crashed")[-1200:]
    return report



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
    use_llm = not args.no_llm and not args.dry_run
    codes: list[str | None] = [None] * len(beats)
    plans: list[dict | None] = [None] * len(beats)
    if getattr(args, "mode", "2d") == "2d":
        specs, _ = gen.generate_specs(beats, use_llm=False)
        context = " ".join(beat["text"] for beat in beats)
        plans, planner = gen_scene_2d.generate_scenes(beats, use_llm=use_llm, context=context)
    elif getattr(args, "mode", "2d") == "code":
        specs, _ = gen.generate_specs(beats, use_llm=False)
        hints = [{"bg": s["bg"] if isinstance(s.get("bg"), str) else "#0a0a0f",
                  "accent": s.get("accent", "#ffd400")} for s in specs]
        codes, planner = gen_scene_code.generate_codes(beats, hints, use_llm=use_llm)
        if use_llm and any(code is None for code in codes):
            missing = [str(i) for i, code in enumerate(codes) if code is None]
            raise SystemExit(
                "Refusing to publish a short with placeholder scenes. "
                f"Nemotron could not produce a distinct beat-specific storyboard or runtime-valid 3D scene for beat(s): {', '.join(missing)}. "
                "The rejected code and Chromium errors were sent back for repair; rerun after reviewing the logs."
            )
    else:
        specs, planner = gen.generate_specs(beats, use_llm=use_llm)

    work = Path(args.work_dir).resolve()
    scenes = work / "scenes"
    scenes.mkdir(parents=True, exist_ok=True)
    print(f"short: {duration:.1f}s, {len(beats)} beat(s), planner={planner}")

    # Persist the complete authored storyboard before rendering/visual QA so a
    # failed external review still leaves useful per-beat diagnostics in CI.
    if getattr(args, "mode", "2d") == "2d":
        planned_beats = []
        for i, (beat, spec) in enumerate(zip(beats, specs)):
            scene_plan = plans[i] if i < len(plans) else None
            planned = {
                "index": i, "start": beat["start"], "end": beat["end"],
                "text": beat["text"],
                "renderer": "2d" if scene_plan else "rules",
                "spec": spec, "mp4": None,
            }
            if scene_plan:
                planned["plan"] = scene_plan
                planned["scene_spec"] = gen_scene_2d.scene_spec(
                    beat, scene_plan, spec.get("bg") or "#0d1724",
                    spec.get("accent") or "#f3c56b",
                )
            planned_beats.append(planned)
        (work / "short_plan.json").write_text(
            json.dumps({
                "start": start, "end": end, "duration": duration,
                "planner": planner,
                "planning_status": "complete" if planner == "2d" else "incomplete",
                "beats": planned_beats,
            }, indent=2), encoding="utf-8"
        )
        if use_llm and planner != "2d":
            authored = sum(1 for item in planned_beats if item["renderer"] == "2d")
            raise SystemExit(
                f"Refusing to render a partial Nemotron storyboard: "
                f"{authored}/{len(planned_beats)} beats have AI-authored choreography. "
                "Inspect anim_short/short_plan.json and choreography errors above."
            )

    plan = []
    all_qa_records = []
    for i, (beat, spec) in enumerate(zip(beats, specs)):
        out_path = scenes / f"beat_{i:03d}.mp4"
        code = codes[i] if i < len(codes) else None
        scene_plan = plans[i] if i < len(plans) else None
        entry = {"index": i, "start": beat["start"], "end": beat["end"], "text": beat["text"],
                 "renderer": "2d" if scene_plan else ("code" if code else "spec"), "spec": spec, "mp4": None}
        if scene_plan:
            validation_plan = scene_plan_validator.resolve_single_prop_targets(scene_plan)
            plan_errors = scene_plan_validator.validate_plan(
                validation_plan, beat["text"], float(beat["end"]) - float(beat["start"])
            )
            if plan_errors:
                raise SystemExit(
                    f"Scene-plan validation failed before rendering beat {i}: " + "; ".join(plan_errors)
                )
            scene_plan = validation_plan
            entry["plan"] = scene_plan
            entry["scene_spec"] = gen_scene_2d.scene_spec(beat, scene_plan, spec.get("bg") or "#0d1724",
                                                          spec.get("accent") or "#f3c56b")
        if code:
            entry["code"] = code
        if not args.dry_run:
            if scene_plan:
                qa_enabled = bool(getattr(args, "visual_qa", False))
                max_repairs = max(0, min(3, int(os.environ.get("VISUAL_QA_MAX_REPAIRS", "2"))))
                qa_dir = work / "visual_qa"
                qa_records = []
                if qa_enabled:
                    qa_dir.mkdir(parents=True, exist_ok=True)
                for qa_attempt in range(max_repairs + 1 if qa_enabled else 1):
                    render_scene2d(scene_plan, entry["scene_spec"], out_path, work)
                    runtime_report = interaction_diagnostics(out_path) if qa_enabled else {"ok": True, "interactions": []}
                    entry["runtime_qa"] = runtime_report
                    if not qa_enabled:
                        break
                    contact_sheet = qa_dir / f"beat_{i:03d}_attempt_{qa_attempt}.jpg"
                    try:
                        report = visual_qa.review_render(
                            out_path, beat, scene_plan, context,
                            contact_sheet, qa_attempt, runtime_report,
                        )
                    except Exception as exc:
                        report = {
                            "verdict": "unavailable",
                            "score": 0,
                            "issues": [{
                                "severity": "high",
                                "category": "service",
                                "evidence": f"{type(exc).__name__}: {exc}"[:600],
                            }],
                            "revised_plan": None,
                            "attempt": qa_attempt,
                            "contact_sheet": str(contact_sheet),
                        }
                        qa_records.append(report)
                        (qa_dir / f"beat_{i:03d}_attempt_{qa_attempt}.json").write_text(
                            json.dumps(report, indent=2), encoding="utf-8"
                        )
                        (qa_dir / "summary.json").write_text(
                            json.dumps({
                                "status": "review_unavailable",
                                "failed_beat": i,
                                "completed_beats": all_qa_records,
                                "failed_attempts": qa_records,
                            }, indent=2),
                            encoding="utf-8",
                        )
                        raise SystemExit(
                            f"Visual QA unavailable for beat {i}; the rendered clip and review "
                            f"contact sheet were saved. {type(exc).__name__}: {exc}"
                        ) from exc
                    report["attempt"] = qa_attempt
                    qa_records.append(report)
                    (qa_dir / f"beat_{i:03d}_attempt_{qa_attempt}.json").write_text(
                        json.dumps(report, indent=2), encoding="utf-8"
                    )
                    (qa_dir / "summary.json").write_text(
                        json.dumps({"status": "in_progress", "beats_reviewed": i,
                                    "current_beat": i,
                                    "completed_beats": all_qa_records,
                                    "current_attempts": qa_records}, indent=2),
                        encoding="utf-8",
                    )
                    print(
                        f"  visual QA beat {i}: {report['verdict']} "
                        f"(score={report['score']}, attempt={qa_attempt})",
                        file=sys.stderr,
                    )
                    if report["verdict"] == "pass":
                        break
                    if report.get("failure_layer") == "renderer":
                        evidence = "; ".join(issue.get("evidence", "") for issue in report["issues"][:3])
                        runtime_reason = runtime_report.get("failedInteraction") or runtime_report.get("reason") or {}
                        raise SystemExit(
                            f"Renderer implementation failure in beat {i}; choreography was preserved. "
                            f"Visual evidence: {evidence}. Runtime evidence: {json.dumps(runtime_reason, ensure_ascii=False)[:1200]}"
                        )
                    if qa_attempt >= max_repairs:
                        (qa_dir / "summary.json").write_text(
                            json.dumps({"status": "failed", "failed_beat": i,
                                        "completed_beats": all_qa_records,
                                        "failed_attempts": qa_records}, indent=2),
                            encoding="utf-8",
                        )
                        raise SystemExit(
                            f"visual QA could not approve beat {i} after {max_repairs} repair(s): "
                            + "; ".join(issue.get("evidence", "") for issue in report["issues"][:3])
                        )
                    report["failure_layer"] = "scene_plan"
                    revised = visual_qa.repair_plan(report, beat["text"], plans[:i], scene_plan)
                    if revised is None:
                        raise SystemExit(
                            f"visual QA proposed no valid, changed choreography for beat {i}; "
                            "see anim_short/visual_qa diagnostics"
                        )
                    scene_plan = revised
                    plans[i] = revised
                    entry["plan"] = revised
                    entry["scene_spec"] = gen_scene_2d.scene_spec(
                        beat, revised, spec.get("bg") or "#0d1724",
                        spec.get("accent") or "#f3c56b",
                    )
                entry["mp4"] = str(out_path)
                if qa_enabled:
                    entry["visual_qa"] = {
                        "status": "passed", "attempts": qa_records,
                        "repairs": max(0, len(qa_records) - 1),
                    }
                    all_qa_records.append({
                        "beat_index": i, "beat_text": beat["text"],
                        "status": "passed", "attempts": qa_records,
                    })
                    (qa_dir / "summary.json").write_text(
                        json.dumps({"status": "in_progress", "beats_reviewed": i + 1,
                                    "completed_beats": all_qa_records}, indent=2),
                        encoding="utf-8",
                    )
            elif code:
                entry["mp4"] = str(render_code(code, spec, out_path, work))
            else:
                entry["mp4"] = str(render_spec(spec, out_path, work))
        plan.append(entry)
        print(f"  {beat['start']:6.1f}-{beat['end']:6.1f}  [{entry['renderer']}]  {beat['text'][:40]!r}",
              file=sys.stderr)

    (work / "short_plan.json").write_text(
        json.dumps({"start": start, "end": end, "duration": duration, "planner": planner,
                    "beats": plan}, indent=2), encoding="utf-8")
    if getattr(args, "visual_qa", False):
        qa_dir = work / "visual_qa"
        qa_dir.mkdir(parents=True, exist_ok=True)
        (qa_dir / "summary.json").write_text(
            json.dumps({"status": "passed", "beats_reviewed": len(all_qa_records),
                        "completed_beats": all_qa_records}, indent=2),
            encoding="utf-8",
        )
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
    ap.add_argument("--mode", choices=("2d", "code", "spec"), default="2d",
                    help="code = NIM-authored GSAP scene per beat (default); spec = fixed element vocabulary")
    ap.add_argument("--no-llm", action="store_true", help="use the deterministic fallback only")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--visual-qa", action="store_true",
                    help="review actual rendered 2D beats and automatically repair choreography")
    return run(ap.parse_args())


if __name__ == "__main__":
    raise SystemExit(main())
