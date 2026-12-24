#!/usr/bin/env python3
"""Emit the Python -> JSON -> Remotion contract for a short.

Usage:
    scripts/emit_timeline.py --src video.mp4 --start 0 --end 18.35 \
        --title "Stop waiting until things improve to be happy" \
        --out timeline.json --clips-dir clips

The Python pipeline still owns every decision: YuNet face detection, the
face-following crop, active-speaker selection, Whisper cues, caption
grouping, the proofreader and the graphics plan. This script can run that pipeline through make_short.sh, or assemble from a
prepared clips/pipeline.json with --reuse-pipeline. The reuse path verifies
the original source fingerprint, selected time window, and transcript hash
before it accepts the cached clips. Remotion is only the canvas: it reads
coordinates and decisions and never runs ONNX or per-frame detection.

Pass --words to reuse an existing transcript; otherwise the script extracts
a 16 kHz WAV and runs scripts/transcribe.py.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(HERE))
import caption_text as ct  # noqa: E402


def run(cmd: list[str], env: dict | None = None) -> None:
    print("+", " ".join(cmd), file=sys.stderr)
    subprocess.run(cmd, check=True, env=env)


def ensure_words(src: str, start: float, end: float, clips: Path) -> Path:
    """Extract a 16 kHz WAV and transcribe it with the existing script."""
    clips.mkdir(parents=True, exist_ok=True)
    wav = clips / "audio.wav"
    srt = clips / "captions.srt"
    run(["ffmpeg", "-y", "-nostdin", "-loglevel", "error",
         "-ss", f"{start:g}", "-t", f"{end - start:g}", "-i", src,
         "-vn", "-ac", "1", "-ar", "16000", "-c:a", "pcm_s16le", str(wav)])
    run([sys.executable, str(HERE / "transcribe.py"), str(wav), str(srt)])
    return Path(str(srt).replace(".srt", ".words.json"))


def read_words(path: Path) -> list[dict]:
    if not path or not Path(path).is_file():
        return []
    with open(path, encoding="utf-8") as fh:
        raw = json.load(fh)
    out = []
    for w in raw:
        try:
            out.append({"w": str(w.get("w", "")), "s": float(w["s"]),
                        "e": float(w["e"])})
        except (KeyError, TypeError, ValueError):
            continue
    return ct.normalize([w for w in out if w["w"].strip()])


def captions(words: list[dict], grouping: dict) -> list[dict]:
    groups = ct.phrases(words, int(grouping["max_words"]),
                        int(grouping["max_chars"]), float(grouping["pause"]))
    cues = []
    for i, group in enumerate(groups):
        start = round(float(group[0]["s"]), 3)
        end = round(float(group[-1]["e"]) + 0.2, 3)
        if i + 1 < len(groups):
            end = min(end, round(float(groups[i + 1][0]["s"]), 3))
        end = max(end, start + 0.2)
        key = ct.keyword_index(group)
        words = []
        for j, w in enumerate(group):
            nxt = group[j + 1]["s"] if j + 1 < len(group) else end
            words.append({
                "text": str(w["w"]).upper(),
                "highlight": j == key,
                "start": round(float(w["s"]), 3),
                "end": round(min(float(nxt), end), 3),
                "stopword": ct.is_stopword(w["w"]),
            })
        cues.append({"start": start, "end": round(end, 3), "words": words})
    return cues


def load_faces(path: Path) -> dict:
    if not path or not Path(path).is_file():
        return {}
    try:
        with open(path, encoding="utf-8") as fh:
            data = json.load(fh)
    except (OSError, ValueError):
        return {}
    return data


def face_at(faces: dict, t: float) -> dict | None:
    for row in faces.get("shots", []):
        try:
            a, b = float(row["a"]), float(row["b"])
        except (KeyError, TypeError, ValueError):
            continue
        if a - 1e-6 <= t < b:
            return row
    return None


def face_box(row: dict, crop: dict, out_w: int, out_h: int) -> list[int]:
    """Map a picture-relative face band into output clip pixels."""
    top, bottom = float(row["top"]), float(row["bottom"])
    cx = float(row["cx"])
    fh = max(2.0, bottom - top)
    fw = max(2.0, fh * 0.9)
    box_x0 = float(row.get("_box_x", 0))
    box_y0 = float(row.get("_box_y", 0))
    box_w = float(row.get("_box_w", 1))
    box_h = float(row.get("_box_h", 1))
    if row.get("_both"):
        scale = min(out_w / box_w, out_h / box_h)
        off_x = (out_w - box_w * scale) / 2
        off_y = (out_h - box_h * scale) / 2
        return [int(round(off_x + (cx - fw / 2) * scale)),
                int(round(off_y + top * scale)),
                int(round(fw * scale)), int(round(fh * scale))]
    crop_w = max(1.0, float(crop["crop_w"]))
    crop_h = max(1.0, float(crop["crop_h"]))
    crop_x = min(max(cx - crop_w / 2, 0.0), max(0.0, box_w - crop_w))
    crop_y_rel = float(crop["crop_y"]) - box_y0
    return [int(round((cx - fw / 2 - crop_x) * out_w / crop_w)),
            int(round((top - crop_y_rel) * out_h / crop_h)),
            int(round(fw * out_w / crop_w)),
            int(round(fh * out_h / crop_h))]


def speaker_of(row: dict, box_w: float) -> str:
    if not row:
        return "host"
    return "host" if float(row["cx"]) < box_w / 2 else "guest"


def read_manifest(path: Path) -> list[dict]:
    rows = []
    if not Path(path).is_file():
        return rows
    for line in Path(path).read_text(encoding="utf-8").splitlines():
        parts = line.strip().split("\t")
        if len(parts) < 4:
            continue
        try:
            rows.append({"start": float(parts[0]), "end": float(parts[1]),
                         "x": parts[2], "clip": parts[3]})
        except ValueError:
            continue
    return rows


def title_lines(text: str, size: int = 76, max_w: float = 660) -> list[str]:
    """Wrap a takeover title with the same metrics as explain_render.py.

    The ffmpeg scenes wrap with DejaVu Sans Bold at 76px inside 660px. Doing
    the same here means the React canvas gets the line breaks already decided.
    """
    words, lines, cur = str(text or "").split(), [], ""
    try:
        from PIL import ImageFont
        font = None
        for path in ("/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
                     str(ROOT / "fonts" / "Inter-Bold.ttf")):
            if Path(path).is_file():
                font = ImageFont.truetype(path, size)
                break
        width = font.getlength if font else (lambda s: len(s) * size * 0.6)
    except Exception:
        width = lambda s: len(s) * size * 0.6
    for word in words:
        trial = f"{cur} {word}".strip()
        if not cur or width(trial) <= max_w:
            cur = trial
        else:
            lines.append(cur)
            cur = word
    if cur:
        lines.append(cur)
    return lines or [""]


def map_graphic(kind: str, scene: dict) -> str:
    if kind == "map3d":
        return "map3d"
    if kind == "noir3d":
        return "noir3d"
    if kind == "fill":
        return "gauge"
    if kind in ("tree", "flow"):
        return "flowchart"
    if kind == "bars":
        return "stat"
    return "stat"


def load_takeovers(path: Path) -> list[dict]:
    if not path or not Path(path).is_file():
        return []
    try:
        with open(path, encoding="utf-8") as fh:
            plan = json.load(fh)
    except (OSError, ValueError):
        return []
    out = []
    for span in plan.get("spans", []):
        scene = span.get("scene") or {}
        kind = str(scene.get("type", ""))
        payload = dict(scene)
        if payload.get("title"):
            payload["title_lines"] = title_lines(str(payload["title"]))
        if kind == "flow":
            payload["steps"] = [
                {**row, "text_lines": title_lines(str(row.get("text", "")), 50, 620)}
                for row in (payload.get("steps") or []) if isinstance(row, dict)
            ]
        if kind == "tree":
            payload["nodes"] = [
                {**row, "text_lines": title_lines(str(row.get("text", "")), 46, 400)}
                for row in (payload.get("nodes") or []) if isinstance(row, dict)
            ]
        out.append({
            "start": round(float(span["start"]), 3),
            "end": round(float(span["end"]), 3),
            "graphic": map_graphic(kind, scene),
            "payload": payload,
        })
    return sorted(out, key=lambda s: s["start"])


def load_visual_profile(path: Path) -> dict:
    """Carry the chosen explainer profile into timeline.json for downstream renderers."""
    try:
        with open(path, encoding="utf-8") as fh:
            plan = json.load(fh)
        profile = plan.get("visual_profile")
        if isinstance(profile, dict):
            return profile
    except (OSError, ValueError):
        pass
    return {
        "requested": "drawn", "recommended": "drawn",
        "treatment": "clean", "rendered": "drawn",
        "reason": "legacy plan without profile metadata",
    }


def subtract(seg: dict, holes: list[dict]) -> list[dict]:
    pieces = [(seg["start"], seg["end"])]
    for hole in holes:
        nxt = []
        for a, b in pieces:
            if hole["end"] <= a or hole["start"] >= b:
                nxt.append((a, b))
                continue
            if hole["start"] > a:
                nxt.append((a, min(b, hole["start"])))
            if hole["end"] < b:
                nxt.append((max(a, hole["end"]), b))
        pieces = nxt
    return [(a, b) for a, b in pieces if b > a + 1e-4]


def cards_from_plan(plan: dict, caption_shadow: dict) -> list[dict]:
    slots = plan.get("slots", {})
    cards = []
    for item in plan.get("items", []):
        kind = item.get("type")
        if kind == "progress":
            continue
        rect = item.get("rect") or slots.get(item.get("slot")) or [0, 0, 1080, 1920]
        card = {
            "id": f"card_{len(cards)}",
            "start": float(item.get("start", 0)),
            "end": float(item.get("end", 0)),
            "text": str(item.get("text", "")),
            "kind": ("hook" if kind == "title" else kind),
            "rect": [int(v) for v in rect],
            "tracking": int(item.get("tracking", 0)),
            "shadow": item.get("shadow") or caption_shadow,
            "transcript_fallback": bool(item.get("transcript_fallback", False)),
        }
        if kind == "title":
            card["emphasis_word"] = item.get("emphasis_word", "")
            card["placement"] = item.get("placement", "above_head")
            card["sans_font"] = item.get("sans_font", "Inter")
            card["hand_font"] = item.get("hand_font", "Caveat")
            card["size"] = int(item.get("size", 64))
            card["hand_scale"] = float(item.get("hand_scale", 1.28))
            card["color"] = item.get("color", "#FFFFFF")
            card["emphasis_color"] = item.get("emphasis_color", "#FFE100")
        cards.append(card)
    return cards


def file_fingerprint(path: Path) -> dict | None:
    path = path.resolve()
    if not path.is_file():
        return None
    stat = path.stat()
    return {"path": str(path), "size": stat.st_size, "mtime_ns": stat.st_mtime_ns}


def sha256_file(path: Path) -> str | None:
    if not path.is_file():
        return None
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--src", required=True)
    ap.add_argument("--start", type=float, default=0.0)
    ap.add_argument("--end", type=float)
    ap.add_argument("--words")
    ap.add_argument("--srt")
    ap.add_argument("--title", default=os.environ.get("GRAPHICS_TITLE", ""))
    ap.add_argument("--out", default="timeline.json")
    ap.add_argument("--clips-dir", default="clips")
    ap.add_argument("--reuse-pipeline", action="store_true",
                    help="assemble from clips/pipeline.json created by an earlier make_short.sh timeline pass")
    ap.add_argument("--explain", default=os.environ.get("EXPLAIN_OUT", "explain.json"))
    args = ap.parse_args()

    src = Path(args.src)
    if not src.is_file():
        raise SystemExit(f"source not found: {src}")
    clips = Path(args.clips_dir)
    clips.mkdir(parents=True, exist_ok=True)

    probe = subprocess.run(
        ["ffprobe", "-v", "error", "-show_entries", "format=duration",
         "-of", "csv=p=0", str(src)], capture_output=True, text=True, check=True)
    total = float(probe.stdout.strip())
    end = args.end if args.end is not None else total
    if end <= args.start:
        raise SystemExit("empty window")

    words_path = Path(args.words) if args.words else None
    srt_path = Path(args.srt) if args.srt else None
    if args.reuse_pipeline and (words_path is None or not words_path.is_file()):
        raise SystemExit("--reuse-pipeline requires an existing --words file to verify the source run")
    if words_path is None or not words_path.is_file():
        words_path = ensure_words(str(src), args.start, end, clips)
        if srt_path is None:
            srt_path = Path(str(words_path).replace(".words.json", ".srt"))
    if srt_path is None:
        srt_path = Path(str(words_path).replace(".words.json", ".srt"))

    out_path = Path(args.out)
    env = dict(os.environ)
    env.update({
        "SRC": str(src),
        "START": f"{args.start:g}",
        "END": f"{end:g}",
        "DUR": f"{end - args.start:g}",
        "WORDS_JSON": str(words_path),
        "SRT": str(srt_path),
        "SRT_OFFSET": "0",
        # Keep the same edit decision list as the FFmpeg baseline. The
        # previous hard-coded 0 left the Remotion video at source duration
        # while captions and explain.json used the trimmed timebase.
        "TRIM_SILENCE": os.environ.get("TRIM_SILENCE", "0"),
        "AUTO_SHOTS": "1",
        "AUTO_SHOTS_OUT": str(clips / "shots.auto.txt"),
        "GRAPHICS": os.environ.get("GRAPHICS", "0"),
        "CAPTION_PRESET": os.environ.get("CAPTION_PRESET", "pop"),
        "GRAPHICS_OUT": str(clips / "graphics.json"),
        "GRAPHICS_TITLE": args.title,
        "ASS": str(clips / "captions.ass"),
        "OUT": str(clips / "ffmpeg_preview.mp4"),
        "TIMELINE_OUT": str(out_path),
        "CLIPS_DIR": str(clips),
        "EXPLAIN_OUT": args.explain,
        "RENDERER": os.environ.get("RENDERER", "ffmpeg"),
    })
    # The preparation pass has already planned the explainers. Reuse that exact
    # plan for Remotion instead of making a second network request (which used
    # to run without EXPLAIN_LLM_KEY in CI and overwrite the plan with [] ).
    explain_path = Path(args.explain)
    if os.environ.get("EXPLAIN", "0") == "1" and explain_path.is_file():
        env["EXPLAIN_PLAN"] = str(explain_path)
        env["EXPLAIN_OUT"] = str(explain_path)
        print(f"timeline: reusing explainer plan {explain_path}", file=sys.stderr)

    pipeline_path = clips / "pipeline.json"
    if args.reuse_pipeline:
        if not pipeline_path.is_file():
            raise SystemExit(f"reusable pipeline manifest not found: {pipeline_path}")
        manifest_path = clips / "manifest.tsv"
        voice_path = clips / "voice.mp4"
        missing = [str(path) for path in (manifest_path, voice_path) if not path.is_file()]
        if missing:
            raise SystemExit("reusable pipeline is incomplete; missing " + ", ".join(missing))
        missing_clips = [row["clip"] for row in read_manifest(manifest_path)
                         if not Path(row["clip"]).is_file()]
        if missing_clips:
            raise SystemExit("reusable pipeline is missing rendered clips: " + ", ".join(missing_clips))
        print(f"timeline: reusing existing clips and manifest in {clips}", file=sys.stderr)
    else:
        run(["bash", str(ROOT / "make_short.sh")], env=env)

    if not pipeline_path.is_file():
        raise SystemExit("make_short.sh did not write clips/pipeline.json")
    with open(pipeline_path, encoding="utf-8") as fh:
        pipeline = json.load(fh)

    if args.reuse_pipeline:
        identity = pipeline.get("input") or {}
        expected = {
            "source": file_fingerprint(src),
            "start": round(args.start, 3),
            "end": round(end, 3),
            "words": file_fingerprint(words_path),
            "words_sha256": sha256_file(words_path),
        }
        actual = {
            "source": identity.get("source"),
            "start": round(float(identity.get("start", -1)), 3),
            "end": round(float(identity.get("end", -1)), 3),
            "words": identity.get("words"),
            "words_sha256": identity.get("words_sha256"),
        }
        if actual != expected:
            raise SystemExit(
                "reusable pipeline does not match this source, time window, or transcript; "
                "use a fresh clips directory and run make_short.sh first"
            )

    canvas = pipeline["canvas"]
    crop = pipeline["crop"]
    faces = load_faces(Path(pipeline.get("faces", "")))
    for row in faces.get("shots", []):
        row["_box_x"] = crop["box_x"]
        row["_box_y"] = crop["box_y"]
        row["_box_w"] = crop["box_w"]
        row["_box_h"] = crop["box_h"]

    base = []
    for seg in read_manifest(clips / "manifest.tsv"):
        row = face_at(faces, (seg["start"] + seg["end"]) / 2)
        both = seg["x"] == "both"
        if row:
            row["_both"] = both
        base.append({
            "start": seg["start"],
            "end": seg["end"],
            "clip": seg["clip"],
            "x": seg["x"],
            "both": both,
            "face": row,
            "box": face_box(row, crop, canvas["w"], canvas["h"]) if row else None,
            "active": speaker_of(row, float(crop["box_w"])),
        })

    takeovers = load_takeovers(Path(args.explain)) if pipeline.get("explain", {}).get("enabled") else []
    segments: list[dict] = []
    n = 0
    for seg in base:
        holes = [t for t in takeovers if t["end"] > seg["start"] and t["start"] < seg["end"]]
        for a, b in subtract(seg, holes):
            n += 1
            segments.append({
                "id": f"seg_{n}", "start": round(a, 3), "end": round(b, 3),
                "type": "talking_head", "clip": seg["clip"],
                "clip_offset": round(a - seg["start"], 3),
                "face": {"box": seg["box"], "active_speaker": seg["active"]}
                if seg["box"] else {"box": None, "active_speaker": seg["active"]},
                "punch_in": None,
            })
    for t in takeovers:
        covering = next((s for s in base if s["start"] <= t["start"] < s["end"]), None)
        n += 1
        segments.append({
            "id": f"seg_{n}", "start": t["start"], "end": t["end"],
            "type": "graphic_takeover", "graphic": t["graphic"],
            "payload": t["payload"],
            "pip": ({"clip": covering["clip"],
                     "clip_offset": round(t["start"] - covering["start"], 3),
                     # A "both" shot is a wide two-person frame letterboxed
                     # inside the portrait canvas. The detector's one median
                     # face can belong to the other speaker, so use the centred
                     # video-band fallback rather than crop to a stale face.
                     "face": {"box": None if covering["both"] else covering["box"],
                              "active_speaker": covering["active"]}}
                    if covering else None),
        })
    segments.sort(key=lambda s: s["start"])

    words = read_words(Path(pipeline.get("words", "")))
    emphasis = pipeline.get("emphasis", {})
    if emphasis.get("enabled") and words:
        es, ee = ct.money_line(words, float(pipeline["duration"]))
        scale = 1 + float(emphasis.get("punch", 0.08))
        for seg in segments:
            if seg["type"] != "talking_head":
                continue
            if seg["end"] > es and seg["start"] < ee:
                seg["punch_in"] = {
                    "start": round(max(seg["start"], es), 3),
                    "end": round(min(seg["end"], ee), 3),
                    "scale": round(scale, 4), "ease": "inout",
                }

    plan = {}
    if pipeline.get("graphics_plan") and Path(pipeline["graphics_plan"]).is_file():
        with open(pipeline["graphics_plan"], encoding="utf-8") as fh:
            plan = json.load(fh)
    caption_shadow = pipeline["fonts"]["caption"]["shadow"]
    cards = cards_from_plan(plan, caption_shadow) if plan else []

    timeline = {
        "canvas": canvas,
        "fonts": pipeline["fonts"],
        "audio": pipeline["audio"],
        "segments": segments,
        "explainer_profile": load_visual_profile(Path(args.explain)),
        "captions": captions(words, pipeline["caption_grouping"]),
        "cards": cards,
        "proofreader_log": plan.get("proofreader_log", []),
    }
    with open(out_path, "w", encoding="utf-8") as fh:
        json.dump(timeline, fh, indent=1)

    hooks = [c for c in cards if c["kind"] == "hook"]
    print(f"timeline: {out_path}")
    print(f"  canvas {canvas['w']}x{canvas['h']} @ {canvas['fps']}fps, "
          f"{canvas['duration_s']}s")
    print(f"  {len(segments)} segments, {len(read_manifest(clips / 'manifest.tsv'))} clips")
    print(f"  {len(timeline['captions'])} caption cues")
    print(f"  {len(cards)} cards")
    profile = timeline["explainer_profile"]
    print(f"  explainer profile: {profile.get('recommended', 'drawn')} "
          f"({profile.get('treatment', 'clean')}); rendered={profile.get('rendered', 'drawn')}")
    for card in hooks:
        print(f'  headline emphasis -> "{card.get("emphasis_word", "")}" '
              f'({card["text"]})')
    for seg in segments:
        if seg["type"] == "graphic_takeover":
            print(f"  takeover {seg['start']:.2f}-{seg['end']:.2f} {seg['graphic']}")


if __name__ == "__main__":
    main()
