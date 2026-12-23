#!/usr/bin/env python3
"""Emit the Python -> JSON -> Remotion contract for a short.

Usage:
    scripts/emit_timeline.py --src video.mp4 --start 0 --end 18.35 \
        --title "Stop waiting until things improve to be happy" \
        --out timeline.json --clips-dir clips

The Python pipeline still owns every decision: YuNet face detection, the
face-following crop, active-speaker selection, Whisper cues, caption
grouping, the proofreader and the graphics plan. This script runs that
pipeline through make_short.sh (TIMELINE_OUT stops it before the ASS overlay),
then folds the results into timeline.json. Remotion is only the canvas: it
reads coordinates and decisions and never runs ONNX or per-frame detection.

Pass --words to reuse an existing transcript; otherwise the script extracts
a 16 kHz WAV and runs scripts/transcribe.py. `--tts edge` is the isolated
faceless path: it reads --script/TTS_TEXT, synthesizes narration with edge-tts,
and emits one whiteboard takeover with no source video or talking heads.
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(HERE))
import caption_text as ct  # noqa: E402
import graphics_plan  # noqa: E402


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
        start = round(float(span["start"]), 3)
        end = round(float(span["end"]), 3)
        graphic, whiteboard = graphics_plan.takeover_graphic(kind, payload, start, end)
        if whiteboard is not None:
            payload = whiteboard
        out.append({
            "start": start,
            "end": end,
            "graphic": graphic,
            "payload": payload,
        })
    return sorted(out, key=lambda s: s["start"])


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


def emit_tts_timeline(args) -> None:
    """Faceless whiteboard: edge-tts words -> the same whiteboard payload."""
    script = str(args.script or "").strip()
    if not script:
        raise SystemExit("TTS=edge needs --script or TTS_TEXT")
    clips = Path(args.clips_dir)
    clips.mkdir(parents=True, exist_ok=True)
    tts_dir = clips / "tts"
    tts_file = tts_dir / "timings.json"
    script_file = tts_dir / "script.txt"
    cached = (tts_file.is_file() and script_file.is_file()
              and script_file.read_text(encoding="utf-8").strip() == script)
    if not cached:
        run([sys.executable, str(HERE / "tts_edge.py"), "--text", script,
             "--voice", args.voice, "--out", str(tts_dir)])
        script_file.write_text(script, encoding="utf-8")
    with open(tts_file, encoding="utf-8") as fh:
        tts = json.load(fh)
    words = read_words(tts_dir / "words.json")
    if not words:
        raise SystemExit("TTS=edge produced no words")
    duration = max(0.5, round(float(tts.get("duration_s", words[-1]["e"])) + 0.4, 3))
    title = str(args.title or "").strip() or " ".join(w["w"] for w in words[:8])
    title = ct.clean_text(title)
    title_wrapped = title_lines(title)
    groups = ct.phrases(words, 7, 36, 0.4)
    if len(groups) < 2:
        groups = [words[:max(1, len(words) // 2)], words[max(1, len(words) // 2):]]
    steps = []
    for group in groups[:4]:
        if not group:
            continue
        steps.append({"at": round(float(group[0]["s"]), 3),
                      "text": ct.clean_text(" ".join(w["w"] for w in group))})
    scene = {"type": "flow", "kicker": "WHITEBOARD", "title": title,
             "title_lines": title_wrapped, "steps": steps}
    payload = graphics_plan.whiteboard_payload(scene, 0.0, duration)
    if not payload:
        raise SystemExit("TTS=edge could not build a whiteboard scene")
    audio = {
        "voice": str(tts.get("audio") or tts_dir / "voice.mp3"),
        "music": {"src": "", "gain_db": None, "duck": False},
        "sfx": False,
        "whiteboard_sfx": os.environ.get("WHITEBOARD_SFX", "on").strip().lower() != "off",
        "whiteboard_music": "sfx/pluck.wav",
    }
    fonts = {
        "headline_sans": {"family": "Inter", "src": "fonts/Inter-Bold.ttf",
                          "tracking": -2, "font_scale": 0.828},
        "headline_hand": {"family": "Caveat", "src": "fonts/Caveat.ttf", "scale": 1.28},
        "caption": {"family": "Inter", "src": "fonts/Inter-Bold.ttf", "tracking": -1,
                    "font_scale": 0.828, "size": 64, "outline": 5, "margin_v": 225,
                    "wrap_chars": 24, "shadow": {"depth": 2, "color": "#000000"}},
    }
    timeline = {
        "canvas": {"w": 1080, "h": 1920, "fps": 30, "duration_s": duration},
        "fonts": fonts,
        "audio": audio,
        "segments": [{"id": "seg_1", "start": 0.0, "end": duration,
                      "type": "graphic_takeover", "graphic": "whiteboard",
                      "payload": payload, "pip": None}],
        "captions": captions(words, {"max_words": 6, "max_chars": 24, "pause": 0.35}),
        "cards": [],
        "proofreader_log": [],
    }
    out_path = Path(args.out)
    with open(out_path, "w", encoding="utf-8") as fh:
        json.dump(timeline, fh, indent=1)
    print(f"tts timeline: {out_path}")
    print(f"  {duration:.2f}s, {len(words)} words, {len(timeline['captions'])} caption cues")
    print(f"  whiteboard: {len(payload.get('paths', []))} paths")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--src", default="")
    ap.add_argument("--start", type=float, default=0.0)
    ap.add_argument("--end", type=float)
    ap.add_argument("--words")
    ap.add_argument("--srt")
    ap.add_argument("--title", default=os.environ.get("GRAPHICS_TITLE", ""))
    ap.add_argument("--out", default="timeline.json")
    ap.add_argument("--clips-dir", default="clips")
    ap.add_argument("--explain", default=os.environ.get("EXPLAIN_OUT", "explain.json"))
    ap.add_argument("--takeover-style",
                    default=os.environ.get("TAKEOVER_STYLE", "auto"),
                    choices=("auto", "flowchart", "gauge", "whiteboard"),
                    help="whiteboard selection: auto|flowchart|gauge|whiteboard")
    ap.add_argument("--tts", default=os.environ.get("TTS", "off"),
                    choices=("off", "edge"),
                    help="faceless narration: off|edge (edge needs edge-tts)")
    ap.add_argument("--script", default=os.environ.get("TTS_TEXT", ""))
    ap.add_argument("--voice", default=os.environ.get("TTS_VOICE", "en-US-AndrewNeural"))
    args = ap.parse_args()
    os.environ["TAKEOVER_STYLE"] = args.takeover_style

    if args.tts == "edge":
        emit_tts_timeline(args)
        return

    if not args.src:
        raise SystemExit("--src is required unless TTS=edge")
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
        "TRIM_SILENCE": "0",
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
    run(["bash", str(ROOT / "make_short.sh")], env=env)

    pipeline_path = clips / "pipeline.json"
    if not pipeline_path.is_file():
        raise SystemExit("make_short.sh did not write clips/pipeline.json")
    with open(pipeline_path, encoding="utf-8") as fh:
        pipeline = json.load(fh)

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
                     "face": {"box": covering["box"],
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

    audio = dict(pipeline["audio"])
    audio["whiteboard_sfx"] = os.environ.get("WHITEBOARD_SFX", "on").strip().lower() != "off"
    audio["whiteboard_music"] = "sfx/pluck.wav" if audio["whiteboard_sfx"] else None
    timeline = {
        "canvas": canvas,
        "fonts": pipeline["fonts"],
        "audio": audio,
        "segments": segments,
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
    for card in hooks:
        print(f'  headline emphasis -> "{card.get("emphasis_word", "")}" '
              f'({card["text"]})')
    for seg in segments:
        if seg["type"] == "graphic_takeover":
            extra = ""
            if seg["graphic"] == "whiteboard":
                payload = seg.get("payload", {})
                extra = (f" ({len(payload.get('paths', []))} paths, "
                         f"{len(payload.get('cutouts', []))} cutouts)")
            print(f"  takeover {seg['start']:.2f}-{seg['end']:.2f} "
                  f"{seg['graphic']}{extra}")


if __name__ == "__main__":
    main()
