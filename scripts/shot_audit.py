#!/usr/bin/env python3
"""Build a shot-by-shot visual review artifact from a rendered short.

This is a lightweight adaptation of ReelMimic's per-shot review/evidence idea.
It does not claim to judge visual quality automatically: it extracts three
representative frames per timeline segment and packages them with timestamps
so a reviewer can inspect every shot without scrubbing the whole video.
"""
from __future__ import annotations

import argparse
import json
import subprocess
from pathlib import Path
from typing import Any

from PIL import Image, ImageDraw, ImageFont

SAMPLES = (0.2, 0.5, 0.8)
CELL_W = 360
CELL_H = 640
HEADER_H = 38


def _number(value: Any) -> float | None:
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    return result if result == result else None


def _scene_title(segment: dict[str, Any]) -> str:
    payload = segment.get("payload")
    if isinstance(payload, dict):
        scene = payload.get("scene", payload)
        if isinstance(scene, dict):
            return str(scene.get("title") or scene.get("kicker") or "")
    return str(segment.get("title") or segment.get("graphic") or "")


def build_shot_specs(timeline: dict[str, Any]) -> list[dict[str, Any]]:
    """Normalize timeline segments and choose safe interior sample times."""
    specs: list[dict[str, Any]] = []
    segments = timeline.get("segments")
    if not isinstance(segments, list):
        return specs

    for index, segment in enumerate(segments, start=1):
        if not isinstance(segment, dict):
            continue
        start, end = _number(segment.get("start")), _number(segment.get("end"))
        if start is None or end is None or end <= start:
            continue
        duration = end - start
        specs.append({
            "index": index,
            "id": str(segment.get("id") or f"segment-{index:02d}"),
            "type": str(segment.get("type") or "unknown"),
            "start": round(start, 3),
            "end": round(end, 3),
            "title": _scene_title(segment),
            "sample_times": [
                round(start + duration * fraction, 3) for fraction in SAMPLES
            ],
        })
    return specs


def _font() -> ImageFont.ImageFont:
    for candidate in (
        "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
        "/usr/share/fonts/truetype/liberation2/LiberationSans-Regular.ttf",
    ):
        try:
            return ImageFont.truetype(candidate, 18)
        except OSError:
            pass
    return ImageFont.load_default()


def _extract(video: Path, timestamp: float, destination: Path, ffmpeg: str) -> None:
    command = [
        ffmpeg, "-hide_banner", "-loglevel", "error", "-y",
        "-ss", f"{timestamp:.3f}", "-i", str(video),
        "-frames:v", "1", "-vf",
        f"scale={CELL_W}:{CELL_H}:force_original_aspect_ratio=decrease,"
        f"pad={CELL_W}:{CELL_H}:(ow-iw)/2:(oh-ih)/2",
        "-q:v", "3", str(destination),
    ]
    subprocess.run(command, check=True, capture_output=True, text=True)


def create_contact_sheet(
    video: Path, specs: list[dict[str, Any]], outdir: Path, ffmpeg: str = "ffmpeg"
) -> dict[str, Any]:
    outdir.mkdir(parents=True, exist_ok=True)
    font = _font()
    rows: list[list[tuple[Path, str]]] = []
    for shot in specs:
        row: list[tuple[Path, str]] = []
        for sample_index, timestamp in enumerate(shot["sample_times"], start=1):
            frame_path = outdir / f"shot-{shot['index']:02d}-frame-{sample_index}.jpg"
            _extract(video, timestamp, frame_path, ffmpeg)
            label = f"{shot['id']} | {shot['type']} | {timestamp:.2f}s"
            row.append((frame_path, label))
        rows.append(row)

    if not rows:
        sheet = Image.new("RGB", (CELL_W, CELL_H + HEADER_H), "#171717")
        ImageDraw.Draw(sheet).text((16, 16), "No valid timeline segments", fill="white", font=font)
    else:
        sheet = Image.new(
            "RGB", (CELL_W * 3, (CELL_H + HEADER_H) * len(rows)), "#101014"
        )
        draw = ImageDraw.Draw(sheet)
        for row_index, row in enumerate(rows):
            for col_index, (frame_path, label) in enumerate(row):
                x = col_index * CELL_W
                y = row_index * (CELL_H + HEADER_H)
                draw.rectangle((x, y, x + CELL_W, y + HEADER_H), fill="#24242b")
                draw.text((x + 10, y + 10), label[:48], fill="white", font=font)
                with Image.open(frame_path) as frame:
                    sheet.paste(frame.convert("RGB"), (x, y + HEADER_H))

    contact_path = outdir / "shot-audit.jpg"
    sheet.save(contact_path, quality=88, optimize=True)
    result = {
        "status": "ready_for_visual_review",
        "video": str(video),
        "shot_count": len(specs),
        "sample_count": sum(len(s["sample_times"]) for s in specs),
        "shots": specs,
        "contact_sheet": str(contact_path),
        "note": (
            "Representative frames only. This artifact does not automatically "
            "approve a shot; inspect the frames and the rendered video."
        ),
    }
    (outdir / "shot-audit.json").write_text(
        json.dumps(result, indent=2) + "\n", encoding="utf-8"
    )
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--video", required=True, type=Path)
    parser.add_argument("--timeline", required=True, type=Path)
    parser.add_argument("--outdir", default=Path("shot-audit"), type=Path)
    parser.add_argument("--ffmpeg", default="ffmpeg")
    args = parser.parse_args()

    timeline = json.loads(args.timeline.read_text(encoding="utf-8"))
    specs = build_shot_specs(timeline)
    result = create_contact_sheet(args.video, specs, args.outdir, args.ffmpeg)
    print(
        f"shot audit: {result['shot_count']} segments, "
        f"{result['sample_count']} frames -> {result['contact_sheet']}"
    )


if __name__ == "__main__":
    main()
