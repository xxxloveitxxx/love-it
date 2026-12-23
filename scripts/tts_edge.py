#!/usr/bin/env python3
"""Optional faceless narration with edge-tts and WordBoundary timings.

This path is deliberately separate from the podcast pipeline. It writes
voice.mp3, words.json and timings.json; emit_timeline.py then builds the same
whiteboard timeline from those timings instead of Whisper. No source video
and no talking-head segments are involved.

Usage:
    scripts/tts_edge.py --text "..." --voice en-US-AndrewNeural --out clips/tts
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
from pathlib import Path


def _boundary(chunk: dict) -> dict | None:
    try:
        start = float(chunk["offset"]) / 10_000_000.0
        end = start + float(chunk["duration"]) / 10_000_000.0
    except (KeyError, TypeError, ValueError):
        return None
    text = str(chunk.get("text", "")).strip()
    if not text:
        return None
    return {"w": text, "s": round(start, 3), "e": round(max(start + 0.04, end), 3)}


async def synth(text: str, voice: str, out: Path) -> dict:
    try:
        import edge_tts
    except ImportError as exc:  # pragma: no cover - depends on the runner
        raise SystemExit("TTS=edge needs edge-tts: pip install edge-tts") from exc
    out.mkdir(parents=True, exist_ok=True)
    audio = out / "voice.mp3"
    words: list[dict] = []
    communicate = edge_tts.Communicate(text, voice)
    with open(audio, "wb") as fh:
        async for chunk in communicate.stream():
            if chunk.get("type") == "audio":
                fh.write(chunk.get("data", b""))
            elif chunk.get("type") == "WordBoundary":
                row = _boundary(chunk)
                if row:
                    words.append(row)
    if not words:
        raise SystemExit("edge-tts produced no WordBoundary timings")
    duration = max(row["e"] for row in words)
    payload = {"voice": voice, "audio": str(audio), "duration_s": round(duration, 3),
               "words": words}
    (out / "timings.json").write_text(json.dumps(payload, indent=1), encoding="utf-8")
    (out / "words.json").write_text(json.dumps(words, indent=1), encoding="utf-8")
    print(f"tts: {len(words)} word boundaries, {duration:.2f}s -> {out}", flush=True)
    return payload


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    text = os.environ.get("TTS_TEXT", "")
    ap.add_argument("--text", default=text)
    ap.add_argument("--voice", default=os.environ.get("TTS_VOICE", "en-US-AndrewNeural"))
    ap.add_argument("--out", default="clips/tts")
    args = ap.parse_args()
    if not args.text.strip():
        raise SystemExit("tts_edge.py needs --text or TTS_TEXT")
    asyncio.run(synth(args.text.strip(), args.voice, Path(args.out)))


if __name__ == "__main__":
    main()
