#!/usr/bin/env python3
"""Transcribe a 16 kHz mono WAV with faster-whisper.

Usage: transcribe.py audio.wav captions.srt

Writes two files:
  captions.srt         short, word-aligned caption cues (for the classic presets)
  captions.words.json  per-word timings: [{"w": "Hello", "s": 0.12, "e": 0.40}, ...]
                       (for the word-by-word "pop" captions)

Env: WHISPER_MODEL (default small), WHISPER_LANGUAGE (default en, or auto),
     WHISPER_BEAM (default 5; 1 is roughly twice as fast and is what the
     whole-source selection pass uses, since it only needs to be readable),
     CUE_MAX_CHARS (default 40), CUE_MAX_GAP (default 0.45 seconds)
"""
import json
import os
import sys
import wave

import numpy as np
from faster_whisper import WhisperModel

SENTENCE_END = (".", "?", "!", "…")
CLAUSE_END = (",", ";", ":", "—", "–")


def read_wav(path: str) -> np.ndarray:
    with wave.open(path, "rb") as wav:
        if wav.getnchannels() != 1 or wav.getsampwidth() != 2 or wav.getframerate() != 16000:
            raise SystemExit("expected 16 kHz mono 16-bit WAV")
        frames = wav.readframes(wav.getnframes())
    return np.frombuffer(frames, dtype=np.int16).astype(np.float32) / 32768.0


def timestamp(seconds: float) -> str:
    total_ms = int(round(max(seconds, 0.0) * 1000))
    hours, total_ms = divmod(total_ms, 3_600_000)
    minutes, total_ms = divmod(total_ms, 60_000)
    secs, millis = divmod(total_ms, 1_000)
    return f"{hours:02}:{minutes:02}:{secs:02},{millis:03}"


def collect_words(segments) -> list[dict]:
    """Flatten segments into words, repairing zero/negative-length timings."""
    words: list[dict] = []
    for segment in segments:
        for w in segment.words or []:
            raw = w.word
            text = raw.strip()
            if not text:
                continue
            # Whisper splits "9:30 p.m." into " 9", ".30", " p", ".m.?": a
            # token with no leading space is the tail of the word before it.
            # Left alone the captions read "9 .30 p .m.".
            if words and not raw.startswith(" "):
                words[-1]["w"] += text
                words[-1]["e"] = float(w.end)
                continue
            words.append({"w": text, "s": float(w.start), "e": float(w.end)})
    for i, w in enumerate(words):
        nxt = words[i + 1]["s"] if i + 1 < len(words) else None
        if w["e"] <= w["s"]:
            w["e"] = w["s"] + 0.12
        if nxt is not None and w["e"] > nxt:
            w["e"] = max(w["s"] + 0.04, nxt)
    return words


def build_cues(words: list[dict], max_chars: int, max_gap: float) -> list[dict]:
    """Group words into caption cues using real word timings.

    A cue ends at sentence punctuation, at a long pause, or when it is full.
    Clause punctuation ends a cue once it is reasonably long, so cues read
    like natural phrases instead of arbitrary character-count chops.
    """
    cues: list[list[dict]] = []
    cur: list[dict] = []
    for i, w in enumerate(words):
        cur.append(w)
        chars = len(" ".join(x["w"] for x in cur))
        nxt = words[i + 1] if i + 1 < len(words) else None
        gap = (nxt["s"] - w["e"]) if nxt else 0.0
        would_overflow = nxt is not None and chars + 1 + len(nxt["w"]) > max_chars
        if would_overflow and nxt is not None:
            # Don't strand a single word on its own cue: if the next word
            # closes the sentence (or the clip), let this cue run slightly long.
            after = words[i + 2] if i + 2 < len(words) else None
            closes = nxt["w"].endswith(SENTENCE_END) or after is None or (after["s"] - nxt["e"]) > max_gap
            if closes and chars + 1 + len(nxt["w"]) <= max_chars * 1.25:
                would_overflow = False
        end = (
            nxt is None
            or w["w"].endswith(SENTENCE_END)
            or gap > max_gap
            or would_overflow
            or (w["w"].endswith(CLAUSE_END) and chars >= max_chars * 0.4)
        )
        if end:
            cues.append(cur)
            cur = []
    out = []
    for i, cue in enumerate(cues):
        start = cue[0]["s"]
        end = cue[-1]["e"]
        nxt_start = cues[i + 1][0]["s"] if i + 1 < len(cues) else None
        hold = end + 0.15  # keep text up a hair after the last word
        if nxt_start is not None:
            hold = min(hold, nxt_start)
        out.append({"s": start, "e": max(hold, start + 0.2), "text": " ".join(x["w"] for x in cue)})
    return out


def main() -> None:
    audio = sys.argv[1] if len(sys.argv) > 1 else "audio.wav"
    output = sys.argv[2] if len(sys.argv) > 2 else "captions.srt"
    words_out = os.path.splitext(output)[0] + ".words.json"
    model_name = os.environ.get("WHISPER_MODEL", "small")
    language = os.environ.get("WHISPER_LANGUAGE", "en").strip()
    beam = int(os.environ.get("WHISPER_BEAM", "5"))
    max_chars = int(os.environ.get("CUE_MAX_CHARS", "40"))
    max_gap = float(os.environ.get("CUE_MAX_GAP", "0.45"))

    model = WhisperModel(
        model_name,
        device="cpu",
        compute_type="int8",
        cpu_threads=min(4, os.cpu_count() or 1),
    )
    audio_data = read_wav(audio)
    segments, info = model.transcribe(
        audio_data,
        language=None if language in ("", "auto") else language,
        beam_size=beam,
        word_timestamps=True,
        # VAD stops Whisper from inventing text over music/silence.
        vad_filter=True,
        vad_parameters={"min_silence_duration_ms": 300, "speech_pad_ms": 120},
        # Prevents one bad guess from snowballing into repeated phrases.
        condition_on_previous_text=False,
        # Podcasts are mostly continuous speech; skip very low-confidence junk.
        no_speech_threshold=0.6,
    )

    words = collect_words(segments)
    cues = build_cues(words, max_chars, max_gap)

    with open(output, "w", encoding="utf-8") as f:
        for n, cue in enumerate(cues, 1):
            f.write(f"{n}\n{timestamp(cue['s'])} --> {timestamp(cue['e'])}\n{cue['text']}\n\n")
    with open(words_out, "w", encoding="utf-8") as f:
        json.dump([{"w": w["w"], "s": round(w["s"], 3), "e": round(w["e"], 3)} for w in words], f)

    print(
        f"transcribed {len(words)} words, {len(cues)} cues; language={info.language}",
        file=sys.stderr,
    )
    if not words:
        print("warning: no speech detected; captions will be empty", file=sys.stderr)


if __name__ == "__main__":
    main()
