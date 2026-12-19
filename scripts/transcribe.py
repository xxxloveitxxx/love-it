#!/usr/bin/env python3
import os
import sys
import wave

import numpy as np
from faster_whisper import WhisperModel


def read_wav(path: str) -> np.ndarray:
    with wave.open(path, "rb") as wav:
        if wav.getnchannels() != 1 or wav.getsampwidth() != 2 or wav.getframerate() != 16000:
            raise SystemExit("expected 16 kHz mono 16-bit WAV")
        frames = wav.readframes(wav.getnframes())
    return np.frombuffer(frames, dtype=np.int16).astype(np.float32) / 32768.0


def timestamp(seconds: float) -> str:
    total_ms = int(round(seconds * 1000))
    hours, total_ms = divmod(total_ms, 3_600_000)
    minutes, total_ms = divmod(total_ms, 60_000)
    secs, millis = divmod(total_ms, 1_000)
    return f"{hours:02}:{minutes:02}:{secs:02},{millis:03}"


def main() -> None:
    audio = sys.argv[1] if len(sys.argv) > 1 else "audio.wav"
    output = sys.argv[2] if len(sys.argv) > 2 else "captions.srt"
    model_name = os.environ.get("WHISPER_MODEL", "small")
    language = os.environ.get("WHISPER_LANGUAGE", "en").strip()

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
        beam_size=5,
        vad_filter=False,
    )

    count = 0
    with open(output, "w", encoding="utf-8") as f:
        for segment in segments:
            text = segment.text.strip()
            if not text:
                continue
            count += 1
            f.write(
                f"{count}\n"
                f"{timestamp(segment.start)} --> {timestamp(segment.end)}\n"
                f"{text}\n\n"
            )

    print(f"transcribed {count} segments; language={info.language}", file=sys.stderr)


if __name__ == "__main__":
    main()
