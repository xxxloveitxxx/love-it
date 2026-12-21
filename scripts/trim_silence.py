#!/usr/bin/env python3
"""Plan a dead-air and filler trim from word timings.

Usage: trim_silence.py words.json plan.json

Decides which parts of the clip to keep: pauses longer than MIN_PAUSE are cut
down to TRIM_PAD on each side, and filler words ("um", "uh", ...) are dropped
along with the silence around them.

Writes plan.json:
  {"keeps": [[a, b], ...],     clip-relative ranges to keep
   "duration": 33.6,           length after trimming
   "cuts": 23, "removed": 7.6, stats for the log
   "words": [...],             word timings remapped to the new timeline
   "emphasis": [s, e] | null}  emphasis window remapped, if one was set

Env: DUR, FPS, MIN_PAUSE, TRIM_PAD, MIN_CUT, FILLERS (comma separated),
     SHOTS_IN / SHOTS_OUT (optional shot map to remap),
     EMPHASIS_START / EMPHASIS_END (0 0 = no emphasis window)
"""
from __future__ import annotations

import json
import os
import sys

E = os.environ.get

DUR = float(E("DUR", "0") or 0)
FPS = float(E("FPS", "30") or 30)
MIN_PAUSE = float(E("MIN_PAUSE", "0.4") or 0.4)
PAD = float(E("TRIM_PAD", "0.05") or 0.05)
MIN_CUT = float(E("MIN_CUT", "0.08") or 0.08)
FILLERS = {
    w.strip().lower()
    for w in (E("FILLERS") or "um,umm,uh,uhh,uhm,erm,er,hmm,hm,mm,mmm,mhm").split(",")
    if w.strip()
}
SHOTS_IN = E("SHOTS_IN") or ""
SHOTS_OUT = E("SHOTS_OUT") or ""
EMPH_S = float(E("EMPHASIS_START", "0") or 0)
EMPH_E = float(E("EMPHASIS_END", "0") or 0)

PUNCT = ".,!?;:…—–\"'()[]"


def norm(text: str) -> str:
    return text.strip().strip(PUNCT).lower()


def fail(msg: str) -> None:
    print(f"error: {msg}", file=sys.stderr)
    sys.exit(2)


def main() -> None:
    src, dst = sys.argv[1], sys.argv[2]
    if DUR <= 0:
        fail("DUR must be set")
    if FPS <= 0:
        fail("FPS must be positive")
    if MIN_PAUSE <= 0 or PAD < 0 or MIN_CUT < 0:
        fail("MIN_PAUSE must be > 0; TRIM_PAD and MIN_CUT must be >= 0")

    with open(src, encoding="utf-8") as fh:
        raw = json.load(fh)

    words = []
    for w in raw:
        if not w.get("w", "").strip():
            continue
        s, e = max(0.0, float(w["s"])), min(DUR, float(w["e"]))
        if e <= s or s >= DUR:
            continue
        words.append({"w": w["w"].strip(), "s": s, "e": e})
    words.sort(key=lambda w: w["s"])
    if not words:
        fail("no word timings to trim against")

    fillers = [norm(w["w"]) in FILLERS for w in words]
    speech = [(w["s"], w["e"]) for w, f in zip(words, fillers) if not f]
    if not speech:
        fail("every word looks like a filler; nothing to keep")

    def filler_between(a: float, b: float) -> bool:
        return any(f and w["s"] < b and w["e"] > a for w, f in zip(words, fillers))

    # Keep natural pauses shorter than MIN_PAUSE, but never bridge a filler.
    spans: list[list[float]] = []
    for s, e in speech:
        if spans and s - spans[-1][1] <= MIN_PAUSE and not filler_between(spans[-1][1], s):
            spans[-1][1] = max(spans[-1][1], e)
        else:
            spans.append([s, e])

    # Pad each span, and only cut gaps that are actually worth cutting.
    keeps: list[list[float]] = []
    for s, e in spans:
        lo, hi = max(0.0, s - PAD), min(DUR, e + PAD)
        if not keeps:
            keeps.append([lo, hi])
            continue
        cut = lo - keeps[-1][1]
        if cut < MIN_CUT:
            keeps[-1][1] = max(keeps[-1][1], hi)
        else:
            keeps.append([lo, hi])

    # Cut on frame boundaries so audio and video pieces line up exactly.
    snapped: list[list[float]] = []
    for lo, hi in keeps:
        lo, hi = round(lo * FPS) / FPS, round(hi * FPS) / FPS
        if snapped and lo < snapped[-1][1]:
            lo = snapped[-1][1]
        if hi - lo <= 1 / FPS:
            if snapped:
                snapped[-1][1] = max(snapped[-1][1], hi)
            continue
        snapped.append([lo, hi])
    keeps = snapped
    if not keeps:
        fail("trimming removed the whole clip")

    starts: list[float] = []
    total = 0.0
    for lo, hi in keeps:
        starts.append(total)
        total += hi - lo
    total = round(total, 3)

    def map_point(x: float) -> float:
        for (lo, hi), off in zip(keeps, starts):
            if x < lo:
                return off
            if x <= hi:
                return off + (x - lo)
        return total

    def map_span(a: float, b: float) -> tuple[float, float] | None:
        for (lo, hi), off in zip(keeps, starts):
            if b > lo and a < hi:
                return off + (max(a, lo) - lo), off + (min(b, hi) - lo)
        return None

    words_out = []
    dropped = 0
    for w, f in zip(words, fillers):
        if f:
            dropped += 1
            continue
        seg = map_span(w["s"], w["e"])
        if seg is None:
            continue
        s, e = seg
        if e - s < 0.04:
            e = min(total, s + 0.04)
        words_out.append({"w": w["w"], "s": round(s, 3), "e": round(e, 3)})

    emphasis = None
    if EMPH_E > EMPH_S:
        emphasis = [round(map_point(EMPH_S), 3), round(map_point(EMPH_E), 3)]

    plan = {
        "keeps": [[round(a, 3), round(b, 3)] for a, b in keeps],
        "duration": total,
        "cuts": max(0, len(keeps) - 1),
        "removed": round(DUR - total, 3),
        "words": words_out,
        "emphasis": emphasis,
    }
    with open(dst, "w", encoding="utf-8") as fh:
        json.dump(plan, fh)

    # Words for the caption builder, in the new timeline.
    words_path = os.path.splitext(dst)[0] + ".words.json"
    with open(words_path, "w", encoding="utf-8") as fh:
        json.dump(words_out, fh)

    if SHOTS_IN and SHOTS_OUT:
        remapped = []
        with open(SHOTS_IN, encoding="utf-8") as fh:
            for line in fh:
                p = line.split()
                if len(p) < 3 or line.lstrip().startswith("#"):
                    continue
                try:
                    a, b = float(p[0]), float(p[1])
                except ValueError:
                    continue
                x = p[2]
                for (lo, hi), off in zip(keeps, starts):
                    s, e = max(a, lo), min(b, hi)
                    if e - s <= 0.001:
                        continue
                    na, nb = off + (s - lo), off + (e - lo)
                    if remapped and remapped[-1][2] == x and abs(remapped[-1][1] - na) < 0.05:
                        remapped[-1][1] = nb
                    else:
                        remapped.append([na, nb, x])
        with open(SHOTS_OUT, "w", encoding="utf-8") as fh:
            for a, b, x in remapped:
                fh.write(f"{a:.2f} {b:.2f} {x}\n")

    print(
        f"trimmed {DUR:.2f}s -> {total:.2f}s "
        f"(-{DUR - total:.2f}s, {len(keeps)} kept ranges, {dropped} fillers dropped)",
        file=sys.stderr,
    )


if __name__ == "__main__":
    main()
