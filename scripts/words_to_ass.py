#!/usr/bin/env python3
"""Build word-by-word "pop" captions (ASS) from per-word timings.

Usage: words_to_ass.py words.json out.ass

Each phrase of a few words is shown at once and the word being spoken is
highlighted. All settings come from environment variables so make_short.sh
can pass them straight through.
"""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import caption_text as ct  # noqa: E402  (same directory, no package here)

E = os.environ.get


def f(name: str, default: str) -> str:
    v = E(name)
    return default if v is None or v == "" else v


OUT_W = int(f("OUT_W", "1080"))
OUT_H = int(f("OUT_H", "1920"))
DUR = float(f("DUR", "60"))
FONT = f("FONT", "DejaVu Sans")
FONT_SIZE = int(f("FONT_SIZE", "80"))
PRIMARY = f("PRIMARY", "&H00FFFFFF")
HILITE = f("HILITE", "&H0000FFFF")  # active-word colour (BGR) - default yellow
OUTLINE_COLOR = f("OUTLINE_COLOR", "&H00000000")
BACK_COLOR = f("BACK_COLOR", "&H00000000")
BOLD = int(f("BOLD", "-1"))
OUTLINE = int(f("OUTLINE", "8"))
SHADOW = int(f("SHADOW", "0"))
# Phase-0 caption polish, shared with the Remotion Captions component.
CAPTION_TRACKING = int(f("CAPTION_TRACKING", "-1") or 0)
CAPTION_SHADOW = int(f("CAPTION_SHADOW", str(SHADOW)) or 0)
ALIGNMENT = int(f("ALIGNMENT", "2"))
MARGIN_V = int(f("MARGIN_V", "480"))
MARGIN_L = int(f("MARGIN_L", "60"))
MARGIN_R = int(f("MARGIN_R", "60"))
UPPERCASE = f("UPPERCASE", "1") == "1"
POP = float(f("POP_SCALE", "100"))  # active word scale in percent; >100 makes the line jiggle
MAX_WORDS = int(f("WORDS_PER_PHRASE", "6"))
MAX_CHARS = int(f("WORD_MAX_CHARS", "24"))
PAUSE = float(f("PHRASE_PAUSE", "0.35"))
EMPH_S = float(f("EMPHASIS_START", "0") or 0)
EMPH_E = float(f("EMPHASIS_END", "0") or 0)
EMPH_COLOR = f("EMPHASIS_COLOR", "&H0000FFFF")
EMPH_SIZE = int(f("EMPHASIS_SIZE", str(round(FONT_SIZE * 1.15))))
EMPH_OUTLINE = int(f("EMPHASIS_OUTLINE", str(OUTLINE + 1)))
EMPH_BOLD = int(f("EMPHASIS_BOLD", "-1"))
SENT_END = (".", "?", "!", "…")
CLAUSE_END = (",", ";", ":", "—", "–")


def ass_time(sec: float) -> str:
    sec = max(sec, 0.0)
    cs = int(round(sec * 100))
    h, cs = divmod(cs, 360000)
    m, cs = divmod(cs, 6000)
    s, cs = divmod(cs, 100)
    return f"{h}:{m:02}:{s:02}.{cs:02}"


def esc(text: str) -> str:
    return text.replace("\\", "\\\\").replace("{", "(").replace("}", ")")


def group(words: list[dict]) -> list[list[dict]]:
    return ct.phrases(words, MAX_WORDS, MAX_CHARS, PAUSE)


def fit_tag(texts: list[str], size: int) -> str:
    """Shrink the font if the longest line would run past the safe width."""
    usable = OUT_W - MARGIN_L - MARGIN_R
    longest = max(len(line) for line in ct.wrap_lines(texts, MAX_CHARS))
    width = longest * size * 0.70  # ~ bold DejaVu capitals
    if width <= usable:
        return ""
    return f"{{\\fs{max(24, int(size * usable / width))}}}"


def render_phrase(texts: list[str], active: int, hilite: str, base: str, size: int) -> str:
    cut = ct.wrap_cut(texts, MAX_CHARS)
    parts = []
    for i, t in enumerate(texts):
        if i == active:
            if POP == 100:
                parts.append(f"{{\\1c{hilite}}}{t}{{\\1c{base}}}")
            else:
                parts.append(
                    f"{{\\1c{hilite}\\fscx{POP:g}\\fscy{POP:g}}}{t}{{\\1c{base}\\fscx100\\fscy100}}"
                )
        else:
            parts.append(t)
        if cut is not None and i + 1 == cut:
            parts.append("\\N")
    joined = " ".join(parts).replace(" \\N ", "\\N")
    return fit_tag(texts, size) + joined


def main() -> None:
    src, dst = sys.argv[1], sys.argv[2]
    with open(src, encoding="utf-8") as fh:
        words = json.load(fh)
    words = [w for w in words if w.get("w", "").strip() and w["s"] < DUR and w["e"] > 0]
    words = ct.normalize(words)
    for w in words:
        w["w"] = esc(w["w"].upper() if UPPERCASE else w["w"])
        w["s"] = max(0.0, w["s"])
        w["e"] = min(DUR, w["e"])

    lines = [
        "[Script Info]",
        "ScriptType: v4.00+",
        f"PlayResX: {OUT_W}",
        f"PlayResY: {OUT_H}",
        "WrapStyle: 2",
        "ScaledBorderAndShadow: yes",
        "",
        "[V4+ Styles]",
        "Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, "
        "Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, "
        "Shadow, Alignment, MarginL, MarginR, MarginV, Encoding",
        f"Style: Default,{FONT},{FONT_SIZE},{PRIMARY},&H000000FF,{OUTLINE_COLOR},{BACK_COLOR},"
        f"{BOLD},0,0,0,100,100,{CAPTION_TRACKING},0,1,{OUTLINE},{CAPTION_SHADOW},{ALIGNMENT},{MARGIN_L},{MARGIN_R},{MARGIN_V},1",
        f"Style: Emphasis,{FONT},{EMPH_SIZE},{PRIMARY},&H000000FF,{OUTLINE_COLOR},{BACK_COLOR},"
        f"{EMPH_BOLD},0,0,0,100,100,{CAPTION_TRACKING},0,1,{EMPH_OUTLINE},{CAPTION_SHADOW},{ALIGNMENT},{MARGIN_L},{MARGIN_R},{MARGIN_V},1",
        "",
        "[Events]",
        "Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text",
    ]

    def emit(a: float, b: float, texts: list[str], active: int) -> None:
        if b - a < 0.02:
            return
        has_emph = EMPH_E > EMPH_S
        pieces = [(a, b, False)]
        if has_emph:
            pieces = []
            for lo, hi, emph in ((a, min(b, EMPH_S), False), (max(a, EMPH_S), min(b, EMPH_E), True), (max(a, EMPH_E), b, False)):
                if hi > lo:
                    pieces.append((lo, hi, emph))
        for lo, hi, emph in pieces:
            style = "Emphasis" if emph else "Default"
            hilite = EMPH_COLOR if emph else HILITE
            text = render_phrase(texts, active, hilite, PRIMARY, EMPH_SIZE if emph else FONT_SIZE)
            lines.append(f"Dialogue: 0,{ass_time(lo)},{ass_time(hi)},{style},,0,0,0,,{text}")

    phrases = group(words)
    for pi, phrase in enumerate(phrases):
        texts = [w["w"] for w in phrase]
        phrase_end = phrase[-1]["e"] + 0.2  # linger briefly after the last word
        if pi + 1 < len(phrases):
            phrase_end = min(phrase_end, phrases[pi + 1][0]["s"])  # never overlap the next phrase
        # One keyword stays lit per group: the spoken word while it is a real
        # word, otherwise the group's keyword, so "the" is never the yellow one.
        key = ct.keyword_index(phrase)
        for i, w in enumerate(phrase):
            start = w["s"]
            end = phrase[i + 1]["s"] if i + 1 < len(phrase) else phrase_end
            active = i if not ct.is_stopword(phrase[i]["w"]) else key
            emit(start, min(end, DUR), texts, active)

    with open(dst, "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines) + "\n")
    n = sum(1 for l in lines if l.startswith("Dialogue:"))
    print(f"wrote {dst}: {n} caption events from {len(words)} words", file=sys.stderr)


if __name__ == "__main__":
    main()
