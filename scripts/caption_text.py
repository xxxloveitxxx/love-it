"""The one place transcript words become caption and overlay text.

Both the caption renderer (words_to_ass.py) and the graphics planner
(graphics_plan.py) import this, so a time that reads "9:30" on a caption card
reads "9:30" in the number card too, and neither has to guess at the other's
formatting.

Whisper emits clock times as separate tokens with their own leading spaces
(" 9", " .30", " p", ".m."), which is where "9 .30 p .m." comes from. The
normalizer repairs that, then grouping keeps a phrase together instead of
cutting every three words.
"""
from __future__ import annotations

import re

SENT_END = (".", "?", "!", "…")
CLAUSE_END = (",", ";", ":", "—", "–")
OPEN_END = ("(", "[", "«", "“", "\"")

# Words that must never be the yellow one: highlighting "the" says nothing.
STOPWORDS = frozenset("""
a an the and or but nor so yet if then than that this these those there here
i me my we us our you your he him his she her it its they them their
is are was were be been being am do does did done have has had having
of to in on at by for with from into onto over under about as up down out
off again just very too also not no yes oh ah um uh uhm er erm well like
can could would should will shall may might must
""".split())

_CLOCK = re.compile(r"^(\d{1,2})[.:](\d{2})$")
_AMPM = ("am", "pm", "a.m.", "p.m.", "a.m", "p.m")
_FRAGMENT = re.compile(r"^[.,:;!?]$")

# Whisper splits a word into what it thinks it heard. "inaction" becomes
# "an action", which reads as a different claim. Keys are lowercase word
# tuples and include just enough right-hand context to avoid touching the
# legitimate phrase ("an action movie"). Values are the corrected words.
CONFUSIONS: dict[tuple[str, ...], tuple[str, ...]] = {
    ("an", "action", "than"): ("inaction", "than"),
    ("an", "action", "then"): ("inaction", "then"),
}
_MAX_CONFUSION = max(len(key) for key in CONFUSIONS)


def apply_confusions(words: list[dict]) -> list[dict]:
    """Merge split homophones, keeping the matched span's timing.

    The replacement words share the first token's start and the last token's
    end, so the caption still changes when the audio says the phrase.
    """
    out: list[dict] = []
    i = 0
    while i < len(words):
        hit: tuple[int, tuple[str, ...]] | None = None
        for n in range(min(_MAX_CONFUSION, len(words) - i), 1, -1):
            key = tuple(bare(w.get("w", "")) for w in words[i:i + n])
            if key in CONFUSIONS:
                hit = (n, CONFUSIONS[key])
                break
        if hit is None:
            out.append(words[i])
            i += 1
            continue
        n, replacement = hit
        start = float(words[i].get("s", 0) or 0)
        end = float(words[i + n - 1].get("e", start) or start)
        step = (end - start) / len(replacement)
        for j, text in enumerate(replacement):
            out.append({"w": text, "s": round(start + j * step, 3),
                        "e": round(start + (j + 1) * step, 3)})
        i += n
    return out


def _is_clockish(text: str) -> bool:
    m = _CLOCK.match(text.strip(".,;:!?"))
    return bool(m) and 0 <= int(m.group(1)) <= 24 and int(m.group(2)) < 60


def normalize(words: list[dict]) -> list[dict]:
    """Repair split numbers, times and abbreviations in place.

    " 9" " .30" " p" ".m." -> "9:30 p.m." as one word carrying the first
    token's start and the last token's end, so timings stay usable.
    """
    out: list[dict] = []
    i = 0
    while i < len(words):
        w = dict(words[i])
        text = str(w.get("w", "")).strip()
        # "9" + ".30"  ->  "9.30"
        while i + 1 < len(words):
            nxt = str(words[i + 1].get("w", "")).strip()
            if re.match(r"^[.,:]\d", nxt) and re.search(r"\d$", text):
                text += nxt
                w["e"] = words[i + 1].get("e", w.get("e"))
                i += 1
                continue
            break
        # "p" + ".m."  ->  "p.m."   /   "9.30" + "p.m." stays two words
        while i + 1 < len(words):
            nxt = str(words[i + 1].get("w", "")).strip()
            if text.lower() in ("a", "p") and re.match(r"^\.?m\.?[.,;:!?]*$", nxt, re.I):
                text += nxt if nxt.startswith(".") else "." + nxt
                w["e"] = words[i + 1].get("e", w.get("e"))
                i += 1
                continue
            break
        # A clock reading takes a colon: "9.30 p.m." -> "9:30 p.m."
        core = text.rstrip(".,;:!?")
        if _is_clockish(core):
            nxt = str(words[i + 1].get("w", "")).strip().lower() if i + 1 < len(words) else ""
            if nxt in _AMPM or _CLOCK.match(core):
                text = core.replace(".", ":") + text[len(core):]
        text = re.sub(r"\s+", " ", text).strip()
        if not text or _FRAGMENT.match(text):
            i += 1
            continue
        w["w"] = text
        out.append(w)
        i += 1
    return apply_confusions(out)


def clean_text(text: str) -> str:
    """Same repairs for a whole string (graphic copy, headlines)."""
    text = re.sub(r"[{}\\]", "", str(text or ""))
    text = re.sub(r"\s+", " ", text).strip()
    # "9 .30" / "9.30" -> "9:30"
    text = re.sub(r"\b(\d{1,2})\s*[.:]\s*(\d{2})\b(?![\d.])", r"\1:\2", text)
    # "9 : 30" leftovers
    text = re.sub(r"\b(\d{1,2})\s*:\s*(\d{2})\b", r"\1:\2", text)
    text = re.sub(r"\s+([,.;:!?])", r"\1", text)
    return re.sub(r"\s+", " ", text).strip()


def bare(text: str) -> str:
    """Lowercase word with the punctuation taken off the ends."""
    return str(text or "").strip().strip(".,;:!?—–\"'()").lower()


def is_stopword(text: str) -> bool:
    return bare(text) in STOPWORDS


def keyword_index(words: list[dict]) -> int:
    """The one word worth painting yellow in a group."""
    best, best_score = 0, -1.0
    for i, w in enumerate(words):
        text = str(w.get("w", ""))
        b = bare(text)
        if not b or b in STOPWORDS:
            continue
        score = len(b) * 0.1
        if re.search(r"\d", b):
            score += 2.0
        if text.endswith("!") or text.endswith("?"):
            score += 0.6
        if b.endswith("ing") or b.endswith("ed"):
            score -= 0.2
        if score > best_score:
            best, best_score = i, score
    return best


def phrases(words: list[dict], max_words: int, max_chars: int, pause: float) -> list[list[dict]]:
    """Group words into phrases that can sit on screen together.

    A phrase ends on sentence punctuation, a pause, a clause break once it is
    long enough, or when it hits the size budget. The budget is soft at the
    end of a phrase: a group never splits "DAUNTING TASKS" because the next
    word would push it one character over.
    """
    out: list[list[dict]] = []
    cur: list[dict] = []
    for i, w in enumerate(words):
        cur.append(w)
        nxt = words[i + 1] if i + 1 < len(words) else None
        text = str(w.get("w", ""))
        chars = len(" ".join(str(x.get("w", "")) for x in cur))
        nxt_len = len(str(nxt.get("w", ""))) if nxt else 0
        gap = (float(nxt["s"]) - float(w.get("e", 0))) if nxt else 9.9
        over = chars + 1 + nxt_len > max_chars
        # One word over budget is fine when it keeps a phrase whole; two is not.
        soft = chars + 1 + nxt_len <= max_chars * 1.3 and len(cur) <= max(3, max_words - 2)
        stop = (
            nxt is None
            or text.endswith(SENT_END)
            or gap > pause
            or len(cur) >= max_words
            or (over and not soft)
            or (over and len(cur) >= max(3, max_words - 1))
            or (text.endswith(CLAUSE_END) and len(cur) >= 3)
        )
        if stop and cur:
            out.append(cur)
            cur = []
    if cur:
        out.append(cur)

    # A group of one word reads as a glitch: fold it into its neighbour.
    merged: list[list[dict]] = []
    for group in out:
        if merged and len(group) == 1:
            merged[-1].extend(group)
        elif merged and len(merged[-1]) == 1:
            merged[-1] = merged[-1] + group
        else:
            merged.append(group)
    return merged


def wrap_cut(texts: list[str], max_chars: int) -> int | None:
    """Where to break a phrase into two balanced lines, or None for one line."""
    if len(" ".join(texts)) <= max_chars or len(texts) < 2:
        return None
    best, best_cost = None, None
    for cut in range(1, len(texts)):
        a, b = " ".join(texts[:cut]), " ".join(texts[cut:])
        cost = abs(len(a) - len(b)) + max(0, max(len(a), len(b)) - max_chars) * 2
        if best_cost is None or cost < best_cost:
            best, best_cost = cut, cost
    return best


def wrap_lines(texts: list[str], max_chars: int) -> list[str]:
    cut = wrap_cut(texts, max_chars)
    if cut is None:
        return [" ".join(texts)]
    return [" ".join(texts[:cut]), " ".join(texts[cut:])]


EMPHASIS_WORDS = frozenset("""
proof proven never always everything nothing nobody must cant can't wont won't
fear pain hurt hard easy hardest best worst real true truth believe belief
confidence confident fail failed failure win won lose lost build built
""".split())

# Content words that carry a headline even when they are short. The emphasis
# picker still prefers a number or a proper noun over these.
STRONG_WORDS = EMPHASIS_WORDS | frozenset("""
improve improvement change changed learn learning grow growth mind brain body
work working money time life live love loss lost gain courage brave strong
power focus purpose habit habits choice choose decide decision start stop
wait waiting happy happiness success succeed value values future present
master world everything nothing anyone someone people self yourself
""".split())

_CORE = re.compile(r"[A-Za-z0-9][A-Za-z0-9'\u2019:.,%$-]*")


def emphasis_word(text: str) -> str:
    """The single highest-weight word in a headline, or "".

    A number wins, then a proper noun, then a strong verb/noun, then the
    longest content word. Ties go to the earlier occurrence, so the pick is
    deterministic. Stopwords are never eligible: emphasising "the" says
    nothing.
    """
    best, best_score = "", -1.0
    tokens = _CORE.findall(str(text or ""))
    for i, raw in enumerate(tokens):
        token = raw.strip(".,;:!?\"'()")
        b = bare(token)
        if not b or b in STOPWORDS:
            continue
        score = min(len(b), 12) * 0.1
        if re.search(r"\d", b):
            score += 2.5
        if i > 0 and token[:1].isupper():
            score += 1.2  # proper noun, but not merely the first word
        if b in STRONG_WORDS:
            score += 0.8
        if raw.endswith(("!", "?")):
            score += 0.4
        if b.endswith(("ing", "ed")):
            score -= 0.15
        if score > best_score + 1e-9:
            best, best_score = token, score
    return best


def money_line(words: list[dict], dur: float) -> tuple[float, float]:
    """The sentence worth punching in on.

    Deliberately simple and deterministic: numbers and absolutes carry the
    claim, so the sentence holding the most of them wins. A human still
    nudges this by setting EMPHASIS_START/EMPHASIS_END by hand.
    """
    sents: list[list[dict]] = []
    cur: list[dict] = []
    for i, w in enumerate(words):
        cur.append(w)
        nxt = words[i + 1] if i + 1 < len(words) else None
        gap = (float(nxt["s"]) - float(w.get("e", 0))) if nxt else 9.9
        if nxt is None or str(w.get("w", "")).endswith(SENT_END) or gap > 0.6:
            sents.append(cur)
            cur = []
    if cur:
        sents.append(cur)
    if not sents:
        return 0.0, min(dur, 2.0)

    best, best_score = sents[0], -1e9
    for sent in sents:
        toks = [bare(w.get("w", "")) for w in sent]
        span = float(sent[-1].get("e", 0)) - float(sent[0].get("s", 0))
        if span < 0.8 or span > 6.0 or len(toks) < 3:
            continue
        score = 0.0
        score += 2.0 * sum(1 for t in toks if re.search(r"\d", t))
        score += 1.0 * sum(1 for t in toks if t in EMPHASIS_WORDS)
        score += 0.4 if 4 <= len(toks) <= 12 else 0.0
        # Prefer the middle of the clip: a punch-in at second zero is wasted.
        mid = (float(sent[0]["s"]) + float(sent[-1]["e"])) / 2
        score -= abs(mid - dur * 0.5) / max(dur, 1.0)
        if score > best_score:
            best, best_score = sent, score
    start = max(0.0, float(best[0]["s"]))
    end = min(dur, float(best[-1]["e"]) + 0.15)
    if end - start < 1.0:
        end = min(dur, start + 1.0)
    return round(start, 2), round(end, 2)
