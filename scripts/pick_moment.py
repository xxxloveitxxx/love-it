#!/usr/bin/env python3
"""Pick the best moment of a full transcript to cut a short from.

Usage: pick_moment.py words.json seconds [out.json]

words.json  per-word timings for the WHOLE source:
            [{"w": "Hello", "s": 0.12, "e": 0.40}, ...]
seconds     target length of the short
out.json    where to write the choice (default pick.json)

The point of this file is that a short is not "the first 60 seconds". It walks
the transcript, cuts it into sentences, scores every sentence-aligned window
of about the right length, and returns the one that stands on its own:

  * it opens on a hook - a question, a contrast, "you", a number, a claim
  * it does not open mid-thought ("and then he said...")
  * it ends on a finished sentence, not on "because"
  * it is dense: little dead air, few fillers, not repeating itself

The best few candidates can then be handed to an LLM to choose between, since
"which of these is the most interesting" is a judgement call and the rules
are only a filter. Without a key the top-scoring window wins.

Env: PICK_FROM (0) search from this second on, PICK_TOL (0.2) how far the
     length may stray from the target, PICK_SHORTLIST (5) candidates kept,
     PICK_LLM (1) ask an LLM to choose, PICK_LLM_BASE_URL, PICK_LLM_MODEL,
     PICK_LLM_KEY, PICK_LLM_TIMEOUT
"""
from __future__ import annotations

import json
import os
import re
import sys
import urllib.error
import urllib.request

E = os.environ.get


def f(name: str, default: str) -> str:
    v = E(name)
    return default if v is None or v == "" else v


PICK_FROM = float(f("PICK_FROM", "0"))
TOL = float(f("PICK_TOL", "0.2"))
# How far past the target a window may run to finish the sentence it is in.
# Cutting at 60.0 because the clock says so is what leaves a clip hanging on
# "doesn't have quite as much effect to suppress".
SLACK = float(f("PICK_SLACK", "8"))
SHORTLIST = int(f("PICK_SHORTLIST", "5"))
# Silence a speaker leaves after a sentence; less than this and the "sentence"
# was probably whisper guessing at punctuation mid-thought.
END_PAUSE = float(f("PICK_END_PAUSE", "0.25"))
URL = f("PICK_LLM_BASE_URL", "https://api.openai.com/v1").rstrip("/")
MODEL = f("PICK_LLM_MODEL", "gpt-4o-mini")
KEY = f("PICK_LLM_KEY", "")
TIMEOUT = float(f("PICK_LLM_TIMEOUT", "120"))
USE_LLM = f("PICK_LLM", "1" if KEY else "0") == "1" and bool(KEY)

TERMINAL = (".", "?", "!", "…")
# A full stop is not always a full stop: "after 9.30 p.m. till noon" ends a
# sentence on the abbreviation if you believe the dot.
ABBREVIATIONS = {"a.m.", "p.m.", "mr.", "mrs.", "ms.", "dr.", "prof.", "vs.",
                 "etc.", "st.", "jr.", "sr.", "no.", "u.s.", "e.g.", "i.e."}
FILLERS = {"um", "uh", "erm", "like", "basically", "literally", "actually",
           "right", "okay", "so", "yeah"}
CONTINUATIONS = {"and", "but", "so", "because", "which", "that", "then", "also",
                 "or", "if", "when", "while", "as", "to", "of", "for", "with",
                 "it", "this", "they", "he", "she", "we", "i", "you"}
HOOK_WORDS = {"nobody", "everyone", "most", "people", "truth", "problem",
              "mistake", "secret", "never", "always", "actually", "here",
              "biggest", "worst", "best", "reason", "why", "how", "what"}
QUESTION_START = {"how", "why", "what", "who", "when", "where", "do", "does",
                  "did", "is", "are", "can", "could", "would", "should", "will"}
NUMBER_WORDS = {"one", "two", "three", "four", "five", "six", "seven", "eight",
                "nine", "ten", "twenty", "thirty", "forty", "fifty", "sixty",
                "hundred", "thousand", "million", "half", "twice", "double"}


def terminal(word: str) -> bool:
    w = str(word).strip().lower()
    if w in ABBREVIATIONS:
        return False
    return w.endswith(("?", "!", "…")) or (w.endswith(".") and len(w) > 2)


def norm(word: str) -> str:
    return re.sub(r"[^a-z0-9']", "", str(word).lower())


def load_words(path: str) -> list[dict]:
    with open(path, encoding="utf-8") as fh:
        data = json.load(fh)
    out = []
    for item in data if isinstance(data, list) else []:
        try:
            w, s, e = str(item["w"]).strip(), float(item["s"]), float(item["e"])
        except (KeyError, TypeError, ValueError):
            continue
        if w:
            out.append({"w": w, "s": s, "e": max(e, s + 0.04)})
    out.sort(key=lambda x: x["s"])
    return out


def sentences(words: list[dict]) -> list[dict]:
    """Split only on terminal punctuation; pauses are pacing signals, not boundaries."""
    parts, cur = [], []
    for i, w in enumerate(words):
        cur.append(w)
        # Pauses help score pacing, but they are not sentence boundaries.
        # A clip must begin after actual terminal punctuation, not merely silence.
        if terminal(w["w"]):
            parts.append(cur)
            cur = []
    if cur:
        parts.append(cur)

    # Keep short punctuated sentences as independent start boundaries.
    out = []
    for part in parts:
        text = " ".join(w["w"] for w in part)
        out.append({
            "start": part[0]["s"], "end": part[-1]["e"], "text": text,
            "words": part, "n": len(part),
            "terminal": terminal(part[-1]["w"]),
            "first": norm(part[0]["w"]),
        })
    # Whisper puts a full stop where it hears one, and "or new." is what that
    # sounds like when "or noon" runs on into the next sentence. A sentence
    # that the speaker does not pause after is usually not the end of a
    # thought, so remember the pause for the window search.
    for k, sent in enumerate(out):
        sent["gap_after"] = (out[k + 1]["start"] - sent["end"]
                             if k + 1 < len(out) else 9.9)
    return out


def score_window(sents: list[dict], i: int, j: int, target: float) -> dict:
    """Everything is a penalty or a bonus around 0; higher is better."""
    window = sents[i:j]
    start, end = window[0]["start"], window[-1]["end"]
    dur = end - start
    text = " ".join(s["text"] for s in window)
    toks = [norm(w["w"]) for s in window for w in s["words"]]
    toks = [t for t in toks if t]
    n = max(1, len(toks))

    speech = sum(w["e"] - w["s"] for s in window for w in s["words"])
    density = speech / max(0.1, dur)

    gaps = [window[k + 1]["start"] - window[k]["end"] for k in range(len(window) - 1)]
    worst_gap = max(gaps) if gaps else 0.0

    score = 0.0
    notes = []

    # Dense speech, no long holes.
    score += 4.0 * min(1.0, density / 0.85)
    if density < 0.6:
        notes.append("gappy")
    if worst_gap > 1.5:
        score -= min(2.0, (worst_gap - 1.5))
        notes.append(f"{worst_gap:.1f}s hole")

    # Length fit.
    off = abs(dur - target) / target
    score -= 3.0 * off

    # Opens on a hook, not mid-thought. A hook is usually short and finished;
    # a long first sentence is usually someone rambling into the point.
    opening = " ".join(s["text"] for s in window[:2])
    low = opening.lower()
    if window[0]["n"] < 3 or window[0]["first"] in CONTINUATIONS:
        score -= 2.5
        notes.append("opens mid-thought")
    score -= 0.12 * max(0, window[0]["n"] - 18)
    if norm(window[0]["words"][-1]["w"]) in CONTINUATIONS:
        score -= 1.0
        notes.append("opening trails off")
    if "?" in opening:
        score += 2.0
        notes.append("question")
    if window[0]["first"] in QUESTION_START:
        score += 1.2
    score += 0.7 * min(3, low.count(" you "))
    hooks = sum(1 for w in HOOK_WORDS if w in low.split())
    score += 0.8 * min(3, hooks)
    if hooks:
        notes.append("hook words")
    if re.search(r"\b\d+\b", opening) or any(t in NUMBER_WORDS for t in low.split()):
        score += 0.8

    # Standalone context: avoid openings that depend on an earlier referent.
    context_openers = {
        "this", "that", "it", "they", "he", "she", "those", "these",
        "there", "then", "another", "also",
    }
    if window[0]["first"] in context_openers:
        score -= 1.25
        notes.append("needs earlier context")
    if re.search(r"\b(as i said|like i said|as mentioned|as we discussed|that same)\b", low):
        score -= 1.5
        notes.append("references earlier context")

    # Reward a clear consequence, resolution or contrast in the closing sentences.
    closing = " ".join(sentence["text"] for sentence in window[-2:]).lower()
    payoff_phrases = (
        "that means", "which means", "as a result", "the result",
        "that's why", "this is why", "in the end", "turns out",
        "so you can", "so now", "but now", "and now", "instead of",
        "rather than", "finally", "ultimately",
    )
    if any(phrase in closing for phrase in payoff_phrases):
        score += 1.25
        notes.append("clear payoff")
    elif any(norm(word["w"]) in {
        "learned", "built", "changed", "created", "solved", "achieved",
        "realized", "became", "works", "worked", "result",
    } for sentence in window[-1:] for word in sentence["words"]):
        score += 0.5
        notes.append("result")

    # Ends on a finished thought.
    if window[-1].get("gap_after", 9.9) < END_PAUSE:
        score -= 1.2
        notes.append("runs on")
    if not window[-1]["terminal"]:
        score -= 1.5
        notes.append("ends mid-sentence")
    if norm(window[-1]["words"][-1]["w"]) in CONTINUATIONS:
        score -= 1.0
    if window[-1]["n"] < 3:
        score -= 0.8

    # Filler and repetition.
    filler = sum(1 for t in toks if t in FILLERS) / n
    score -= 8.0 * filler
    if filler > 0.06:
        notes.append(f"{filler * 100:.0f}% filler")
    unique = len(set(toks)) / n
    score += 2.0 * unique

    return {"start": start, "end": end, "duration": dur, "score": score,
            "notes": notes, "text": text}


def _closer(cand: dict, best: dict, target: float) -> bool:
    """Prefer a window that ends on a pause, but not at the cost of length."""
    def key(c: dict) -> tuple:
        off = abs(c["duration"] - target) / target
        paused = c["notes"].count("runs on") == 0 and off <= 0.15
        return (paused, -off)

    return key(cand) > key(best)


def candidates(sents: list[dict], target: float) -> list[dict]:
    lo, hi = target * (1 - TOL), target * (1 + TOL) + SLACK
    out = []
    for i, s in enumerate(sents):
        if s["start"] < PICK_FROM:
            continue
        best = None
        for j in range(i + 1, len(sents) + 1):
            last = sents[j - 1]
            dur = last["end"] - s["start"]
            if dur > hi:
                break
            # Only end on a sentence that actually finished: a pause is not a
            # full stop, and a clip that stops mid-thought reads as a mistake.
            if dur >= lo and last["terminal"]:
                cand = score_window(sents, i, j, target)
                if best is None or _closer(cand, best, target):
                    best = cand
        if best:
            out.append(best)
    out.sort(key=lambda c: -c["score"])
    return out


def shortlist(cands: list[dict], want: int) -> list[dict]:
    """Keep the best few, dropping near-duplicates so the LLM sees variety."""
    kept: list[dict] = []
    for cand in cands:
        dup = False
        for k in kept:
            overlap = min(cand["end"], k["end"]) - max(cand["start"], k["start"])
            if overlap > 0.6 * min(cand["duration"], k["duration"]):
                dup = True
                break
        if dup:
            continue
        kept.append(cand)
        if len(kept) >= want:
            break
    return kept


TAIL_WORDS = {
    "a", "an", "the", "is", "are", "was", "were", "be", "been", "being", "to",
    "of", "and", "or", "but", "that", "this", "it", "in", "on", "at", "for",
    "with", "as", "so", "than", "then", "when", "if", "by", "from", "your",
}


def headline(text: str, limit: int = 60) -> str:
    """Fit a headline into the graphic without cutting a word or dangling one."""
    text = " ".join(str(text or "").split())
    if len(text) <= limit:
        return text
    words = text[:limit].rsplit(" ", 1)[0].split()
    while len(words) > 3 and words[-1].lower().strip(",.;:-") in TAIL_WORDS:
        words.pop()
    return " ".join(words).rstrip(" ,.;:-")


def ask_llm(cands: list[dict], target: float, topic: str = "") -> dict | None:
    lines = []
    for i, c in enumerate(cands, 1):
        lines.append(f"CANDIDATE {i} [{c['start']:.1f}s-{c['end']:.1f}s]\n{c['text']}\n")
    topic_request = ""
    if topic:
        topic_request = (
            f"The requested subject is {topic!r}. Select a candidate that substantively "
            "discusses this subject, not one with only a loose thematic connection. "
            "If none match, return index 0 and relevant false. Do not invent a match.\n\n"
        )
    prompt = (
        f"You are choosing the moment to cut a {target:.0f} second vertical short "
        "from a longer video. The candidates below are sentence-aligned windows.\n\n"
        + topic_request
        + "Pick the one that works best as a standalone clip for someone scrolling: "
        "it should open with something that stops the thumb - a question, a "
        "surprising claim, a number, a 'most people think' - and it should land "
        "a complete idea by the end. Prefer concrete and self-contained over "
        "vague or dependent on earlier context.\n\n"
        + "\n".join(lines)
        + '\nReply with JSON only: {"index": 1, "title": "headline", '
        '"reason": "one sentence"}. The title is the headline that sits on the '
        "first frame, so make it say what the viewer gets or what they are "
        "doing wrong, in eight words at most, plain - not a teaser and not a "
        "topic label."
        + (' Include "relevant": true only when the candidate discusses the requested subject.'
           if topic else "")
    )
    body = json.dumps({
        "model": MODEL,
        "temperature": 0,
        "response_format": {"type": "json_object"},
        "messages": [
            {"role": "system", "content": "You reply with JSON only, no prose."},
            {"role": "user", "content": prompt},
        ],
    }).encode()
    req = urllib.request.Request(
        f"{URL}/chat/completions", data=body, method="POST",
        headers={"Content-Type": "application/json", "Authorization": f"Bearer {KEY}"})
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
            payload = json.load(resp)
        content = payload["choices"][0]["message"]["content"]
        content = re.sub(r"^```(?:json)?|```$", "", content.strip(), flags=re.M).strip()
        data = json.loads(content[content.find("{"):])
        idx = int(data.get("index", 0))
        if topic and data.get("relevant") is not True:
            return None
        if not 1 <= idx <= len(cands):
            return None
        return {"candidate": cands[idx - 1], "title": headline(data.get("title", "")),
                "reason": str(data.get("reason", ""))[:200]}
    except urllib.error.HTTPError as exc:
        print(f"pick: LLM choice failed ({exc})", file=sys.stderr)
        if topic:
            raise SystemExit("pick: subject matching failed because the LLM request failed") from exc
    except Exception as exc:  # noqa: BLE001
        print(f"pick: LLM choice failed ({exc})", file=sys.stderr)
        if topic:
            raise SystemExit("pick: subject matching failed because the LLM response was unusable") from exc
    return None


def spoken_title(text: str) -> str:
    """The hook when nobody named one: the opening sentence, as spoken."""
    sentence = re.split(r"(?<=[.?!])\s+", " ".join(str(text or "").split()), 1)[0]
    return headline(sentence.rstrip(" ,;:-"), 60)


def ask_title(text: str) -> str:
    """The hook for a clip that is the whole source.

    Nothing is being chosen when the source is shorter than the target, but
    the first frame still needs a line, so ask for one. Fails to "" and the
    short simply renders without a headline card.
    """
    if not USE_LLM:
        return ""
    prompt = (
        "Write the headline that sits on the first frame of a vertical short "
        "cut from this transcript. Say what the viewer gets or what they are "
        "doing wrong, in eight words at most, plain - not a teaser and not a "
        "topic label.\n\n" + text
        + '\nReply with JSON only: {"title": "headline"}'
    )
    body = json.dumps({
        "model": MODEL,
        "temperature": 0,
        "response_format": {"type": "json_object"},
        "messages": [
            {"role": "system", "content": "You reply with JSON only, no prose."},
            {"role": "user", "content": prompt},
        ],
    }).encode()
    req = urllib.request.Request(
        f"{URL}/chat/completions", data=body, method="POST",
        headers={"Content-Type": "application/json", "Authorization": f"Bearer {KEY}"})
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
            payload = json.load(resp)
        content = payload["choices"][0]["message"]["content"]
        content = re.sub(r"^```(?:json)?|```$", "", content.strip(), flags=re.M).strip()
        data = json.loads(content[content.find("{"):])
        return headline(data.get("title") or data.get("headline") or "")
    except Exception as exc:  # noqa: BLE001
        print(f"pick: headline request failed ({exc})", file=sys.stderr)
        return ""


def main() -> None:
    if len(sys.argv) < 3:
        raise SystemExit("usage: pick_moment.py words.json seconds [out.json]")
    words = load_words(sys.argv[1])
    target = float(sys.argv[2])
    topic = os.environ.get("PICK_TOPIC", "").strip()
    if target <= 0:
        raise SystemExit("pick: target length must be greater than 0 seconds")
    if len(topic) > 200:
        raise SystemExit("pick: requested subject must be 200 characters or fewer")
    if topic and not USE_LLM:
        raise SystemExit("pick: subject-directed selection requires PICK_LLM_KEY and PICK_LLM=1")
    dst = sys.argv[3] if len(sys.argv) > 3 else "pick.json"

    if not words:
        raise SystemExit("pick: no words in the transcript")

    total = words[-1]["e"] - words[0]["s"]
    if total <= target * (1 + TOL):
        # Do not ship a source that ends mid-thought. Trim trailing speech back
        # to the last terminal punctuation; fail if the source has none.
        last_terminal = next((i for i in range(len(words) - 1, -1, -1)
                              if terminal(words[i]["w"])), None)
        if last_terminal is None:
            raise SystemExit("pick: source has no terminal punctuation; cannot choose a complete clip")
        words = words[:last_terminal + 1]
        total = words[-1]["e"] - words[0]["s"]
        text = " ".join(w["w"] for w in words)
        if topic:
            candidate = {"start": words[0]["s"], "end": words[-1]["e"],
                         "duration": total, "score": 0.0, "text": text}
            picked = ask_llm([candidate], target, topic)
            if not picked:
                raise SystemExit(f"pick: source does not contain a confirmed segment about {topic!r}")
            result = {"start": words[0]["s"], "end": words[-1]["e"],
                      "duration": total, "score": 0.0, "title": picked["title"],
                      "reason": picked["reason"], "chosen_by": "llm",
                      "requested_subject": topic, "subject_match": True, "candidates": []}
        else:
            result = {"start": words[0]["s"], "end": words[-1]["e"],
                      "duration": total, "score": 0.0,
                      "title": ask_title(text),
                      "reason": "source is shorter than the target", "candidates": []}
        with open(dst, "w", encoding="utf-8") as fh:
            json.dump(result, fh, indent=1)
        print(f"pick: source is {total:.1f}s, shorter than {target:.0f}s - using all of it",
              file=sys.stderr)
        return

    sents = sentences(words)
    cands = candidates(sents, target)
    if not cands:
        # Nothing fits the window exactly: take the closest run of sentences,
        # still preferring one that ends where a sentence ends.
        best = None
        for i in range(len(sents)):
            for j in range(i + 1, len(sents) + 1):
                if not sents[j - 1]["terminal"]:
                    continue
                dur = sents[j - 1]["end"] - sents[i]["start"]
                if best is None or abs(dur - target) < abs(best["duration"] - target):
                    best = score_window(sents, i, j, target)
        cands = [best] if best else []
    if not cands:
        raise SystemExit("pick: could not build a window")

    short = shortlist(cands, max(SHORTLIST, 10) if topic else SHORTLIST)
    chosen = short[0]
    title, reason, by = "", "highest score", "rules"
    if USE_LLM:
        picked = ask_llm(short, target, topic)
        if picked:
            chosen = picked["candidate"]
            title, reason, by = picked["title"], picked["reason"], "llm"
        elif topic:
            raise SystemExit(f"pick: no candidate matched the requested subject {topic!r}")
    elif topic:
        raise SystemExit(f"pick: no candidate matched the requested subject {topic!r}")
    if not title:
        title = spoken_title(chosen["text"])
        if title:
            reason = "opening sentence, as spoken"

    result = {
        "start": round(chosen["start"], 2),
        "end": round(chosen["end"], 2),
        "duration": round(chosen["duration"], 2),
        "score": round(chosen["score"], 2),
        "title": title,
        "reason": reason,
        "chosen_by": by,
        **({"requested_subject": topic, "subject_match": by == "llm"} if topic else {}),
        "candidates": [
            {"start": round(c["start"], 2), "end": round(c["end"], 2),
             "score": round(c["score"], 2), "notes": c["notes"],
             "text": c["text"][:240]}
            for c in short
        ],
    }
    with open(dst, "w", encoding="utf-8") as fh:
        json.dump(result, fh, indent=1)

    mins, secs = divmod(int(chosen["start"]), 60)
    print(f"pick: {len(words)} words, {len(sents)} sentences, {len(cands)} windows, "
          f"{len(short)} shortlisted", file=sys.stderr)
    print(f"pick: {mins}:{secs:02d} -> {chosen['duration']:.1f}s "
          f"(score {chosen['score']:.1f}, {', '.join(chosen['notes']) or 'clean'}) "
          f"by {by}", file=sys.stderr)
    if title:
        print(f'pick: "{title}" - {reason}', file=sys.stderr)
    for k, c in enumerate(short, 1):
        mark = "*" if c is chosen else " "
        print(f"  {mark} {c['start']:7.1f}-{c['end']:7.1f} score {c['score']:5.1f}  "
              f"{c['text'][:90]}", file=sys.stderr)


if __name__ == "__main__":
    main()
