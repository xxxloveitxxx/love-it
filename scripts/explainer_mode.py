#!/usr/bin/env python3
"""Deterministic visual-profile suggestion for the unified explainer suite."""
from __future__ import annotations

import argparse
import json
import re
import sys
from typing import Any

MODES = {"auto", "drawn", "map3d", "noir3d"}

MAP_TERMS = {
    "airport", "archipelago", "border", "canal", "city", "coast", "country",
    "coordinates", "corridor", "globe", "harbor", "island", "latitude",
    "location", "map", "mountain", "ocean", "pipeline", "port", "region",
    "relief", "river", "route", "runway", "satellite", "sea", "shipping",
    "strait", "terrain", "territory", "trade", "transit",
}

NOIR_TERMS = {
    "breach", "classified", "covert", "corruption", "coverup", "cyberattack",
    "cybercrime", "disappearance", "evidence", "fraud", "heist", "hidden",
    "investigate", "investigated", "investigation", "investigative", "leak",
    "mystery", "ransom", "scandal", "secret", "smuggling", "spy", "spying",
    "surveillance", "whistleblower", "espionage", "stolen", "conspiracy",
}

TOKEN_RE = re.compile(r"[a-z0-9]+")


def _tokens(text: str) -> set[str]:
    return set(TOKEN_RE.findall((text or "").lower()))


def choose_profile(requested: str = "drawn", title: str = "", transcript: str = "") -> dict[str, Any]:
    """Return requested mode, recommended mode, treatment and routing reason."""
    requested = (requested or "drawn").strip().lower()
    if requested not in MODES:
        raise ValueError(f"EXPLAIN_MODE must be one of: {', '.join(sorted(MODES))}")

    tokens = _tokens(f"{title} {transcript}")
    map_hits = sorted(tokens & MAP_TERMS)
    noir_hits = sorted(tokens & NOIR_TERMS)

    if requested == "auto":
        if len(map_hits) >= 2 and len(noir_hits) >= 2:
            mode = "map3d"
            treatment = "noir"
            reason = "geographic evidence and investigative signals; use a tactical map with noir treatment"
        elif len(map_hits) >= 2:
            mode = "map3d"
            treatment = "cinematic"
            reason = "multiple geographic or spatial signals"
        elif len(noir_hits) >= 2:
            mode = "noir3d"
            treatment = "noir"
            reason = "multiple investigative or evidence signals"
        else:
            mode = "drawn"
            treatment = "clean"
            reason = "no strong geographic or investigative signal; a drawn explainer is clearer"
    else:
        mode = requested
        treatment = "noir" if requested == "noir3d" else "cinematic" if requested == "map3d" else "clean"
        if requested == "map3d" and len(noir_hits) >= 2:
            treatment = "noir"
        reason = "explicit user-selected profile"

    return {
        "requested": requested,
        "recommended": mode,
        "treatment": treatment,
        "map_signals": map_hits,
        "noir_signals": noir_hits,
        "reason": reason,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", default="drawn", choices=sorted(MODES))
    parser.add_argument("--title", default="")
    parser.add_argument("--transcript", default="")
    parser.add_argument("--transcript-file")
    args = parser.parse_args()

    transcript = args.transcript
    if args.transcript_file:
        try:
            with open(args.transcript_file, encoding="utf-8") as handle:
                transcript = handle.read()
        except OSError as exc:
            print(f"explainer mode: cannot read transcript: {exc}", file=sys.stderr)
            return 2

    try:
        result = choose_profile(args.mode, args.title, transcript)
    except ValueError as exc:
        print(f"explainer mode: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
