#!/usr/bin/env python3
"""Render explainer scenes with the vendored animation skills.

Two inputs, both produced by the existing pipeline or the NVIDIA NIM planner:

  --explain explain.json     the Nemotron plan (spans[].scene), i.e. what the LLM wrote
  --timeline timeline.json   the assembled Remotion timeline (graphic_takeover segments)

Each scene is mapped to a vendored skill under animation/skills/<name> and
rendered to a 1080x1920 mp4 with HyperFrames in headless Chrome. Every object a
skill needs is taken from the plan. When a plan has no number to show, a
value-based skill is not chosen; the scene falls back to a text-only style. No
numeric fact is ever invented here.

  python3 scripts/anim_skills.py --explain explain.json --out-dir anim_scenes \
      --assemble anim_preview.mp4
  python3 scripts/anim_skills.py --timeline timeline.json --dry-run
"""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SKILLS_DIR = ROOT / "animation" / "skills"

# scene type -> the skill that best matches it. Value-based skills are only
# chosen when the plan actually carries the value (see _route_ok / _graph_values).
SKILL_NAMES = {
    "map3d", "noir3d", "model", "flow", "tree", "flowchart",
    "fill", "bars", "gauge", "stat",
}

STOPWORDS = {
    "the", "a", "an", "and", "or", "but", "of", "to", "in", "on", "for",
    "with", "at", "by", "from", "as", "is", "are", "was", "were", "be",
    "it", "this", "that", "these", "those", "you", "your", "we", "our",
}

WORD_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9'.,%:-]*")


def _text(value) -> str:
    if value is None:
        return ""
    if isinstance(value, (list, tuple)):
        return " ".join(str(v) for v in value if v is not None)
    return str(value).strip()


def _short(text: str, width: int) -> str:
    text = " ".join(_text(text).split())
    if len(text) <= width:
        return text
    cut = text[: width + 1].rsplit(" ", 1)[0].strip()
    return cut if cut else text[:width]


def _clean_lines(lines, width: int) -> list[str]:
    out = []
    for line in (lines or []):
        piece = _short(line, width)
        if piece:
            out.append(piece)
    return out


def _wrap_to(text: str, width: int, max_lines: int) -> list[str]:
    """Greedy word wrap into at most max_lines lines of about width characters."""
    words = _text(text).split()
    lines: list[str] = []
    cur = ""
    for word in words:
        candidate = f"{cur} {word}".strip()
        if len(candidate) <= width or not cur:
            cur = candidate
        else:
            lines.append(cur)
            cur = word
            if len(lines) >= max_lines:
                break
    if cur and len(lines) < max_lines:
        lines.append(cur)
    return [line for line in lines if line][:max_lines]


def _steps(payload: dict) -> list[str]:
    rows = payload.get("steps") or payload.get("nodes") or []
    out = []
    for row in rows:
        if isinstance(row, dict):
            text = _text(row.get("text"))
            if text:
                out.append(text)
    return out


def _items(payload: dict) -> list[dict]:
    return [row for row in (payload.get("items") or []) if isinstance(row, dict)]


def _graph_values(payload: dict) -> list[float] | None:
    """Return a grounded numeric series, or None. Never fabricates a value."""
    kind = _text(payload.get("type")).lower()
    if kind == "bars" or payload.get("items"):
        values = []
        for row in _items(payload):
            value = row.get("value")
            if isinstance(value, (int, float)) and value >= 0:
                values.append(float(value))
        if len(values) >= 2 and max(values) > 0:
            return values
        return None
    if kind == "fill" and not payload.get("hide_value"):
        start = payload.get("from")
        end = payload.get("to")
        if isinstance(start, (int, float)) and isinstance(end, (int, float)) and end > 0:
            return [max(0.0, float(start)), float(end)]
    return None


def _route_ok(payload: dict) -> bool:
    minutes = payload.get("minutes")
    distance = payload.get("distance")
    return (isinstance(minutes, (int, float)) and isinstance(distance, (int, float))
            and distance > 0)


def _seed(text: str) -> int:
    return (sum(ord(ch) for ch in text) % 97) + 1


def _pick_highlight(lines: list[str]) -> str:
    """A word taken straight out of one of the lines, so it is an exact substring."""
    best = ""
    for line in lines:
        for match in WORD_RE.finditer(line):
            token = match.group(0).strip(".,%:-")
            if len(token) >= 3 and token.lower() not in STOPWORDS and len(token) > len(best):
                best = token
    return best


# --- spec builders: plan scene -> skill spec (DEFAULTS are merged by build.py) ---

def build_kurzgesagt(payload: dict) -> dict | None:
    lines = _clean_lines(payload.get("title_lines"), 32)
    if not lines:
        lines = _wrap_to(_text(payload.get("title")), 32, 3)
    if not lines:
        return None
    tag = _short(_text(payload.get("kicker")) or lines[-1], 18)
    return {"lines": lines[:3], "tag": tag}


def build_minimalistic(payload: dict) -> dict | None:
    steps = _steps(payload)
    if len(steps) >= 2:
        lines = [_short(steps[0], 34), _short(steps[-1], 34)]
    else:
        lines = _wrap_to(_text(payload.get("title")), 34, 2)
    if not lines:
        return None
    count = len(steps) if len(steps) >= 2 else 3
    return {"lines": lines[:2], "steps": max(3, min(7, count))}


def build_graph(payload: dict) -> dict | None:
    values = _graph_values(payload)
    if not values:
        return None
    return {
        "label": _short(_text(payload.get("title")), 40),
        "values": values,
        "final": values[-1],
        "suffix": _short(_text(payload.get("unit")), 8),
        "prefix": "",
        "decimals": 0,
    }


def build_vox(payload: dict) -> dict | None:
    lines = _clean_lines(payload.get("title_lines"), 16)
    if not lines:
        lines = _wrap_to(_text(payload.get("title")), 16, 2)
    if not lines:
        return None
    highlight = _pick_highlight(lines)
    if not highlight or not any(highlight in line for line in lines):
        return None
    steps = _steps(payload)
    return {
        "title": lines[:2],
        "highlight": highlight,
        # Override every default that would otherwise assert a fact the plan
        # did not state (region, altitude label, origin/destination geography).
        "region": _short(_text(payload.get("kicker")).upper(), 10),
        "label": _short(_text(payload.get("label")) or _text(payload.get("unit")), 18),
        "from": _short(steps[0], 12) if steps else "",
        "to": _short(steps[-1], 12) if steps else "",
    }


def build_map_route(payload: dict) -> dict | None:
    if not _route_ok(payload):
        return None
    destination = (_short(_text(payload.get("destination")) or _text(payload.get("title")), 26)
                   or "Destination")
    return {
        "destination": destination,
        "minutes": int(round(float(payload["minutes"]))),
        "distance": round(float(payload["distance"]), 2),
        "unit": _text(payload.get("unit")) or "km",
        "seed": _seed(destination),
    }


BUILDERS = {
    "kurzgesagt": build_kurzgesagt,
    "minimalistic-graphics": build_minimalistic,
    "graph": build_graph,
    "vox": build_vox,
    "map-route": build_map_route,
}


def build_spec(skill: str, payload: dict) -> dict | None:
    builder = BUILDERS.get(skill)
    return builder(payload) if builder else None


def choose_skill(scene: dict) -> str:
    payload = scene.get("payload") or {}
    kind = (_text(payload.get("type")) or _text(scene.get("graphic"))).lower()
    # Heavy 3D styles (map-route, vox) can be forced with env overrides; the
    # default picks fast, dependable styles so CI stays green and cheap.
    map_override = os.environ.get("ANIM_MAP_SKILL", "").strip()
    noir_override = os.environ.get("ANIM_NOIR_SKILL", "").strip()
    if kind == "map3d":
        if map_override:
            return map_override
        return "map-route" if _route_ok(payload) else "kurzgesagt"
    if kind == "noir3d":
        return noir_override or "minimalistic-graphics"
    if kind == "model":
        return "kurzgesagt"
    if kind in ("flow", "tree", "flowchart"):
        return "minimalistic-graphics"
    if kind in ("fill", "bars", "gauge", "stat"):
        return "graph" if _graph_values(payload) else "kurzgesagt"
    return "kurzgesagt"


def plan_scene(index: int, scene: dict) -> dict:
    """Resolve one scene to (skill, spec), falling back to a text-only style."""
    payload = scene.get("payload") or {}
    skill = choose_skill(scene)
    spec = build_spec(skill, payload)
    if spec is None and skill != "kurzgesagt":
        skill = "kurzgesagt"
        spec = build_kurzgesagt(payload)
    if spec is None:
        title = _text(payload.get("title"))
        if not title:
            return {"index": index, "skill": None, "spec": None,
                    "reason": "no title to render"}
        skill = "kurzgesagt"
        spec = {"lines": [_short(title, 32)], "tag": _short(_text(payload.get("kicker")) or "IDEA", 18)}
    return {"index": index, "skill": skill, "spec": spec, "reason": "ok"}


# --- inputs ---

def load_explain(path: Path) -> list[dict]:
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    scenes = []
    for span in data.get("spans") or []:
        scene = span.get("scene") or {}
        scenes.append({
            "start": float(span.get("start", 0.0)),
            "end": float(span.get("end", 0.0)),
            "payload": scene,
        })
    return scenes


def load_timeline(path: Path) -> list[dict]:
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    scenes = []
    for seg in data.get("segments") or []:
        if seg.get("type") != "graphic_takeover":
            continue
        scenes.append({
            "start": float(seg.get("start", 0.0)),
            "end": float(seg.get("end", 0.0)),
            "graphic": seg.get("graphic"),
            "payload": seg.get("payload") or {},
        })
    return scenes


# --- rendering ---

def render_skill(skill: str, spec: dict, out_path: Path, dry_run: bool = False) -> dict:
    skill_build = SKILLS_DIR / skill / "build.py"
    if not skill_build.is_file():
        raise SystemExit(f"unknown animation skill: {skill} ({skill_build})")
    # build.py resolves a relative `out` against the spec's own directory, so a
    # relative --out-dir would nest the output twice. Pin it to an absolute path.
    out_path = Path(out_path).resolve()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    spec_path = out_path.with_suffix(".json")
    payload = dict(spec)
    payload["out"] = str(out_path)
    spec_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    if dry_run:
        return {"spec": str(spec_path), "mp4": None}
    subprocess.run([sys.executable, str(skill_build), str(spec_path)], check=True)
    if not out_path.is_file():
        raise SystemExit(f"{skill} did not write {out_path}")
    return {"spec": str(spec_path), "mp4": str(out_path)}


def assemble(records: list[dict], out: Path, voice: str = "", total: float | None = None) -> None:
    clips = [r for r in records if r.get("mp4") and Path(r["mp4"]).is_file()]
    if not clips:
        raise SystemExit("nothing to assemble: no rendered scene clips")
    end = total if total else max(r["end"] for r in clips)
    inputs = ["-f", "lavfi", "-i", f"color=c=black:s=1080x1920:r=30:d={end:.3f}"]
    for record in clips:
        inputs += ["-i", record["mp4"]]
    voice_index = None
    if voice and Path(voice).is_file():
        inputs += ["-i", voice]
        voice_index = len(clips) + 1

    lines = ["[0:v]format=yuv420p[base]"]
    prev = "base"
    for i, record in enumerate(clips):
        dur = max(0.1, record["end"] - record["start"])
        # The scene clip is stretched/padded to its slot, then pinned to the
        # slot's start time so the assembled short keeps the plan's timing.
        lines.append(
            f"[{i + 1}:v]scale=1080:1920:force_original_aspect_ratio=decrease,"
            f"pad=1080:1920:(ow-iw)/2:(oh-ih)/2:color=black,fps=30,"
            f"tpad=stop_mode=clone:stop_duration={dur:.3f},trim=duration={dur:.3f},"
            f"setpts=PTS-STARTPTS+{record['start']:.3f}/TB,format=yuv420p[c{i}]"
        )
        lines.append(f"[{prev}][c{i}]overlay=eof_action=pass:repeatlast=0[o{i}]")
        prev = f"o{i}"

    out.parent.mkdir(parents=True, exist_ok=True)
    script_path = out.with_suffix(".filter.txt")
    script_path.write_text(";\n".join(lines), encoding="utf-8")
    cmd = ["ffmpeg", "-y", "-hide_banner", "-loglevel", "error", *inputs,
           "-filter_complex_script", str(script_path), "-map", f"[{prev}]"]
    if voice_index is not None:
        cmd += ["-map", f"{voice_index}:a", "-c:a", "aac", "-b:a", "192k", "-shortest"]
    cmd += ["-t", f"{end:.3f}", "-c:v", "libx264", "-pix_fmt", "yuv420p", "-r", "30", str(out)]
    subprocess.run(cmd, check=True)
    script_path.unlink(missing_ok=True)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--explain", default="", help="NVIDIA NIM plan (explain.json)")
    ap.add_argument("--timeline", default="", help="assembled timeline.json")
    ap.add_argument("--out-dir", default="anim_scenes")
    ap.add_argument("--assemble", default="", help="output path for a stitched preview mp4")
    ap.add_argument("--voice", default="", help="audio to mux into the assembled preview")
    ap.add_argument("--total", type=float, default=None, help="duration of the assembled preview")
    ap.add_argument("--only", default="", help="comma-separated scene indices to render")
    ap.add_argument("--dry-run", action="store_true", help="write specs, skip the browser render")
    args = ap.parse_args()

    if not args.explain and not args.timeline:
        ap.error("provide --explain and/or --timeline")

    scenes = []
    if args.explain:
        scenes += load_explain(Path(args.explain))
    if args.timeline:
        scenes += load_timeline(Path(args.timeline))
    if not scenes:
        raise SystemExit("no explainer scenes found in the input")

    only = {int(x) for x in args.only.split(",") if x.strip()} if args.only else None
    out_dir = Path(args.out_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)

    records = []
    for index, scene in enumerate(scenes):
        if only is not None and index not in only:
            continue
        planned = plan_scene(index, scene)
        record = {
            "index": index,
            "start": round(scene["start"], 3),
            "end": round(scene["end"], 3),
            "graphic": scene.get("graphic"),
            "skill": planned["skill"],
            "reason": planned["reason"],
        }
        if planned["spec"] is None:
            records.append(record)
            print(f"scene {index}: skipped ({planned['reason']})", file=sys.stderr)
            continue
        out_path = out_dir / f"seg_{index:03d}_{planned['skill']}.mp4"
        rendered = render_skill(planned["skill"], planned["spec"], out_path, dry_run=args.dry_run)
        record["spec"] = rendered["spec"]
        record["mp4"] = rendered["mp4"]
        record["spec_data"] = planned["spec"]
        records.append(record)
        flag = "spec" if args.dry_run else "rendered"
        print(f"scene {index}: {planned['skill']} {flag} -> {out_path.name}", file=sys.stderr)

    manifest = out_dir / "manifest.json"
    manifest.write_text(json.dumps({"scenes": records}, indent=2), encoding="utf-8")
    print(f"wrote {manifest} ({len(records)} scene(s))")

    if args.assemble and not args.dry_run:
        assemble(records, Path(args.assemble), voice=args.voice, total=args.total)
        print(f"assembled {args.assemble}")

    if all(r.get("skill") is None for r in records):
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
