#!/usr/bin/env python3
"""/scratch code mode: render a scene whose animation is JavaScript authored for its beat.

Unlike runtime.html (a fixed element vocabulary), this hands the model a real
GSAP/SVG stage, so the scene can have any motion — path draws, crowds of objects,
camera moves — with no topical template. The code is linted and syntax-checked
before render; if it fails at runtime the page draws a plain fallback card.

    python3 build_code.py <spec.json> [--snap 1.5,3.2]
"""
import json
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "kit"))
import anim  # noqa: E402

DEFAULTS = {"duration": 4.0, "code": "", "fallback_text": "", "fallback_bg": "#0a0a0f"}
TEMPLATE = HERE / "code_scene.html"

# models often write camelCase SVG names; the DOM only understands the hyphenated ones
ATTR_FIX = {
    "strokeWidth": "stroke-width", "strokeDasharray": "stroke-dasharray",
    "strokeDashoffset": "stroke-dashoffset", "strokeLinecap": "stroke-linecap",
    "strokeLinejoin": "stroke-linejoin", "strokeOpacity": "stroke-opacity",
    "fillOpacity": "fill-opacity", "textAnchor": "text-anchor",
    "fontSize": "font-size", "fontWeight": "font-weight", "fontFamily": "font-family",
    "dominantBaseline": "dominant-baseline",
}
ATTR_RE = re.compile(r"\b(" + "|".join(ATTR_FIX) + r")\b(\s*:)")


def normalize_code(code: str) -> str:
    return ATTR_RE.sub(lambda m: f"'{ATTR_FIX[m.group(1)]}'{m.group(2)}", code)


def fill_code(work: Path, spec: dict) -> None:
    page = work / "index.html"
    html = page.read_text(encoding="utf-8")
    html = html.replace("__CODE__", normalize_code(spec.get("code") or ""))
    html = html.replace("__FALLBACK_TEXT__", json.dumps(spec.get("fallback_text") or ""))
    html = html.replace("__FALLBACK_BG__", json.dumps(spec.get("fallback_bg") or "#0a0a0f"))
    page.write_text(html, encoding="utf-8")


def main() -> int:
    args = sys.argv[1:]
    if not args or args[0] in ("-h", "--help"):
        raise SystemExit(f"usage: {Path(sys.argv[0]).name} <spec.json> [--snap 1.5,3.2]")
    spec_path = Path(args[0]).resolve()
    snap = [float(x) for x in args[args.index("--snap") + 1].split(",")] if "--snap" in args else None

    anim.check_setup(three=True)
    spec = anim.load_spec(spec_path, DEFAULTS)
    dur = float(spec.get("duration", 4.0))
    out = Path(spec["out"]) if spec.get("out") else spec_path.with_suffix(".mp4")
    if not out.is_absolute():
        out = spec_path.parent / out
    work = spec_path.parent / ".work" / out.stem

    anim.prepare(TEMPLATE, spec, dur, work, three=True)
    fill_code(work, spec)
    if snap:
        anim.snapshots(work, snap, out.with_suffix(".snaps"))
    else:
        anim.render(work, out)
        anim.sheet(out, out.with_suffix(".sheet.jpg"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
