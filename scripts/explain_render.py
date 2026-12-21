#!/usr/bin/env python3
"""Render explainer spans to transparent overlay videos.

Usage: explain_render.py explain.json outdir

One .mov per span (PNG codec, RGBA), each exactly the length of its span.
make_short.sh overlays them on the black/blurred background with the speaker
in the corner. Text and shapes are drawn per frame with Pillow, so the
animation is plain keyframe maths: each item appears on the word that
introduces it, the rest of the scene holds, then everything fades out.

Env: OUT_W, OUT_H, FPS, ACCENT, EXPLAIN_FONT
"""
from __future__ import annotations

import json
import os
import subprocess
import sys

from PIL import Image, ImageDraw, ImageFont

E = os.environ.get


def f(name: str, default: str) -> str:
    v = E(name)
    return default if v is None or v == "" else v


W = int(f("OUT_W", "1080"))
H = int(f("OUT_H", "1920"))
FPS = int(f("FPS", "30"))
ACCENT = f("ACCENT", "#FFD400")
TEXT = "#FFFFFF"
DIM = "#9A9A9A"

FONT_CANDIDATES = [
    E("EXPLAIN_FONT", ""),
    "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
    "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",
    "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
]


def font(size: int):
    for path in FONT_CANDIDATES:
        if path and os.path.exists(path):
            try:
                return ImageFont.truetype(path, size)
            except OSError:
                continue
    return ImageFont.load_default()


def ease(p: float) -> float:
    p = min(max(p, 0.0), 1.0)
    return 1 - (1 - p) ** 3


def clamp01(v: float) -> float:
    return min(max(v, 0.0), 1.0)


def wrap(draw, text: str, fnt, width: int, limit: int = 2) -> list[str]:
    words, lines, cur = text.split(), [], ""
    for word in words:
        trial = f"{cur} {word}".strip()
        if draw.textlength(trial, font=fnt) <= width:
            cur = trial
        else:
            if cur:
                lines.append(cur)
            cur = word
    if cur:
        lines.append(cur)
    if len(lines) > limit:
        lines = lines[:limit]
        lines[-1] = lines[-1].rstrip(" ,.") + "…"
    return lines


class Scene:
    def __init__(self, span: dict) -> None:
        self.span = span
        self.start = float(span["start"])
        self.end = float(span["end"])
        self.dur = self.end - self.start
        self.items = span.get("items", [])
        self.template = span.get("template", "steps")
        self.title_font = font(int(H * 0.032))
        self.item_font = font(int(H * 0.026))
        self.small_font = font(int(H * 0.020))
        self.badge_font = font(int(H * 0.019))
        top = int(H * 0.215)
        self.title_y = top
        self.body_y = top + int(H * 0.085)
        self.row = int(H * 0.078) if self.template == "bars" else int(H * 0.070)
        self.left = int(W * 0.075)
        self.right = W - int(W * 0.075)
        self.max_value = max([float(i.get("value", 0)) for i in self.items] or [1]) or 1

    def frame(self, t: float) -> Image.Image:
        img = Image.new("RGBA", (W, H), (0, 0, 0, 0))
        draw = ImageDraw.Draw(img)
        fade = clamp01(t / 0.18) * clamp01((self.dur - t) / 0.18)
        if fade <= 0:
            return img

        self._text(img, draw, self.title_y, self.title_font, self.span["title"],
                   self.left, TEXT, fade, size_w=self.right - self.left)
        rule_w = int(120 * ease(t / 0.25))
        if rule_w > 2:
            self._rect(img, self.left, self.title_y + int(H * 0.052), rule_w,
                       max(4, int(H * 0.005)), ACCENT, fade)

        live = [k for k, o in enumerate(self.items)
                if float(o["at"]) - self.start <= t]
        latest = live[-1] if live else -1
        for i, item in enumerate(self.items):
            p = clamp01((t - (float(item["at"]) - self.start)) / 0.30)
            if p <= 0:
                continue
            alpha = fade * (1.0 if i == latest else 0.55)
            y = self.body_y + i * self.row
            if self.template == "bars":
                self._bar(img, draw, y, item, ease(p), alpha)
            else:
                self._row(img, draw, y, i, item, ease(p), alpha, i == latest)
        return img

    def _row(self, img, draw, y, i, item, p, alpha, newest) -> None:
        dx = int(-50 * (1 - p))
        badge = int(H * 0.034)
        self._rounded(img, self.left + dx, y, badge, badge, badge // 4,
                      ACCENT if newest else DIM, alpha * p)
        self._text(img, draw, y + badge // 2 - int(H * 0.012), self.badge_font,
                   str(i + 1), self.left + dx + badge // 2, "#000000", alpha * p,
                   center_x=True)
        self._text(img, draw, y + badge // 2 - int(H * 0.012), self.item_font,
                   item["text"], self.left + dx + badge + int(W * 0.030), TEXT,
                   alpha * p, center_y=True)

    def _bar(self, img, draw, y, item, p, alpha) -> None:
        value = float(item.get("value", 0))
        self._text(img, draw, y, self.small_font, item["text"], self.left, TEXT, alpha)
        track_y = y + int(H * 0.032)
        track_h = int(H * 0.014)
        self._rect(img, self.left, track_y, self.right - self.left, track_h,
                   "#2A2A2A", alpha * 0.8)
        fill = int((self.right - self.left) * (value / self.max_value) * p)
        if fill > 2:
            self._rect(img, self.left, track_y, fill, track_h, ACCENT, alpha)
        label = f"{value:g}"
        self._text(img, draw, y, self.small_font, label, self.right, ACCENT, alpha,
                   right_x=True)

    def _text(self, img, draw, y, fnt, text, x, colour, alpha, size_w=None,
              center_x=False, center_y=False, right_x=False) -> None:
        if alpha <= 0 or not text:
            return
        lines = wrap(draw, text, fnt, size_w) if size_w else [text]
        line_h = int(getattr(fnt, "size", 40) * 1.18)
        for n, line in enumerate(lines):
            w = draw.textlength(line, font=fnt)
            lx = x
            if center_x:
                lx = x - w / 2
            elif right_x:
                lx = x - w
            ly = y + n * line_h
            if center_y:
                ly = y - line_h / 2 + n * line_h
            self._blit_text(img, fnt, (int(lx), int(ly)), line, colour, alpha)

    def _blit_text(self, img, fnt, pos, text, colour, alpha) -> None:
        layer = Image.new("RGBA", img.size, (0, 0, 0, 0))
        ImageDraw.Draw(layer).text(pos, text, font=fnt, fill=colour)
        if alpha < 1:
            a = layer.split()[3].point(lambda v: int(v * alpha))
            layer.putalpha(a)
        img.alpha_composite(layer)

    def _rect(self, img, x, y, w, h, colour, alpha) -> None:
        if w <= 0 or h <= 0:
            return
        layer = Image.new("RGBA", img.size, (0, 0, 0, 0))
        ImageDraw.Draw(layer).rectangle([x, y, x + w, y + h], fill=colour)
        if alpha < 1:
            layer.putalpha(layer.split()[3].point(lambda v: int(v * alpha)))
        img.alpha_composite(layer)

    def _rounded(self, img, x, y, w, h, r, colour, alpha) -> None:
        layer = Image.new("RGBA", img.size, (0, 0, 0, 0))
        ImageDraw.Draw(layer).rounded_rectangle([x, y, x + w, y + h], radius=r,
                                                fill=colour)
        if alpha < 1:
            layer.putalpha(layer.split()[3].point(lambda v: int(v * alpha)))
        img.alpha_composite(layer)


def render(span: dict, dst: str) -> None:
    scene = Scene(span)
    frames = max(1, int(round(scene.dur * FPS)))
    cmd = ["ffmpeg", "-y", "-v", "error", "-f", "rawvideo", "-pix_fmt", "rgba",
           "-s", f"{W}x{H}", "-r", str(FPS), "-i", "-",
           "-c:v", "png", "-pix_fmt", "rgba", dst]
    proc = subprocess.Popen(cmd, stdin=subprocess.PIPE)
    try:
        for n in range(frames):
            proc.stdin.write(scene.frame(n / FPS).tobytes())
    finally:
        proc.stdin.close()
        if proc.wait() != 0:
            raise SystemExit(f"explain: ffmpeg failed writing {dst}")


def main() -> None:
    plan_path, outdir = sys.argv[1], sys.argv[2]
    with open(plan_path, encoding="utf-8") as fh:
        plan = json.load(fh)
    os.makedirs(outdir, exist_ok=True)
    spans = plan.get("spans", [])
    for i, span in enumerate(spans):
        render(span, os.path.join(outdir, f"explain_{i}.mov"))
    print(f"explain: rendered {len(spans)} overlay(s) into {outdir}", file=sys.stderr)


if __name__ == "__main__":
    main()
