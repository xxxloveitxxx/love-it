#!/usr/bin/env python3
"""Render explainer scenes to transparent overlay videos.

Usage: explain_render.py explain.json outdir

Each span in the plan becomes one .mov (PNG codec, RGBA) exactly as long as
the span. make_short.sh lays it over the black or blurred video with the
speaker in the corner, so the audio never stops.

A span is not a caption list: it is a drawn scene that shows the idea. The
planner picks the type and fills in the content, this file draws it:

  fill   a vessel filling up        (tank, battery or gauge)
  tree   one idea branching out     (centre pill, branches, icon nodes)
  flow   a chain of steps           (cards joined by arrows)
  bars   quantities side by side    (bold horizontal bars)

Everything is drawn per frame with Pillow, so motion is just maths on the
clock: shapes pop with an overshoot, liquids slosh, branches draw outward,
numbers count up. Rendered at 2x and downsampled for clean edges.

Env: OUT_W, OUT_H, FPS, ACCENT, EXPLAIN_BG (black|blur), EXPLAIN_SS,
     EXPLAIN_FONT
"""
from __future__ import annotations

import json
import math
import os
import subprocess
import sys

from PIL import Image, ImageChops, ImageDraw, ImageFont, ImageOps

E = os.environ.get


def f(name: str, default: str) -> str:
    v = E(name)
    return default if v is None or v == "" else v


W = int(f("OUT_W", "1080"))
H = int(f("OUT_H", "1920"))
FPS = int(f("FPS", "30"))
SS = max(1.0, float(f("EXPLAIN_SS", "1.5")))
CW, CH = int(W * SS), int(H * SS)
BG_MODE = f("EXPLAIN_BG", "black")

ACCENT = f("ACCENT", "#FFD400")
HOT = "#FF4B2B"
COOL = "#2EE6C5"
INK = "#FFFFFF"
MUTED = "#8A8A92"
CARD = "#151517"
EDGE = "#2C2C31"
VOID = "#0A0A0B"

FONT_CANDIDATES = [
    E("EXPLAIN_FONT", ""),
    "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
    "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",
    "/usr/share/fonts/dejavu/DejaVuSans-Bold.ttf",
    "/System/Library/Fonts/Supplemental/Arial Bold.ttf",
    "/Library/Fonts/Arial Bold.ttf",
]


def hex_rgba(value: str, alpha: int = 255) -> tuple[int, int, int, int]:
    v = value.lstrip("#")
    if len(v) == 3:
        v = "".join(c * 2 for c in v)
    try:
        return (int(v[0:2], 16), int(v[2:4], 16), int(v[4:6], 16), alpha)
    except ValueError:
        return (255, 255, 255, alpha)


def font_path() -> str:
    for p in FONT_CANDIDATES:
        if p and os.path.exists(p):
            return p
    raise SystemExit("explain_render: no bold font found")


FONT_FILE = font_path()
_fonts: dict[int, ImageFont.FreeTypeFont] = {}


def font(size: int) -> ImageFont.FreeTypeFont:
    key = int(size * SS)
    if key not in _fonts:
        _fonts[key] = ImageFont.truetype(FONT_FILE, key)
    return _fonts[key]


def clamp01(t: float) -> float:
    return 0.0 if t < 0 else 1.0 if t > 1 else t


def ease_out(t: float) -> float:
    t = clamp01(t)
    return 1 - (1 - t) ** 3


def ease_back(t: float, s: float = 1.9) -> float:
    t = clamp01(t)
    u = t - 1
    return 1 + u * u * ((s + 1) * u + s)


def lerp(a: float, b: float, t: float) -> float:
    return a + (b - a) * t


class Pen:
    """Draw in 1080x1920 units on a supersampled canvas."""

    def __init__(self, img: Image.Image):
        self.img = img
        self.d = ImageDraw.Draw(img, "RGBA")
        self.s = SS

    def _b(self, box):
        return [float(v) * self.s for v in box]

    def rect(self, box, fill=None, outline=None, width=1, radius=0):
        self.d.rounded_rectangle(
            self._b(box), radius=float(radius) * self.s, fill=fill,
            outline=outline, width=max(1, int(width * self.s)))

    def ell(self, box, fill=None, outline=None, width=1):
        self.d.ellipse(self._b(box), fill=fill, outline=outline,
                       width=max(1, int(width * self.s)))

    def arc(self, box, start, end, fill, width):
        self.d.arc(self._b(box), start=start, end=end, fill=fill,
                   width=max(1, int(width * self.s)))

    def line(self, pts, fill, width, joint="curve"):
        self.d.line([(p[0] * self.s, p[1] * self.s) for p in pts], fill=fill,
                    width=max(1, int(width * self.s)), joint=joint)

    def poly(self, pts, fill=None, outline=None, width=1):
        self.d.polygon([(p[0] * self.s, p[1] * self.s) for p in pts],
                       fill=fill, outline=outline,
                       width=max(1, int(width * self.s)))

    def text(self, xy, s, size, fill, anchor="la", spacing=1.12):
        self.d.multiline_text(
            (xy[0] * self.s, xy[1] * self.s), s, font=font(size), fill=fill,
            anchor=anchor, align="center" if anchor[0] == "m" else "left",
            spacing=int(size * (spacing - 1) * self.s))

    def measure(self, s, size) -> tuple[float, float]:
        box = self.d.multiline_textbbox((0, 0), s, font=font(size),
                                        spacing=int(size * 0.12 * self.s))
        return ((box[2] - box[0]) / self.s, (box[3] - box[1]) / self.s)


def wrap(text: str, size: int, max_w: float, pen: Pen) -> str:
    words, lines, cur = str(text).split(), [], ""
    for word in words:
        trial = f"{cur} {word}".strip()
        if pen.measure(trial, size)[0] <= max_w or not cur:
            cur = trial
        else:
            lines.append(cur)
            cur = word
    if cur:
        lines.append(cur)
    return "\n".join(lines)


# ---------------------------------------------------------------- icons
# Line icons in a 0..1 box. Each takes (pen, x, y, size, colour, stroke).

def _box(x, y, s, pad=0.0):
    h = s / 2
    return [x - h + pad * s, y - h + pad * s, x + h - pad * s, y + h - pad * s]


def _pts(x, y, s, seq):
    return [(x + (px - 0.5) * s, y + (py - 0.5) * s) for px, py in seq]


def ic_brain(p, x, y, s, c, w):
    p.arc(_box(x - s * 0.02, y, s * 0.52), 40, 320, c, w)
    p.arc(_box(x + s * 0.02, y, s * 0.52), 220, 500, c, w)
    p.line([(x, y - s * 0.30), (x, y + s * 0.30)], c, w)
    p.arc(_box(x - s * 0.26, y - s * 0.16, s * 0.26), 300, 120, c, w)
    p.arc(_box(x + s * 0.26, y + s * 0.16, s * 0.26), 120, 300, c, w)


def ic_moon(p, x, y, s, c, w):
    tile = Image.new("RGBA", p.img.size, (0, 0, 0, 0))
    td = ImageDraw.Draw(tile)
    td.ellipse([(x - s * 0.40) * SS, (y - s * 0.40) * SS,
                (x + s * 0.40) * SS, (y + s * 0.40) * SS], fill=c)
    td.ellipse([(x - s * 0.12) * SS, (y - s * 0.46) * SS,
                (x + s * 0.62) * SS, (y + s * 0.30) * SS], fill=(0, 0, 0, 0))
    p.img.alpha_composite(tile)


def ic_sun(p, x, y, s, c, w):
    p.ell(_box(x, y, s * 0.40), outline=c, width=w)
    for k in range(8):
        a = math.pi * 2 * k / 8
        p.line([(x + math.cos(a) * s * 0.32, y + math.sin(a) * s * 0.32),
                (x + math.cos(a) * s * 0.48, y + math.sin(a) * s * 0.48)], c, w)


def ic_battery(p, x, y, s, c, w, level=0.55):
    p.rect(_box(x, y + s * 0.03, s * 0.62), outline=c, width=w, radius=s * 0.10)
    p.rect([x - s * 0.10, y - s * 0.34, x + s * 0.10, y - s * 0.26], fill=c, radius=s * 0.02)
    top = y + s * 0.03 + s * 0.31 - (s * 0.62 * clamp01(level))
    p.rect([x - s * 0.22, top, x + s * 0.22, y + s * 0.03 + s * 0.31], fill=c, radius=s * 0.04)


def ic_bolt(p, x, y, s, c, w):
    p.poly(_pts(x, y, s, [(0.56, 0.10), (0.30, 0.52), (0.47, 0.52),
                          (0.42, 0.90), (0.70, 0.44), (0.52, 0.44)]), fill=c)


def ic_coffee(p, x, y, s, c, w):
    p.rect([x - s * 0.30, y - s * 0.10, x + s * 0.22, y + s * 0.34], outline=c, width=w, radius=s * 0.06)
    p.arc([x + s * 0.14, y - s * 0.04, x + s * 0.44, y + s * 0.22], 300, 120, c, w)
    for dx in (-0.14, 0.02):
        p.line([(x + dx * s, y - s * 0.20), (x + (dx + 0.06) * s, y - s * 0.40)], c, w)


def ic_calendar(p, x, y, s, c, w):
    p.rect([x - s * 0.36, y - s * 0.34, x + s * 0.36, y + s * 0.36],
           outline=c, width=w, radius=s * 0.06)
    p.line([(x - s * 0.36, y - s * 0.10), (x + s * 0.36, y - s * 0.10)], c, w)
    for dx in (-0.18, 0.18):
        p.line([(x + dx * s, y - s * 0.44), (x + dx * s, y - s * 0.24)], c, w)
    for dx in (-0.18, 0, 0.18):
        p.ell(_box(x + dx * s, y + s * 0.08, s * 0.045), fill=c)
        p.ell(_box(x + dx * s, y + s * 0.23, s * 0.045), fill=c)


def ic_clock(p, x, y, s, c, w):
    p.ell(_box(x, y, s * 0.78), outline=c, width=w)
    p.line([(x, y), (x, y - s * 0.24)], c, w)
    p.line([(x, y), (x + s * 0.18, y + s * 0.10)], c, w)


def ic_heart(p, x, y, s, c, w):
    p.poly(_pts(x, y, s, [(0.5, 0.82), (0.16, 0.48), (0.18, 0.24), (0.36, 0.16),
                          (0.5, 0.32), (0.64, 0.16), (0.82, 0.24), (0.84, 0.48)]),
           fill=c)


def ic_flame(p, x, y, s, c, w):
    p.poly(_pts(x, y, s, [(0.5, 0.10), (0.72, 0.44), (0.70, 0.68), (0.5, 0.88),
                          (0.30, 0.68), (0.28, 0.44)]), fill=c)


def ic_drop(p, x, y, s, c, w):
    p.poly(_pts(x, y, s, [(0.5, 0.08), (0.76, 0.46), (0.74, 0.70), (0.5, 0.90),
                          (0.26, 0.70), (0.24, 0.46)]), fill=c)


def ic_bed(p, x, y, s, c, w):
    p.line([(x - s * 0.40, y - s * 0.30), (x - s * 0.40, y + s * 0.26)], c, w)
    p.line([(x - s * 0.40, y + s * 0.26), (x + s * 0.42, y + s * 0.26)], c, w)
    p.line([(x - s * 0.40, y + s * 0.04), (x + s * 0.42, y + s * 0.04)], c, w)
    p.rect([x - s * 0.34, y - s * 0.12, x - s * 0.06, y + s * 0.02], fill=c, radius=s * 0.03)


def ic_phone(p, x, y, s, c, w):
    p.rect([x - s * 0.22, y - s * 0.40, x + s * 0.22, y + s * 0.40], outline=c, width=w, radius=s * 0.08)
    p.line([(x - s * 0.06, y + s * 0.30), (x + s * 0.06, y + s * 0.30)], c, w)


def ic_eye(p, x, y, s, c, w):
    p.arc([x - s * 0.42, y - s * 0.24, x + s * 0.42, y + s * 0.24], 200, 340, c, w)
    p.arc([x - s * 0.42, y - s * 0.24, x + s * 0.42, y + s * 0.24], 20, 160, c, w)
    p.ell(_box(x, y, s * 0.20), fill=c)


def ic_chart(p, x, y, s, c, w):
    for i, h in enumerate((0.24, 0.44, 0.66)):
        bx = x - s * 0.34 + i * s * 0.26
        p.rect([bx, y + s * 0.32 - s * h, bx + s * 0.16, y + s * 0.32], fill=c, radius=s * 0.02)


def ic_check(p, x, y, s, c, w):
    p.line(_pts(x, y, s, [(0.22, 0.52), (0.42, 0.72), (0.80, 0.28)]), c, w)


def ic_cross(p, x, y, s, c, w):
    p.line(_pts(x, y, s, [(0.26, 0.26), (0.74, 0.74)]), c, w)
    p.line(_pts(x, y, s, [(0.74, 0.26), (0.26, 0.74)]), c, w)


def ic_person(p, x, y, s, c, w):
    p.ell(_box(x, y - s * 0.18, s * 0.30), fill=c)
    p.arc([x - s * 0.38, y + s * 0.02, x + s * 0.38, y + s * 0.62], 180, 360, c, w)


def ic_zzz(p, x, y, s, c, w):
    for i, (dx, dy, sz) in enumerate(((-0.18, 0.20, 0.34), (0.10, -0.02, 0.28), (0.28, -0.26, 0.20))):
        bx, by = x + dx * s, y + dy * s
        p.line([(bx - sz * s / 2, by - sz * s / 2), (bx + sz * s / 2, by - sz * s / 2),
                (bx - sz * s / 2, by + sz * s / 2), (bx + sz * s / 2, by + sz * s / 2)], c, w)


def ic_weight(p, x, y, s, c, w):
    p.arc([x - s * 0.20, y - s * 0.42, x + s * 0.20, y - s * 0.02], 0, 360, c, w)
    p.poly(_pts(x, y, s, [(0.22, 0.30), (0.78, 0.30), (0.88, 0.84), (0.12, 0.84)]), fill=c)


def ic_stomach(p, x, y, s, c, w):
    p.arc([x - s * 0.30, y - s * 0.34, x + s * 0.30, y + s * 0.34], 300, 200, c, w)
    p.arc([x - s * 0.12, y - s * 0.44, x + s * 0.24, y - s * 0.02], 180, 20, c, w)


def ic_wave(p, x, y, s, c, w):
    pts = []
    for i in range(25):
        u = i / 24
        pts.append((x - s * 0.44 + u * s * 0.88, y + math.sin(u * math.pi * 4) * s * 0.16))
    p.line(pts, c, w)


def ic_dumbbell(p, x, y, s, c, w):
    p.line([(x - s * 0.30, y), (x + s * 0.30, y)], c, w)
    p.rect([x - s * 0.46, y - s * 0.24, x - s * 0.30, y + s * 0.24], fill=c, radius=s * 0.04)
    p.rect([x + s * 0.30, y - s * 0.24, x + s * 0.46, y + s * 0.24], fill=c, radius=s * 0.04)


def ic_apple(p, x, y, s, c, w):
    p.ell([x - s * 0.34, y - s * 0.22, x + s * 0.34, y + s * 0.40], fill=c)
    p.line([(x, y - s * 0.24), (x + s * 0.04, y - s * 0.42)], c, w)
    p.ell([x + s * 0.06, y - s * 0.46, x + s * 0.30, y - s * 0.32], fill=c)


def ic_money(p, x, y, s, c, w):
    p.rect([x - s * 0.42, y - s * 0.26, x + s * 0.42, y + s * 0.26], outline=c, width=w, radius=s * 0.05)
    p.ell(_box(x, y, s * 0.26), outline=c, width=w)


def ic_pill(p, x, y, s, c, w):
    p.rect([x - s * 0.40, y - s * 0.20, x + s * 0.06, y + s * 0.20], outline=c, width=w, radius=s * 0.20)
    p.rect([x - s * 0.06, y - s * 0.20, x + s * 0.40, y + s * 0.20], fill=c, radius=s * 0.20)


def ic_star(p, x, y, s, c, w):
    pts = []
    for i in range(10):
        a = -math.pi / 2 + i * math.pi / 5
        r = s * (0.44 if i % 2 == 0 else 0.19)
        pts.append((x + math.cos(a) * r, y + math.sin(a) * r))
    p.poly(pts, fill=c)


def ic_arrow(p, x, y, s, c, w):
    p.line([(x - s * 0.34, y), (x + s * 0.30, y)], c, w)
    p.line([(x + s * 0.08, y - s * 0.20), (x + s * 0.32, y), (x + s * 0.08, y + s * 0.20)], c, w)


ICONS = {
    "brain": ic_brain, "moon": ic_moon, "sun": ic_sun, "battery": ic_battery,
    "bolt": ic_bolt, "coffee": ic_coffee, "clock": ic_clock, "calendar": ic_calendar, "heart": ic_heart,
    "flame": ic_flame, "drop": ic_drop, "bed": ic_bed, "phone": ic_phone,
    "eye": ic_eye, "chart": ic_chart, "check": ic_check, "cross": ic_cross,
    "person": ic_person, "zzz": ic_zzz, "weight": ic_weight,
    "stomach": ic_stomach, "wave": ic_wave, "dumbbell": ic_dumbbell,
    "apple": ic_apple, "money": ic_money, "pill": ic_pill, "star": ic_star,
    "arrow": ic_arrow,
}


def icon(p, name, x, y, size, color, stroke, level=None):
    fn = ICONS.get(str(name or "").strip().lower(), ic_star)
    try:
        if fn is ic_battery:
            fn(p, x, y, size, color, stroke, 0.55 if level is None else level)
        else:
            fn(p, x, y, size, color, stroke)
    except Exception:
        ic_star(p, x, y, size, color, stroke)


# ---------------------------------------------------------------- canvas

def backdrop(t: float = 0.0, tint: str = ACCENT) -> Image.Image:
    """Near-black plate with a glow and a faint dot grid, built once."""
    img = Image.new("RGBA", (W, H), (0, 0, 0, 0))
    pen = Pen(img)
    veil = 232 if BG_MODE == "black" else 188
    pen.rect([0, 0, W, H], fill=hex_rgba(VOID, veil))
    r = 780
    size = int(r * 2)
    grad = ImageOps.invert(Image.radial_gradient("L")).resize((size, size), Image.BILINEAR)
    glow = Image.new("RGBA", (size, size), hex_rgba(tint)[:3] + (0,))
    glow.putalpha(grad.point(lambda v: int(v * 0.13)))
    img.alpha_composite(glow, (int(W / 2 - r), int(940 - r)))
    for gy in range(0, H, 96):
        for gx in range(0, W, 96):
            pen.ell([gx - 2, gy - 2, gx + 2, gy + 2], fill=(255, 255, 255, 12))
    return img


def spaced(pen: Pen, xy, text: str, size: int, fill, track: float = 0.16):
    x, y = xy
    for ch in text:
        pen.text((x, y), ch, size, fill)
        x += pen.measure(ch, size)[0] + size * (track + (0.12 if ch == " " else 0))


def header(pen: Pen, kicker: str, title: str, t: float):
    """Kicker + headline, revealed top-down. Stays clear of the speaker PiP."""
    y = 176
    if kicker:
        k = str(kicker).upper()
        spaced(pen, (72, y), k, 30, hex_rgba(ACCENT, int(255 * clamp01(t / 0.25))))
        y += 46
    if title:
        body = wrap(str(title), 76, 660, pen)
        pen.text((72, y), body, 76, hex_rgba(INK, int(255 * clamp01((t - 0.1) / 0.35))))
        y += pen.measure(body, 76)[1] + 22
        grow = ease_out((t - 0.15) / 0.5)
        if grow > 0:
            pen.rect([72, y, 72 + 132 * grow, y + 10], fill=ACCENT, radius=5)
    return y


_GRAD: Image.Image | None = None


def liquid_gradient(size) -> Image.Image:
    global _GRAD
    if _GRAD is None or _GRAD.size != size:
        g = Image.new("RGBA", (1, 256))
        for i in range(256):
            u = i / 255
            g.putpixel((0, i), (255, int(lerp(198, 226, u)), int(lerp(0, 70, u)), 255))
        _GRAD = g.resize(size, Image.BILINEAR)
    return _GRAD


def clip_round(img: Image.Image, layer: Image.Image, box, radius: float):
    mask = Image.new("L", img.size, 0)
    ImageDraw.Draw(mask).rounded_rectangle(
        [v * SS for v in box], radius=radius * SS, fill=255)
    layer.putalpha(ImageChops.multiply(layer.getchannel("A"), mask))
    img.alpha_composite(layer)


# ---------------------------------------------------------------- scenes

def scene_fill(img, scene, t, dur):
    pen = Pen(img)
    shape = str(scene.get("shape", "tank")).lower()
    if shape not in ("tank", "battery", "gauge"):
        shape = "tank"
    lo = float(scene.get("from", 0) or 0)
    hi = float(scene.get("to", 100) or 100)
    top = float(scene.get("max", 0) or 0) or max(hi, 1.0)
    unit = str(scene.get("unit", "") or "")
    label = str(scene.get("label", "") or "")
    kicker = str(scene.get("kicker", "") or "")
    title = str(scene.get("title", "") or "")

    header(pen, kicker, title, t)

    u = clamp01((t - 0.3) / max(1.0, dur * 0.85))
    p = u * u * (3 - 2 * u)
    value = lerp(lo, hi, p)
    frac = clamp01(value / top) if top else 0.0

    cx = W / 2
    if shape == "tank":
        box = [cx - 230, 660, cx + 230, 1500]
        pen.rect([box[0] - 26, box[1] - 26, box[2] + 26, box[3] + 26],
                 fill=hex_rgba("#101012", 210), radius=54)
        surface = box[3] - (box[3] - box[1]) * frac
        wave = []
        for i in range(49):
            u = i / 48
            wave.append((box[0] + u * (box[2] - box[0]),
                         surface + math.sin(u * 6.5 + t * 2.4) * 16 * min(1, frac * 5)))
        mask = Image.new("L", img.size, 0)
        ImageDraw.Draw(mask).polygon(
            [(px * SS, py * SS) for px, py in wave + [(box[2], box[3]), (box[0], box[3])]],
            fill=255)
        liquid = liquid_gradient(img.size).copy()
        liquid.putalpha(ImageChops.multiply(liquid.getchannel("A"), mask))
        clip_round(img, liquid, box, 44)
        pen.line(wave, hex_rgba("#FFF1A8", 255), 10)
        pen.rect(box, outline=hex_rgba(INK, 235), width=14, radius=44)
        step = max(1, round(top / 4))
        tick = step
        while tick < top:
            y = box[3] - (box[3] - box[1]) * (tick / top)
            pen.line([(box[2] + 20, y), (box[2] + 40, y)], hex_rgba(MUTED, 170), 6)
            pen.text((box[2] + 52, y), f"{tick:g}", 28, hex_rgba(MUTED, 210), anchor="lm")
            tick += step
    elif shape == "battery":
        box = [cx - 180, 740, cx + 180, 1480]
        pen.rect([box[0] - 26, box[1] - 26, box[2] + 26, box[3] + 26],
                 fill=hex_rgba("#101012", 210), radius=54)
        pen.rect([cx - 46, box[1] - 74, cx + 46, box[1] - 30], fill=hex_rgba(INK, 200), radius=16)
        segs = 5
        for i in range(segs):
            y1 = box[3] - (i + 1) * (box[3] - box[1]) / segs + 10
            y2 = box[3] - i * (box[3] - box[1]) / segs - 10
            on = clamp01(frac * segs - i)
            pen.rect([box[0] + 14, y1, box[2] - 14, y2],
                     fill=hex_rgba(ACCENT, 40), radius=18)
            if on > 0:
                h = (y2 - y1) * on
                pen.rect([box[0] + 14, y2 - h, box[2] - 14, y2],
                         fill=hex_rgba(ACCENT, 245), radius=18)
        pen.rect(box, outline=hex_rgba(INK, 235), width=14, radius=30)
    else:
        box = [cx - 310, 680, cx + 310, 1300]
        cy_g = 990
        pen.arc(box, 135, 405, hex_rgba("#34343C", 255), 46)
        if frac > 0.002:
            end = 135 + 270 * frac
            pen.arc(box, 135, end, hex_rgba(ACCENT, 255), 46)
            for ang in (135, end):
                ax = cx + math.cos(math.radians(ang)) * 310
                ay = cy_g + math.sin(math.radians(ang)) * 310
                pen.ell([ax - 23, ay - 23, ax + 23, ay + 23], fill=ACCENT)
        for k in range(5):
            a = math.radians(135 + 270 * k / 4)
            pen.line([(cx + math.cos(a) * 340, cy_g + math.sin(a) * 340),
                      (cx + math.cos(a) * 362, cy_g + math.sin(a) * 362)],
                     hex_rgba(MUTED, 180), 7)

    ny = 1080 if shape != "gauge" else 990
    if not scene.get("hide_value"):
        num = f"{value:.0f}" if top >= 5 or abs(value) >= 10 else f"{value:.1f}"
        # "2.0 days" at 190px is wider than the tank it sits in, and the overflow
        # lands on the tick labels; shrink until it fits.
        size, usize = 190, 64
        avail = (box[2] - box[0]) - 24
        while True:
            nw = pen.measure(num, size)[0]
            uw = pen.measure(unit, usize)[0] if unit else 0
            if nw + (uw + 12 if unit else 0) <= avail or size <= 90:
                break
            size -= 10
            usize = max(40, usize - 6)
        start = cx - (nw + (uw + 12 if unit else 0)) / 2
        pen.text((start, ny), num, size, INK, anchor="lm")
        if unit:
            pen.text((start + nw + 12, ny + size * 0.14), unit, usize,
                     hex_rgba(INK, 255), anchor="lm")
    else:
        icon(pen, scene.get("icon") or "drop", cx, ny, 150, INK, 12)

    if label:
        pen.text((cx, 1630), wrap(label, 56, 820, pen), 56, INK, anchor="ma")


def scene_tree(img, scene, t, dur):
    pen = Pen(img)
    title = str(scene.get("title", "") or "")
    kicker = str(scene.get("kicker", "") or "")
    header(pen, kicker, title, t)

    nodes = [n for n in (scene.get("nodes") or []) if isinstance(n, dict)][:4]
    if not nodes:
        return
    cicon = scene.get("center_icon") or "brain"
    ctext = str(scene.get("center", "") or "")

    cy = 560
    pw = min(620, max(300, pen.measure(ctext, 52)[0] + 190)) if ctext else 150
    pop = ease_back((t - 0.1) / 0.45)
    if pop <= 0:
        return
    hh = 76
    box = [W / 2 - pw / 2 * pop, cy - hh / 2, W / 2 + pw / 2 * pop, cy + hh / 2]
    pen.rect(box, fill=hex_rgba(CARD, 245), outline=hex_rgba(ACCENT, 230), width=4, radius=hh / 2)
    if pop > 0.85:
        icon(pen, cicon, box[0] + 52, cy, 54, ACCENT, 7)
        if ctext:
            pen.text((box[0] + 96, cy), ctext, 48, INK, anchor="lm")

    spine_top = cy + hh / 2
    rows = len(nodes)
    ys = [790 + i * (660 / max(1, rows - 1) if rows > 1 else 0) for i in range(rows)]
    if rows == 1:
        ys = [900]
    visible = [i for i, n in enumerate(nodes)
               if t - (float(n.get("at", 0) or 0) - float(scene.get("_start", 0))) > 0.05]
    spine_bottom = ys[visible[-1]] if visible else spine_top
    grow = ease_out((t - 0.3) / 0.6)
    if grow > 0 and spine_bottom > spine_top:
        pen.line([(W / 2, spine_top), (W / 2, lerp(spine_top, spine_bottom, grow))],
                 hex_rgba(INK, 120), 8)

    for i, node in enumerate(nodes):
        at = float(node.get("at", 0) or 0)
        local = t - (at - float(scene.get("_start", 0)))
        left = i % 2 == 0
        nx = 268 if left else W - 268
        ny = ys[i]
        draw_t = ease_out((local - 0.05) / 0.45)
        if draw_t <= 0:
            continue
        sx = W / 2
        ex = nx + (118 if left else -118)
        pen.line([(sx, ny), (lerp(sx, ex, draw_t), ny)], hex_rgba(ACCENT, 200), 9)
        pop = ease_back((local - 0.2) / 0.5)
        if pop <= 0:
            continue
        r = 92 * pop
        pen.ell([nx - r, ny - r, nx + r, ny + r], fill=hex_rgba(CARD, 250),
                outline=hex_rgba(ACCENT, 235), width=10)
        icon(pen, node.get("icon", "star"), nx, ny, 96 * min(1, pop), ACCENT, 8)
        text = str(node.get("text", "") or "")
        if text:
            body = wrap(text, 46, 400, pen)
            pen.text((nx, ny + r + 26), body, 46, INK, anchor="ma")


def scene_flow(img, scene, t, dur):
    pen = Pen(img)
    title = str(scene.get("title", "") or "")
    kicker = str(scene.get("kicker", "") or "")
    header(pen, kicker, title, t)

    steps = [s for s in (scene.get("steps") or []) if isinstance(s, dict)][:4]
    if not steps:
        return
    top = 620
    gap = 86
    hgt = 220
    for i, step in enumerate(steps):
        at = float(step.get("at", 0) or 0)
        local = t - (at - float(scene.get("_start", 0)))
        pop = ease_back((local - 0.05) / 0.5)
        if pop <= 0:
            continue
        y = top + i * (hgt + gap)
        slide = (1 - clamp01(pop)) * 70
        box = [110 + slide, y, W - 110 + slide, y + hgt]
        pen.rect(box, fill=hex_rgba(CARD, 246), outline=hex_rgba(EDGE, 255), width=3, radius=40)
        pen.rect([box[0], box[1], box[0] + 10, box[3]], fill=hex_rgba(ACCENT, 240), radius=5)
        icon(pen, step.get("icon", "star"), box[0] + 122, y + hgt / 2, 96, ACCENT, 8)
        text = str(step.get("text", "") or "")
        if text:
            pen.text((box[0] + 210, y + hgt / 2), wrap(text, 50, 620, pen), 50, INK, anchor="lm")
        if i < len(steps) - 1:
            ax = W / 2
            pen.line([(ax, y + hgt + 12), (ax, y + hgt + gap - 20)], hex_rgba(ACCENT, 190), 8)
            pen.poly([(ax - 16, y + hgt + gap - 34), (ax + 16, y + hgt + gap - 34),
                      (ax, y + hgt + gap - 8)], fill=hex_rgba(ACCENT, 220))


def scene_bars(img, scene, t, dur):
    pen = Pen(img)
    title = str(scene.get("title", "") or "")
    kicker = str(scene.get("kicker", "") or "")
    header(pen, kicker, title, t)

    items = [i for i in (scene.get("items") or []) if isinstance(i, dict)][:4]
    if not items:
        return
    top = 700
    step = 250
    maxv = max([float(i.get("max", 0) or 0) for i in items] +
               [float(i.get("value", 0) or 0) for i in items] + [1.0])
    for i, item in enumerate(items):
        at = float(item.get("at", 0) or 0)
        local = t - (at - float(scene.get("_start", 0)))
        grow = ease_out((local - 0.05) / 0.6)
        if grow <= 0:
            continue
        y = top + i * step
        label = str(item.get("text", "") or "")
        val = float(item.get("value", 0) or 0)
        latest = i == len(items) - 1 or local < 0.9
        if item.get("icon"):
            icon(pen, item["icon"], 148, y + 26, 62, ACCENT if latest else hex_rgba(MUTED, 255), 7)
            pen.text((196, y), wrap(label.upper(), 44, 620, pen), 44,
                     INK if latest else hex_rgba(MUTED, 255))
        else:
            pen.text((110, y), wrap(label.upper(), 46, 700, pen), 46,
                     INK if latest else hex_rgba(MUTED, 255))
        frac = clamp01(val / maxv) * grow
        pen.rect([110, y + 74, W - 110, y + 138], fill=hex_rgba("#1B1B1F", 255), radius=32)
        if frac > 0:
            pen.rect([110, y + 74, 110 + (W - 220) * frac, y + 138],
                     fill=hex_rgba(ACCENT, 250) if latest else hex_rgba("#4A4A50", 255),
                     radius=32)
        pen.text((W - 110, y + 12), f"{val * grow:.0f}", 56,
                 INK if latest else hex_rgba(MUTED, 255), anchor="ra")


SCENES = {"fill": scene_fill, "tree": scene_tree, "flow": scene_flow, "bars": scene_bars}


_BG: Image.Image | None = None


def draw_scene(scene: dict, t: float, dur: float) -> Image.Image:
    global _BG
    img = Image.new("RGBA", (CW, CH), (0, 0, 0, 0))
    # Three.js profiles are rendered in Remotion; the FFmpeg preview still needs
    # a meaningful 2D semantic fallback instead of silently drawing an empty tree.
    semantic_kind = scene.get("semantic_type") or scene.get("type", "")
    fn = SCENES.get(str(semantic_kind).lower(), scene_tree)
    fn(img, scene, t, dur)
    small = img.resize((W, H), Image.BILINEAR) if SS != 1 else img
    if _BG is None:
        _BG = backdrop()
    out = _BG.copy()
    out.alpha_composite(small)
    return out


def render(plan: dict, outdir: os.PathLike) -> int:
    os.makedirs(outdir, exist_ok=True)
    spans = [s for s in (plan.get("spans") or []) if isinstance(s, dict)]
    count = 0
    for idx, span in enumerate(spans):
        start = float(span.get("start", 0) or 0)
        end = float(span.get("end", 0) or 0)
        dur = max(0.5, end - start)
        scene = span.get("scene") if isinstance(span.get("scene"), dict) else span
        scene = dict(scene)
        scene["_start"] = start
        dst = os.path.join(str(outdir), f"explain_{idx}.mov")
        frames = max(1, int(round(dur * FPS)))
        cmd = [
            "ffmpeg", "-y", "-v", "error",
            "-f", "rawvideo", "-pix_fmt", "rgba", "-s", f"{W}x{H}", "-r", str(FPS),
            "-i", "-", "-c:v", "png", "-pix_fmt", "rgba",
            "-compression_level", "1", dst,
        ]
        proc = subprocess.Popen(cmd, stdin=subprocess.PIPE)
        assert proc.stdin is not None
        for i in range(frames):
            proc.stdin.write(draw_scene(scene, i / FPS, dur).tobytes())
        proc.stdin.close()
        if proc.wait() != 0:
            raise SystemExit(f"explain_render: ffmpeg failed on {dst}")
        count += 1
    print(f"explain: rendered {count} scene(s) into {outdir}", file=sys.stderr)
    return count


def main() -> None:
    if len(sys.argv) < 3:
        raise SystemExit("usage: explain_render.py explain.json outdir")
    with open(sys.argv[1], encoding="utf-8") as fh:
        plan = json.load(fh)
    render(plan, sys.argv[2])


if __name__ == "__main__":
    main()
