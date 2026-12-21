#!/usr/bin/env python3
"""Follow the speaker's face and pick a crop that stays on it.

Usage: auto_shots.py cuts.txt out.txt

cuts.txt   lines of "start end <anything>" (clip-relative seconds), as written
           by `make_short.sh --detect`.
out.txt    same lines with the third column replaced by the crop x for that
           shot, or "both" when the shot should show the whole frame.
out.txt.path  one line per numeric shot: "start end <crop x expression>",
           a piecewise-linear function of the shot-local time `t` that
           make_short.sh drops into crop's x. That is what keeps the crop on
           the face while the person moves, instead of freezing one position
           per shot.

Env: SRC START DUR BOX_X BOX_Y BOX_W BOX_H CROP_W [SAMPLE_FPS] [FACE_MARGIN]
     [WORK_W] [SMOOTH]

OpenCV's bundled Haar cascades only (no model download). They are weak on
small faces, so detection runs at WORK_W (960 by default) rather than the
usual 640, and the path is interpolated across frames where nobody was
found, then smoothed - a cut to b-roll and back does not jerk the crop.

When no face is found anywhere in the clip the whole clip is framed "both":
the full picture over a blurred fill. A blind centre crop is what makes an
auto-framed short look like it zoomed into a chest, so it is never used.
"""
import os
import subprocess
import sys

import cv2
import numpy as np

SRC = os.environ["SRC"]
START = float(os.environ["START"])
DUR = float(os.environ["DUR"])
BX, BY, BW, BH = (int(os.environ[k]) for k in ("BOX_X", "BOX_Y", "BOX_W", "BOX_H"))
CROP_W = int(os.environ["CROP_W"])
SAMPLE_FPS = float(os.environ.get("SAMPLE_FPS", "4"))
MARGIN = float(os.environ.get("FACE_MARGIN", "0.35"))  # head-room, fraction of face width
WORK_W = int(os.environ.get("WORK_W", "960"))
SMOOTH = float(os.environ.get("SMOOTH", "0.7"))  # seconds of moving average
FFMPEG = os.environ.get("FFMPEG", "ffmpeg")


def load_frames():
    scale = WORK_W / BW
    wh = max(2, int(round(BH * scale / 2)) * 2)
    cmd = [
        FFMPEG, "-nostdin", "-hide_banner", "-loglevel", "error",
        "-ss", str(START), "-t", str(DUR), "-i", SRC,
        "-vf", f"fps={SAMPLE_FPS},crop={BW}:{BH}:{BX}:{BY},scale={WORK_W}:{wh}",
        "-f", "rawvideo", "-pix_fmt", "bgr24", "-",
    ]
    proc = subprocess.run(cmd, stdout=subprocess.PIPE, check=True)
    size = WORK_W * wh * 3
    n = len(proc.stdout) // size
    frames = np.frombuffer(proc.stdout[: n * size], dtype=np.uint8).reshape(n, wh, WORK_W, 3)
    return frames, scale


def nms(boxes):
    """Merge overlapping boxes (x, y, w, h), keeping the larger."""
    boxes = sorted(boxes, key=lambda b: -b[2] * b[3])
    keep = []
    for b in boxes:
        bx0, bx1 = b[0], b[0] + b[2]
        dup = False
        for k in keep:
            ox = min(bx1, k[0] + k[2]) - max(bx0, k[0])
            oy = min(b[1] + b[3], k[1] + k[3]) - max(b[1], k[1])
            if ox > 0 and oy > 0 and ox * oy > 0.3 * min(b[2] * b[3], k[2] * k[3]):
                dup = True
                break
        if not dup:
            keep.append(b)
    return keep


def detect_faces(gray, cascades, min_size):
    found = []
    for cascade in cascades["frontal"]:
        for (x, y, fw, fh) in cascade.detectMultiScale(
                gray, 1.1, 3, minSize=(min_size, min_size)):
            found.append((int(x), int(y), int(fw), int(fh)))
    if found:
        return nms(found)
    # Only pay for the profile passes when the frontal ones came up empty.
    for cascade, flip in ((cascades["profile"], False), (cascades["profile"], True)):
        src = cv2.flip(gray, 1) if flip else gray
        w = gray.shape[1]
        for (x, y, fw, fh) in cascade.detectMultiScale(
                src, 1.1, 4, minSize=(min_size, min_size)):
            found.append((int(w - x - fw) if flip else int(x), int(y), int(fw), int(fh)))
    return nms(found)


def smooth_path(values, window):
    """Moving average that ignores gaps (NaN) instead of dragging them in."""
    out = values.astype(float).copy()
    half = max(0, window // 2)
    for i in range(len(values)):
        lo, hi = max(0, i - half), min(len(values), i + half + 1)
        chunk = values[lo:hi]
        chunk = chunk[~np.isnan(chunk)]
        if len(chunk):
            out[i] = chunk.mean()
    return out


def piecewise(times, xs, t0):
    """Compact ffmpeg expression: x(t) over the shot, in shot-local seconds."""
    pts = [(round(float(t) - t0, 3), int(x)) for t, x in zip(times, xs)]
    if not pts:
        return None
    # Drop points that sit on the straight line between their neighbours.
    keep = [pts[0]]
    for i in range(1, len(pts) - 1):
        (ta, xa), (tb, xb), (tc, xc) = keep[-1], pts[i], pts[i + 1]
        if tb - ta <= 0 or tc - tb <= 0:
            continue
        slope_a = (xb - xa) / (tb - ta)
        slope_b = (xc - xb) / (tc - tb)
        if abs(slope_a - slope_b) > 0.5:
            keep.append(pts[i])
    if len(pts) > 1:
        keep.append(pts[-1])
    pts = keep

    expr = str(pts[-1][1])
    for i in range(len(pts) - 2, -1, -1):
        (ta, xa), (tb, xb) = pts[i], pts[i + 1]
        if xa == xb:
            seg = str(xa)
        else:
            seg = f"{xa}+{xb - xa}*(t-{ta:g})/{tb - ta:g}"
        expr = f"if(lt(t,{tb:g}),{seg},{expr})"
    return expr


def main():
    cuts_path, out_path = sys.argv[1], sys.argv[2]
    shots = []
    with open(cuts_path) as fh:
        for line in fh:
            p = line.split()
            if len(p) >= 2:
                shots.append((float(p[0]), float(p[1])))
    if not shots:
        shots = [(0.0, DUR)]

    frames, scale = load_frames()
    base = cv2.data.haarcascades
    cascades = {
        "frontal": (
            cv2.CascadeClassifier(base + "haarcascade_frontalface_default.xml"),
            cv2.CascadeClassifier(base + "haarcascade_frontalface_alt2.xml"),
        ),
        "profile": cv2.CascadeClassifier(base + "haarcascade_profileface.xml"),
    }
    min_size = max(24, int(WORK_W * 0.05))

    max_x = max(0, BW - CROP_W)
    times, targets, wide = [], [], []
    for i, fr in enumerate(frames):
        gray = cv2.equalizeHist(cv2.cvtColor(fr, cv2.COLOR_BGR2GRAY))
        boxes = [(x / scale, y / scale, w / scale, h / scale)
                 for (x, y, w, h) in detect_faces(gray, cascades, min_size)]
        if len(boxes) > 1:
            # A stray false positive on a bookshelf must not drag the framing
            # across the frame: keep only faces close in size to the biggest.
            biggest = max(b[2] * b[3] for b in boxes)
            boxes = [b for b in boxes if b[2] * b[3] >= 0.4 * biggest]
        times.append(i / SAMPLE_FPS)
        if not boxes:
            targets.append(np.nan)
            wide.append(False)
            continue
        lo = min(b[0] for b in boxes)
        hi = max(b[0] + b[2] for b in boxes)
        fw = float(np.mean([b[2] for b in boxes]))
        too_wide = (hi - lo) + 2 * MARGIN * fw > CROP_W
        wide.append(bool(too_wide))
        if too_wide:
            targets.append(np.nan)
        else:
            targets.append(min(max((lo + hi) / 2 - CROP_W / 2, 0), max_x))

    targets = np.array(targets, dtype=float)
    wide = np.array(wide, dtype=bool)
    known = ~np.isnan(targets)

    if not known.any():
        # Nothing found: show the whole frame instead of guessing a centre crop.
        lines = [(a, b, "both") for (a, b) in shots]
        with open(out_path, "w") as fh:
            for a, b, lab in lines:
                fh.write(f"{a:.2f} {b:.2f} {lab}\n")
        open(out_path + ".path", "w").close()
        print(f"auto shots: no faces found in {len(frames)} sampled frames, "
              f"framing the whole picture", file=sys.stderr)
        return

    idx = np.arange(len(targets))
    filled = np.interp(idx, idx[known], targets[known])
    filled = smooth_path(filled, max(1, int(round(SMOOTH * SAMPLE_FPS)) | 1))
    filled = np.clip(np.round(filled), 0, max_x).astype(int) // 2 * 2

    def samples(a, b):
        inside = [i for i, t in enumerate(times) if a - 1e-6 <= t < b]
        if not inside:
            inside = [min(range(len(times)), key=lambda i: abs(times[i] - (a + b) / 2))]
        return inside

    # Label every cut, then join neighbours that ended up framed the same way.
    merged = []
    for (a, b) in shots:
        inside = samples(a, b)
        wide_frac = float(np.mean(wide[inside])) if inside else 0.0
        lab = "both" if wide_frac > 0.5 else str(int(filled[inside[0]]))
        if merged and merged[-1][2] == lab and abs(merged[-1][1] - a) < 0.05:
            merged[-1] = (merged[-1][0], b, lab)
        else:
            merged.append((a, b, lab))

    with open(out_path, "w") as fh:
        for a, b, lab in merged:
            fh.write(f"{a:.2f} {b:.2f} {lab}\n")
    with open(out_path + ".path", "w") as fh:
        for a, b, lab in merged:
            if lab == "both":
                continue
            inside = samples(a, b)
            expr = piecewise([times[i] for i in inside], [filled[i] for i in inside], a)
            if expr:
                # x is repeated so an edited shot map wins over a stale path.
                fh.write(f"{a:.2f} {b:.2f} {lab} {expr}\n")

    found = int(known.sum())
    print(f"auto shots: {len(merged)} shots, faces in {found}/{len(frames)} sampled "
          f"frames, crop follows x={int(filled.min())}..{int(filled.max())}",
          file=sys.stderr)


if __name__ == "__main__":
    main()
