#!/usr/bin/env python3
"""Pick a crop position for every shot automatically by finding faces.

Usage:
  auto_shots.py cuts.txt out.txt  (env: see below)

cuts.txt   lines of "start end <anything>" (clip-relative seconds), as written
           by `make_short.sh --detect`.
out.txt    same lines with the third column replaced by a crop x (pixels,
           relative to the content box) or "both" for wide multi-person shots.

Env: SRC START DUR BOX_X BOX_Y BOX_W BOX_H CROP_W [SAMPLE_FPS] [FACE_MARGIN]

Uses OpenCV's bundled Haar cascades (no model download). It is a heuristic:
one person  -> centre the crop on them
two people that fit in the crop -> centre between them
people too far apart / nobody found -> "both" (full width over blurred fill)
You can always hand-edit the result and pass it back as SHOTS=...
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
SAMPLE_FPS = float(os.environ.get("SAMPLE_FPS", "3"))
MARGIN = float(os.environ.get("FACE_MARGIN", "0.35"))  # head-room around faces, fraction of face width
FFMPEG = os.environ.get("FFMPEG", "ffmpeg")
WORK_W = 640  # detection resolution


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


def detect_faces(frame, cascades, min_size):
    gray = cv2.equalizeHist(cv2.cvtColor(frame, cv2.COLOR_BGR2GRAY))
    w = gray.shape[1]
    found = []
    frontal, profile = cascades
    for (x, y, fw, fh) in frontal.detectMultiScale(gray, 1.1, 5, minSize=(min_size, min_size)):
        found.append((int(x), int(y), int(fw), int(fh)))
    for (x, y, fw, fh) in profile.detectMultiScale(gray, 1.1, 5, minSize=(min_size, min_size)):
        found.append((int(x), int(y), int(fw), int(fh)))
    flipped = cv2.flip(gray, 1)
    for (x, y, fw, fh) in profile.detectMultiScale(flipped, 1.1, 5, minSize=(min_size, min_size)):
        found.append((int(w - x - fw), int(y), int(fw), int(fh)))
    return nms(found)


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
    cascades = (
        cv2.CascadeClassifier(base + "haarcascade_frontalface_default.xml"),
        cv2.CascadeClassifier(base + "haarcascade_profileface.xml"),
    )
    min_size = max(24, int(WORK_W * 0.07))
    per_frame = []  # (t, [boxes in content-box pixels])
    for i, fr in enumerate(frames):
        boxes = [(x / scale, y / scale, w / scale, h / scale) for (x, y, w, h) in detect_faces(fr, cascades, min_size)]
        per_frame.append((i / SAMPLE_FPS, boxes))

    max_x = max(0, BW - CROP_W)
    out = []
    prev_x = max_x // 2
    for (a, b) in shots:
        extents = []
        for t, boxes in per_frame:
            if a - 1e-6 <= t < b and boxes:
                lo = min(bx for bx, _, _, _ in boxes)
                hi = max(bx + bw for bx, _, bw, _ in boxes)
                fw = float(np.mean([bw for _, _, bw, _ in boxes]))
                extents.append((lo, hi, fw))
        if not extents:
            # Nobody found: hold the previous framing instead of jumping to centre.
            x = prev_x
            label = str(x // 2 * 2)
        else:
            lo = float(np.median([e[0] for e in extents]))
            hi = float(np.median([e[1] for e in extents]))
            fw = float(np.median([e[2] for e in extents]))
            need = (hi - lo) + 2 * MARGIN * fw
            if need > CROP_W:
                label = "both"
                x = prev_x
            else:
                x = int(round((lo + hi) / 2 - CROP_W / 2))
                x = min(max(x, 0), max_x)
                x = x // 2 * 2
                label = str(x)
        if label != "both":
            prev_x = x
        out.append((a, b, label))

    # Merge neighbouring shots that ended up with identical framing.
    merged = []
    for a, b, lab in out:
        if merged and merged[-1][2] == lab and abs(merged[-1][1] - a) < 0.05:
            merged[-1] = (merged[-1][0], b, lab)
        else:
            merged.append((a, b, lab))
    with open(out_path, "w") as fh:
        for a, b, lab in merged:
            fh.write(f"{a:.2f} {b:.2f} {lab}\n")
    found = sum(1 for _, bx in per_frame if bx)
    print(f"auto shots: {len(merged)} shots, faces in {found}/{len(per_frame)} sampled frames", file=sys.stderr)


if __name__ == "__main__":
    main()
