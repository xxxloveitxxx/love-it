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

A two-shot cannot fit a 9:16 crop. Follow the face with the strongest
lower-face motion (a lightweight active-speaker proxy), with face area as a
tie-breaker; close faces that fit are centred together. Cuts re-frame from
scratch. If no face is detected anywhere, use a centre crop rather than
opening on a wide frame with tiny faces.

Faces come from YuNet (opencv_zoo's 230 kB ONNX model, read from $YUNET_MODEL
or ./yunet.onnx) when it is present, because Haar cascades invent faces on
shelves and truck photos - on the sample episode Haar's biggest box was a
picture on the wall while the actual speaker scored lower. Haar is still
there as a fallback when the model is missing. Detection runs at WORK_W
(1280 by default) and the path is interpolated across frames where nobody was
found, then smoothed - a cut to b-roll and back does not jerk the crop.

When no face is found anywhere in the clip the whole clip is framed "both":
the full picture over a blurred fill. A blind centre crop is what makes an
auto-framed short look like it zoomed into a chest, so it is never used.
"""
import json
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
WORK_W = int(os.environ.get("WORK_W", "1280"))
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


def load_yunet():
    """The face model, if one is lying around. Returns None to use Haar."""
    here = os.path.dirname(os.path.abspath(__file__))
    for path in (os.environ.get("YUNET_MODEL", ""), "yunet.onnx",
                 os.path.join(here, "face_detection_yunet_2023mar.onnx")):
        if path and os.path.exists(path):
            try:
                return cv2.FaceDetectorYN.create(path, "", (320, 320), 0.6, 0.3, 5000)
            except cv2.error as exc:
                print(f"auto shots: cannot load {path}: {exc}", file=sys.stderr)
    return None


def detect_yunet(model, frame, scale):
    """[(x, y, w, h, score)] in source pixels."""
    _, faces = model.detect(frame)
    if faces is None:
        return []
    return [(f[0] / scale, f[1] / scale, f[2] / scale, f[3] / scale, float(f[-1]))
            for f in faces]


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


def simplify(points, tol):
    """Ramer-Douglas-Peucker: drop points within `tol` px of the line."""
    if len(points) < 3:
        return list(points)
    (ta, xa), (tb, xb) = points[0], points[-1]
    worst, worst_i = -1.0, 0
    for i in range(1, len(points) - 1):
        t, x = points[i]
        line = xa if tb == ta else xa + (xb - xa) * (t - ta) / (tb - ta)
        if abs(x - line) > worst:
            worst, worst_i = abs(x - line), i
    if worst <= tol:
        return [points[0], points[-1]]
    return simplify(points[:worst_i + 1], tol)[:-1] + simplify(points[worst_i:], tol)


def piecewise(times, xs, t0, limit=70):
    """Compact ffmpeg expression: x(t) over the shot, in shot-local seconds.

    ffmpeg's expression parser gives up somewhere around a hundred nested
    if(), and a face wobbles a few pixels every frame, so the path is
    simplified until it fits rather than emitted sample by sample.
    """
    pts = [(round(float(t) - t0, 2), int(x)) for t, x in zip(times, xs)]
    if not pts:
        return None
    pts = pts[::2] + ([pts[-1]] if len(pts) % 2 else [])
    tol = 2.0
    keep = simplify(pts, tol)
    while len(keep) > limit and tol < 64:
        tol *= 1.6
        keep = simplify(pts, tol)
    if len(keep) > limit:
        step = len(keep) // limit + 1
        keep = keep[::step] + [keep[-1]]

    expr = str(keep[-1][1])
    for i in range(len(keep) - 2, -1, -1):
        (ta, xa), (tb, xb) = keep[i], keep[i + 1]
        if xa == xb:
            seg = str(xa)
        else:
            seg = f"{xa}+{xb - xa}*(t-{ta:g})/{tb - ta:g}"
        expr = f"if(lt(t,{tb:g}),{seg},{expr})"
    return expr



def mouth_motion(gray, previous_gray, box, scale):
    """Frame-to-frame activity in the mouth region of one detected face.

    YuNet confidence measures whether something looks like a face, not
    whether that person is speaking. Compare the lower central face region
    across samples instead. The score is deliberately only a tie-breaker:
    camera movement and facial expressions can also create motion.
    """
    if previous_gray is None:
        return 0.0
    x, y, w, h = (int(round(v * scale)) for v in box[:4])
    if w < 12 or h < 12:
        return 0.0
    # Mouth ROI: central 64% of the face, lower 38%.
    x0 = max(0, x + int(w * 0.18))
    x1 = min(gray.shape[1], x + int(w * 0.82))
    y0 = max(0, y + int(h * 0.58))
    y1 = min(gray.shape[0], y + int(h * 0.96))
    if x1 - x0 < 4 or y1 - y0 < 4:
        return 0.0
    current = cv2.resize(gray[y0:y1, x0:x1], (24, 12))
    previous = cv2.resize(previous_gray[y0:y1, x0:x1], (24, 12))
    return float(cv2.absdiff(current, previous).mean())


def add_mouth_activity(boxes, gray, previous_gray, scale):
    return [tuple(box) + (mouth_motion(gray, previous_gray, box, scale),)
            for box in boxes]

def pick_subject(boxes, subject):
    """Where the middle of the crop goes, and whether to trust it yet.

    The subject is selected using lower-face motion, not detector confidence.
    A clearly more active second face can take over; the path is smoothed
    downstream. Cuts reset the subject, so a new shot re-frames.
    """
    # A face detector's confidence is not a speaking score. Prefer visible
    # lower-face motion (a rough lip-motion proxy), then face area. This works
    # across sources without relying on a named host or fixed screen position.
    best = max(boxes, key=lambda b: (b[5] if len(b) > 5 else 0.0,
                                    b[2] * b[3]))
    best_x = best[0] + best[2] / 2
    if subject is None:
        return best_x, best_x, True

    fw = float(np.mean([b[2] for b in boxes]))
    tol = max(0.5 * fw, 0.10 * CROP_W)
    near = min(boxes, key=lambda b: abs(b[0] + b[2] / 2 - subject))
    subject_x = near[0] + near[2] / 2
    current_motion = near[5] if len(near) > 5 else 0.0
    candidate_motion = best[5] if len(best) > 5 else 0.0
    # Switch only when another face has clearly more mouth-region movement;
    # the moving crop is smoothed downstream to avoid a hard snap.
    if abs(best_x - subject_x) > tol and candidate_motion > max(3.0, current_motion * 1.6):
        subject_x = best_x
    elif abs(subject_x - subject) > tol:
        return subject, subject, False

    lo = min(b[0] for b in boxes)
    hi = max(b[0] + b[2] for b in boxes)
    if (hi - lo) + 2 * MARGIN * fw <= CROP_W:
        # Everyone in frame fits in the crop: sit between them.
        return (lo + hi) / 2, subject_x, True
    return subject_x, subject_x, True


def write_faces(out_path, shots, times, ftop, fbot, fcx):
    """Per-shot face band, in picture pixels, for the headline guard."""
    rows = []
    for (a, b, *_rest) in shots:
        idx = [i for i, t in enumerate(times) if a - 1e-6 <= t < b]
        tops = [ftop[i] for i in idx if not np.isnan(ftop[i])]
        bots = [fbot[i] for i in idx if not np.isnan(fbot[i])]
        cxs = [fcx[i] for i in idx if not np.isnan(fcx[i])]
        if not tops:
            continue
        rows.append({
            "a": round(float(a), 2), "b": round(float(b), 2),
            "top": int(round(min(tops))), "bottom": int(round(max(bots))),
            "cx": int(round(float(np.median(cxs)))),
            "cy": int(round((min(tops) + max(bots)) / 2)),
        })
    payload = {"crop_w": CROP_W, "crop_h": BH, "shots": rows}
    try:
        with open(out_path + ".faces.json", "w") as fh:
            json.dump(payload, fh, indent=1)
    except OSError:
        pass


def main():
    cuts_path, out_path = sys.argv[1], sys.argv[2]
    # The output commonly lives under clips/, which may not exist yet on a
    # fresh pipeline run. Create it before writing maps or face metadata.
    out_dir = os.path.dirname(os.path.abspath(out_path))
    os.makedirs(out_dir, exist_ok=True)
    shots = []
    with open(cuts_path) as fh:
        for line in fh:
            p = line.split()
            if len(p) >= 2:
                shots.append((float(p[0]), float(p[1])))
    if not shots:
        shots = [(0.0, DUR)]

    frames, scale = load_frames()
    yunet = load_yunet()
    cascades = {}
    if yunet is not None:
        yunet.setInputSize((WORK_W, frames.shape[1]))
    else:
        print("auto shots: no yunet.onnx (or $YUNET_MODEL) in sight, falling "
              "back to Haar cascades; framing will be worse", file=sys.stderr)
        base = cv2.data.haarcascades
        cascades = {
            "frontal": (
                cv2.CascadeClassifier(base + "haarcascade_frontalface_default.xml"),
                cv2.CascadeClassifier(base + "haarcascade_frontalface_alt2.xml"),
            ),
            "profile": cv2.CascadeClassifier(base + "haarcascade_profileface.xml"),
        }
    min_size = max(24, int(WORK_W * 0.03))

    max_x = max(0, BW - CROP_W)
    times, targets = [], []
    # The face band (top/bottom/centre) in picture pixels, for whatever needs
    # to keep graphics off the face. Detection is untouched; this is geometry.
    ftop, fbot, fcx = [], [], []
    subject = None
    shot = 0
    previous_gray = None
    for i, fr in enumerate(frames):
        t = i / SAMPLE_FPS
        # A cut re-frames from scratch: whoever is in the new shot is the
        # subject, we do not drag the old position across it.
        while shot + 1 < len(shots) and t >= shots[shot][1] - 1e-6:
            shot += 1
            subject = None
        gray = cv2.equalizeHist(cv2.cvtColor(fr, cv2.COLOR_BGR2GRAY))
        if yunet is not None:
            boxes = detect_yunet(yunet, fr, scale)
        else:
            boxes = [(x / scale, y / scale, w / scale, h / scale, 1.0)
                     for (x, y, w, h) in detect_faces(gray, cascades, min_size)]
        boxes = add_mouth_activity(boxes, gray, previous_gray, scale)
        previous_gray = gray
        if len(boxes) > 1:
            # A stray false positive on a bookshelf must not drag the framing
            # across the frame: keep only faces close in size to the biggest.
            biggest = max(b[2] * b[3] for b in boxes)
            boxes = [b for b in boxes if b[2] * b[3] >= 0.4 * biggest]
        times.append(t)
        if not boxes:
            targets.append(np.nan)
            ftop.append(np.nan)
            fbot.append(np.nan)
            fcx.append(np.nan)
            continue

        ftop.append(min(b[1] for b in boxes))
        fbot.append(max(b[1] + b[3] for b in boxes))
        fcx.append(float(np.mean([b[0] + b[2] / 2 for b in boxes])))

        centre, subject, found = pick_subject(boxes, subject)
        if not found:
            # The face we were following is not here: hold this position
            # rather than snap to whoever else was detected.
            targets.append(np.nan)
            continue
        targets.append(min(max(centre - CROP_W / 2, 0), max_x))

    targets = np.array(targets, dtype=float)
    # A single detection that is not repeated nearby a moment later is noise
    # (a pattern in the background, a face-like shape on a shelf). Real faces
    # stay put across samples, so require that support before believing one.
    reach = max(1, int(round(SAMPLE_FPS * 0.75)))
    for i in np.flatnonzero(~np.isnan(targets)):
        lo, hi = max(0, i - reach), min(len(targets), i + reach + 1)
        around = targets[lo:hi]
        around = around[~np.isnan(around)]
        if np.sum(np.abs(around - targets[i]) <= 0.25 * CROP_W) < 3:
            targets[i] = np.nan
    known = ~np.isnan(targets)

    if not known.any():
        # Keep portrait framing when detection fails. A blurred full-frame
        # fallback makes the opening speaker tiny; use the centre crop instead.
        lines = [(a, b, "center") for (a, b) in shots]
        with open(out_path, "w") as fh:
            for a, b, lab in lines:
                fh.write(f"{a:.2f} {b:.2f} {lab}\\n")
        open(out_path + ".path", "w").close()
        write_faces(out_path, shots, times, ftop, fbot, fcx)
        print(f"auto shots: no faces found in {len(frames)} sampled frames, "
              f"using the centre-crop fallback", file=sys.stderr)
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
        lab = str(int(filled[inside[0]]))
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

    write_faces(out_path, merged, times, ftop, fbot, fcx)

    found = int(known.sum())
    print(f"auto shots: {len(merged)} shots, faces in {found}/{len(frames)} sampled "
          f"frames, crop follows x={int(filled.min())}..{int(filled.max())}",
          file=sys.stderr)


if __name__ == "__main__":
    main()
