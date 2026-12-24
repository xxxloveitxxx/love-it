#!/usr/bin/env bash
set -euo pipefail

# Podcast short renderer.
#
# Usage:
#   ./make_short.sh --detect          # write shots.txt, edit it, then run normally
#   ./make_short.sh --thumbs          # contact sheet of one frame per shot
#   ./make_short.sh
#   START=1441 END=1505 SPEAKER_X=right ./make_short.sh
#   SHOTS=shots.txt ./make_short.sh
#
# START/END are the window of SRC to render. The GitHub workflow does not guess
# them: it transcribes the whole source, runs scripts/pick_moment.py to choose
# the best sentence-aligned moment, and passes the result in. To do the same by
# hand, transcribe the source and run:
#   python3 scripts/pick_moment.py words.full.json 60 pick.json
#
# Shot map lines (times relative to the clip, x = left|center|right|both|pixels):
#   0.00 6.20 left
#   6.20 12.40 both
#   12.40 20.00 right
#
# Captions are generated from an SRT. Times are auto-detected as absolute
# (episode time) or clip-relative. Set SRT_OFFSET=0 or SRT_OFFSET=<seconds>
# to override.
#
# --detect uses ffmpeg + python3 only. If cuts are missed, lower
# DETECT_THRESHOLD (e.g. 5); if it over-splits, raise it (e.g. 15).
#
# Quality features (all on by default unless noted):
#   AUTOCROP=1        strip black letterbox/pillarbox bars before framing
#   AUTO_SHOTS=1      (off by default) follow the speaker's face: the crop
#                     slides with them inside a shot instead of freezing one
#                     position, and a shot with nobody in it holds the last
#                     good framing. If no face is found at all the whole clip
#                     is framed "both" rather than centre-cropped. Needs
#                     python3 + opencv-python-headless<5. Writes
#                     AUTO_SHOTS_OUT (shots.auto.txt, hand-editable; edit x
#                     and the tracked path is dropped for that shot).
#   MAX_UPSCALE=2.7   if the speaker crop would be enlarged more than this,
#                     auto shots use the sharper "both" layout instead
#   LOUDNORM=1        two-pass loudness normalisation to LOUDNORM_I (-14 LUFS)
#   WORDS_JSON=f.json word-by-word captions from per-word timings
#                     (scripts/transcribe.py writes captions.words.json)
#   TRIM_SILENCE=1    cut pauses longer than MIN_PAUSE and drop fillers, using
#                     WORDS_JSON timings. Needs python3. Captions, audio and
#                     the shot map are all remapped, so they stay in sync.
#   MIN_PAUSE=0.4     pauses longer than this are trimmed to TRIM_PAD on each
#                     side; MIN_CUT=0.08 skips cuts too short to be worth it
#   FILLERS=um,uh,... words to drop (also removed from the captions)
#   GRAPHICS=1        plan and burn on-screen graphics: callouts for
#                     exclamations, an optional progress bar. The
#                     plan is written to GRAPHICS_OUT so you can hand-edit it.
#   GRAPHICS_LLM=1    let an OpenAI-compatible model pick the moments instead
#                     of the rules (needs GRAPHICS_LLM_KEY); falls back to the
#                     rules on any error
#   GRAPHICS_MAX=6    cap on graphics items; GRAPHICS_SAFE=reels|tiktok|none
#                     reserves the platform's UI chrome
#   GRAPHICS_TITLE=   the hook to show at the top for the first seconds, above
#                     the speaker's head; nothing else is drawn up there while
#                     it is on screen
#   HEADLINE=auto     where that hook goes: auto keeps it off the face (above
#                     the head when there is room, lower third when the crop
#                     is too tight), on always uses the top band, off drops it.
#                     Needs AUTO_SHOTS for the face geometry; without it the
#                     top band is used.
#   EMPHASIS=1        (off by default) punch in on the line that carries the
#                     claim: 1.00 -> 1.08 over 0.4s, hold, ease back, centred
#                     on the face. EMPHASIS_START/END still override the pick;
#                     EMPHASIS_PUNCH sets the amount.
#   MUSIC=low         (off by default) a bed under the voice, ducked by it:
#                     off | low | normal. MUSIC_FILE plays a real track instead
#                     of the generated placeholder pad.
#   SFX=on            (off by default) a whoosh as each explainer takeover
#                     starts. Both are mixed in their own pass, so the voice
#                     pass and the captions are untouched.
#   WORDS_PER_PHRASE=6  caption grouping: a phrase stays together up to this
#                     many words or WORD_MAX_CHARS (24) characters, and breaks
#                     early on punctuation or a PHRASE_PAUSE (0.35s) gap
#   EXPLAIN=1         cut away to a drawn scene for a few seconds at a time: a
#                     vessel filling up, one idea branching into its effects, a
#                     chain of steps, bars for numbers. The frame goes black or
#                     blurred, the talker shrinks into a corner and the scene
#                     shows the point instead of restating it. Needs an LLM key.
#   EXPLAIN_BG=black  black or blur behind the scene
#   EXPLAIN_PIP=rect  keep the talker in the corner (rect) or drop him (none)
#   EXPLAIN_SS=1.5    supersampling of the scene render, higher is cleaner and
#                     slower
#   EXPLAIN_OUT=explain.json  where the plan is written; EXPLAIN_PLAN replays a
#                     saved one
#   EXPLAIN_FRAMES=3  source frames sampled for visual context (0-4; needs ffmpeg)
#   CAPTION_PRESET=pop  big uppercase captions with the spoken word highlighted
#   NO_CAPTIONS=1     skip burned-in captions (source already has them)

FFMPEG="${FFMPEG:-ffmpeg}"
FFPROBE="${FFPROBE:-ffprobe}"

SRC="${SRC:-huberman-bulletproof-mind.mp4}"
SRT="${SRT:-shorts/short_morning_person.srt}"
OUT="${OUT:-shorts/short_morning_person_fixed.mp4}"
ASS="${ASS:-shorts/word_captions.ass}"
SHOTS="${SHOTS:-}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

AUTOCROP="${AUTOCROP:-1}"
BAR_LIMIT="${BAR_LIMIT:-20}"
AUTO_SHOTS="${AUTO_SHOTS:-0}"
AUTO_SHOTS_OUT="${AUTO_SHOTS_OUT:-shots.auto.txt}"
AUTO_SHOTS_PATH="${AUTO_SHOTS_OUT}.path"
MAX_UPSCALE="${MAX_UPSCALE:-2.7}"
LOUDNORM="${LOUDNORM:-1}"
LOUDNORM_I="${LOUDNORM_I:--14}"
WORDS_JSON="${WORDS_JSON:-}"
HILITE="${HILITE:-&H0000FFFF}"
NO_CAPTIONS="${NO_CAPTIONS:-0}"

TRIM_SILENCE="${TRIM_SILENCE:-0}"
MIN_PAUSE="${MIN_PAUSE:-0.4}"
TRIM_PAD="${TRIM_PAD:-0.05}"
MIN_CUT="${MIN_CUT:-0.08}"
FILLERS="${FILLERS:-um,umm,uh,uhh,uhm,erm,er,hmm,hm,mm,mmm,mhm}"

GRAPHICS="${GRAPHICS:-0}"
GRAPHICS_OUT="${GRAPHICS_OUT:-graphics.json}"
GRAPHICS_PLAN="${GRAPHICS_PLAN:-}"
GRAPHICS_MAX="${GRAPHICS_MAX:-6}"
GRAPHICS_TITLE="${GRAPHICS_TITLE:-}"
GRAPHICS_TITLE_HOLD="${GRAPHICS_TITLE_HOLD:-5}"
# auto keeps the hook off the speaker's face (above the head when there is
# room, lower third when there is not); on always uses the top band; off
# drops it. Face geometry comes from the auto-shot pass.
HEADLINE="${HEADLINE:-auto}"
FACE_MARGIN_PX="${FACE_MARGIN_PX:-28}"
# Headline styling: a clean sans base with ONE handwritten, yellow emphasis
# word and no filled box. Defaults are the Phase-0 look and are shared with
# the Remotion canvas through timeline.json.
HEADLINE_FONT_SANS="${HEADLINE_FONT_SANS:-Inter}"
HEADLINE_HAND_FONT="${HEADLINE_HAND_FONT:-caveat}"
HEADLINE_KEYWORD="${HEADLINE_KEYWORD:-auto}"
HEADLINE_TRACKING="${HEADLINE_TRACKING:--2}"
HEADLINE_SHADOW="${HEADLINE_SHADOW:-2}"
HEADLINE_OUTLINE="${HEADLINE_OUTLINE:-1}"
HEADLINE_SIZE="${HEADLINE_SIZE:-64}"
HEADLINE_HAND_SCALE="${HEADLINE_HAND_SCALE:-1.28}"
HEADLINE_COLOR="${HEADLINE_COLOR:-#FFFFFF}"
HEADLINE_KEYWORD_COLOR="${HEADLINE_KEYWORD_COLOR:-#FFE100}"
# Caption polish: tighter tracking and a soft drop shadow under the outline.
CAPTION_TRACKING="${CAPTION_TRACKING:--1}"
CAPTION_SHADOW="${CAPTION_SHADOW:-2}"
# Which renderer the workflow runs. ffmpeg is the baseline; remotion is the
# React canvas; both renders them side by side in CI.
RENDERER="${RENDERER:-ffmpeg}"
FONT_DIR="${FONT_DIR:-$SCRIPT_DIR/fonts}"
GRAPHICS_SAFE="${GRAPHICS_SAFE:-reels}"
GRAPHICS_PROGRESS="${GRAPHICS_PROGRESS:-1}"
GRAPHICS_LLM="${GRAPHICS_LLM:-0}"
GRAPHICS_LLM_MODEL="${GRAPHICS_LLM_MODEL:-gpt-4o-mini}"
GRAPHICS_LLM_BASE_URL="${GRAPHICS_LLM_BASE_URL:-https://api.openai.com/v1}"
GRAPHICS_LLM_KEY="${GRAPHICS_LLM_KEY:-${OPENAI_API_KEY:-}}"

EXPLAIN="${EXPLAIN:-0}"
EXPLAIN_OUT="${EXPLAIN_OUT:-explain.json}"
EXPLAIN_PLAN="${EXPLAIN_PLAN:-}"
EXPLAIN_BG="${EXPLAIN_BG:-black}"
EXPLAIN_PIP="${EXPLAIN_PIP:-rect}"
EXPLAIN_LLM="${EXPLAIN_LLM:-1}"
EXPLAIN_LLM_MODEL="${EXPLAIN_LLM_MODEL:-nvidia/nemotron-3.5-super-vl-120b-a12b}"
EXPLAIN_LLM_BASE_URL="${EXPLAIN_LLM_BASE_URL:-https://integrate.api.nvidia.com/v1}"
EXPLAIN_LLM_KEY="${EXPLAIN_LLM_KEY:-${NVIDIA_API_KEY:-}}"
EXPLAIN_SPANS="${EXPLAIN_SPANS:-3}"
EXPLAIN_MIN="${EXPLAIN_MIN:-3.5}"
EXPLAIN_MAX="${EXPLAIN_MAX:-6.0}"
EXPLAIN_FRAMES="${EXPLAIN_FRAMES:-3}"

START="${START:-1441}"
END="${END:-1505}"

SPEAKER_X="${SPEAKER_X:-center}"
CROP_W="${CROP_W:-}"
CROP_H="${CROP_H:-}"
OUT_W="${OUT_W:-1080}"
OUT_H="${OUT_H:-1920}"
FPS="${FPS:-30}"

MAX_CHARS="${MAX_CHARS:-26}"
MAX_LINES="${MAX_LINES:-2}"
MIN_CUE="${MIN_CUE:-0.8}"
UPPERCASE="${UPPERCASE:-0}"
FONT="${FONT:-DejaVu Sans}"
FONT_SIZE="${FONT_SIZE:-64}"
PRIMARY="${PRIMARY:-&H00FFFFFF}"
SECONDARY="${SECONDARY:-&H000000FF}"
OUTLINE_COLOR="${OUTLINE_COLOR:-&H00000000}"
BACK_COLOR="${BACK_COLOR:-&H00000000}"
BOLD="${BOLD:--1}"
OUTLINE="${OUTLINE:-5}"
SHADOW="${SHADOW:-0}"
ALIGNMENT="${ALIGNMENT:-2}"
MARGIN_V="${MARGIN_V:-225}"
MARGIN_L="${MARGIN_L:-60}"
MARGIN_R="${MARGIN_R:-60}"
FADE="${FADE:-60}"
SRT_OFFSET="${SRT_OFFSET:-auto}"

CAPTION_PRESET="${CAPTION_PRESET:-custom}"
CAPTION_FONT="${CAPTION_FONT:-}"
CAPTION_SIZE="${CAPTION_SIZE:-}"
CAPTION_COLOR="${CAPTION_COLOR:-}"
CAPTION_OUTLINE_COLOR="${CAPTION_OUTLINE_COLOR:-}"
CAPTION_OUTLINE="${CAPTION_OUTLINE:-}"
CAPTION_SHADOW="${CAPTION_SHADOW:-}"
CAPTION_UPPERCASE="${CAPTION_UPPERCASE:-}"
CAPTION_ALIGNMENT="${CAPTION_ALIGNMENT:-}"
CAPTION_MARGIN_V="${CAPTION_MARGIN_V:-}"
# Caption grouping. A phrase stays on screen together: it ends at
# punctuation, at a pause longer than PHRASE_PAUSE, or when it hits
# WORDS_PER_PHRASE / WORD_MAX_CHARS (the character budget is soft, so a
# phrase is never split one letter over the limit).
WORDS_PER_PHRASE="${WORDS_PER_PHRASE:-6}"
WORD_MAX_CHARS_WAS_SET="${WORD_MAX_CHARS+x}"
WORD_MAX_CHARS="${WORD_MAX_CHARS:-24}"
PHRASE_PAUSE="${PHRASE_PAUSE:-0.35}"
POP_SCALE="${POP_SCALE:-100}"

# A bed under the voice and a whoosh on each takeover. Both are generated
# here, so nothing copyrighted ships with the repo: swap MUSIC_FILE for a
# licensed track and the mixing stays the same. Off by default.
MUSIC="${MUSIC:-off}"
MUSIC_FILE="${MUSIC_FILE:-}"
MUSIC_DUCK="${MUSIC_DUCK:-0.05}"
SFX="${SFX:-off}"
SFX_SPANS=()

MOTION="${MOTION:-none}"
MOTION_STRENGTH="${MOTION_STRENGTH:-0.06}"

# EMPHASIS=1 punches in on the line that carries the claim, without you
# naming it: 1.00 -> EMPHASIS_PUNCH over 0.4s, hold, ease back. Off by
# default. Naming EMPHASIS_START/EMPHASIS_END by hand still wins, and keeps
# the older hard zoom-in unless you set EMPHASIS_MOTION=punch yourself.
EMPHASIS="${EMPHASIS:-0}"
EMPHASIS_PUNCH="${EMPHASIS_PUNCH:-0.08}"
EMPHASIS_START="${EMPHASIS_START:-}"
EMPHASIS_END="${EMPHASIS_END:-}"
EMPHASIS_MOTION="${EMPHASIS_MOTION:-zoom-in}"
EMPHASIS_STRENGTH="${EMPHASIS_STRENGTH:-0.12}"
EMPHASIS_COLOR="${EMPHASIS_COLOR:-&H0000FFFF}"
EMPHASIS_SIZE="${EMPHASIS_SIZE:-72}"
EMPHASIS_OUTLINE="${EMPHASIS_OUTLINE:-6}"
EMPHASIS_BOLD="${EMPHASIS_BOLD:--1}"
EMPHASIS_ACTIVE=0

PRESET="${PRESET:-veryfast}"
CRF="${CRF:-23}"
THREADS="${THREADS:-2}"
AUDIO_BITRATE="${AUDIO_BITRATE:-128k}"

SHOTS_OUT="${SHOTS_OUT:-shots.txt}"
SHEET="${SHEET:-shots_sheet.jpg}"
DETECT_FPS="${DETECT_FPS:-10}"
DETECT_THRESHOLD="${DETECT_THRESHOLD:-8}"
DETECT_W="${DETECT_W:-128}"
DETECT_H="${DETECT_H:-72}"

die() { printf 'error: %s\n' "$*" >&2; exit 1; }

case "$CAPTION_PRESET" in
    custom) ;;
    clean)
        FONT="DejaVu Sans"; FONT_SIZE=64; PRIMARY="&H00FFFFFF"; OUTLINE_COLOR="&H00000000"; BOLD=-1; OUTLINE=5; SHADOW=0; UPPERCASE=0
        ;;
    bold-yellow)
        FONT="DejaVu Sans"; FONT_SIZE=72; PRIMARY="&H0000FFFF"; OUTLINE_COLOR="&H00000000"; BOLD=-1; OUTLINE=6; SHADOW=0; UPPERCASE=0
        ;;
    tiktok)
        FONT="DejaVu Sans"; FONT_SIZE=78; PRIMARY="&H00FFFFFF"; OUTLINE_COLOR="&H00000000"; BOLD=-1; OUTLINE=7; SHADOW=0; UPPERCASE=1
        ;;
    minimal)
        FONT="DejaVu Sans"; FONT_SIZE=54; PRIMARY="&H00FFFFFF"; OUTLINE_COLOR="&H00000000"; BOLD=0; OUTLINE=2; SHADOW=0; UPPERCASE=0
        ;;
    pop)
        # Word-by-word look. With WORDS_JSON the spoken word is highlighted;
        # without it this is a bold uppercase style on regular cues. Inter is
        # bundled in fonts/ so a headless runner renders the same glyphs.
        FONT="Inter"; FONT_SIZE=80; PRIMARY="&H00FFFFFF"; OUTLINE_COLOR="&H00000000"; BOLD=-1; OUTLINE=4; SHADOW=0; UPPERCASE=1
        MARGIN_V=480; MAX_CHARS=16
        if [[ "$WORD_MAX_CHARS_WAS_SET" != "x" ]]; then WORD_MAX_CHARS=16; fi
        ;;
    *) die "bad CAPTION_PRESET: $CAPTION_PRESET" ;;
esac

if [[ -n "$CAPTION_FONT" ]]; then FONT="$CAPTION_FONT"; fi
if [[ -n "$CAPTION_SIZE" ]]; then FONT_SIZE="$CAPTION_SIZE"; fi
if [[ -n "$CAPTION_COLOR" ]]; then PRIMARY="$CAPTION_COLOR"; fi
if [[ -n "$CAPTION_OUTLINE_COLOR" ]]; then OUTLINE_COLOR="$CAPTION_OUTLINE_COLOR"; fi
if [[ -n "$CAPTION_OUTLINE" ]]; then OUTLINE="$CAPTION_OUTLINE"; fi
if [[ -n "$CAPTION_SHADOW" ]]; then SHADOW="$CAPTION_SHADOW"; fi
if [[ -n "$CAPTION_UPPERCASE" ]]; then UPPERCASE="$CAPTION_UPPERCASE"; fi
if [[ -n "$CAPTION_ALIGNMENT" ]]; then ALIGNMENT="$CAPTION_ALIGNMENT"; fi
if [[ -n "$CAPTION_MARGIN_V" ]]; then MARGIN_V="$CAPTION_MARGIN_V"; fi

case "$MOTION" in
    none|zoom-in|zoom-out|pan-left|pan-right) ;;
    *) die "bad MOTION: $MOTION" ;;
esac
if [[ "$MOTION" != "none" ]]; then
    awk -v s="$MOTION_STRENGTH" 'BEGIN { exit !(s > 0 && s < 0.5) }' || die "MOTION_STRENGTH must be between 0 and 0.5"
fi

case "$TRIM_SILENCE" in
    0|1) ;;
    *) die "TRIM_SILENCE must be 0 or 1" ;;
esac
if [[ "$TRIM_SILENCE" == "1" ]]; then
    awk -v p="$MIN_PAUSE" -v d="$TRIM_PAD" -v c="$MIN_CUT" 'BEGIN { exit !(p > 0 && d >= 0 && c >= 0) }' \
        || die "MIN_PAUSE must be > 0; TRIM_PAD and MIN_CUT must be >= 0"
fi

case "$GRAPHICS" in
    0|1) ;;
    *) die "GRAPHICS must be 0 or 1" ;;
esac
case "$GRAPHICS_SAFE" in
    reels|tiktok|none) ;;
    *) die "GRAPHICS_SAFE must be reels, tiktok or none" ;;
esac
if [[ "$GRAPHICS" == "1" ]]; then
    [[ "$GRAPHICS_MAX" =~ ^[0-9]+$ ]] && (( GRAPHICS_MAX > 0 )) \
        || die "GRAPHICS_MAX must be a positive integer"
fi

case "$MUSIC" in
    off|low|normal) ;;
    *) die "MUSIC must be off, low or normal" ;;
esac
if [[ -n "$MUSIC_FILE" && ! -f "$MUSIC_FILE" ]]; then
    die "MUSIC_FILE not found: $MUSIC_FILE"
fi
case "$SFX" in
    off|0|on|1) ;;
    *) die "SFX must be on or off" ;;
esac

case "$EXPLAIN" in
    0|1) ;;
    *) die "EXPLAIN must be 0 or 1" ;;
esac
case "$EXPLAIN_BG" in
    black|blur) ;;
    *) die "EXPLAIN_BG must be black or blur" ;;
esac
case "$EXPLAIN_PIP" in
    rect|none) ;;
    *) die "EXPLAIN_PIP must be rect or none" ;;
esac

MODE="${1:-}"
case "$MODE" in
    ""|"--detect"|"--thumbs") ;;
    "-h"|"--help") awk 'NR > 3 && /^#/ { sub(/^# ?/, ""); print; next } NR > 3 { exit }' "$0"; exit 0 ;;
    *) die "unknown argument: $MODE" ;;
esac

[[ -f "$SRC" ]] || die "source not found: $SRC"
is_seconds() { [[ "$1" =~ ^[0-9]+([.][0-9]+)?$ ]]; }
is_seconds "$START" && is_seconds "$END" || die "START and END must be seconds"
DUR=$(awk -v a="$START" -v b="$END" 'BEGIN { printf "%.3f", b - a }')
# Preserve original inputs before silence trimming rewrites SRC/START/DUR.
INPUT_SOURCE="$SRC"
INPUT_START="$START"
INPUT_END="$END"
INPUT_WORDS="$WORDS_JSON"
awk -v d="$DUR" 'BEGIN { exit !(d > 0) }' || die "END must be greater than START"

case "$EMPHASIS" in
    0|1) ;;
    *) die "EMPHASIS must be 0 or 1" ;;
esac
if [[ "$EMPHASIS" == "1" && -z "$EMPHASIS_START" && -z "$EMPHASIS_END" ]]; then
    if [[ -n "$WORDS_JSON" && -f "$WORDS_JSON" ]]; then
        money=$(DUR="$DUR" SCRIPT_DIR="$SCRIPT_DIR" python3 - "$WORDS_JSON" <<'PY' || true
import json, os, sys
sys.path.insert(0, os.path.join(os.environ["SCRIPT_DIR"], "scripts"))
import caption_text as ct
words = ct.normalize([dict(w) for w in json.load(open(sys.argv[1]))])
start, end = ct.money_line(words, float(os.environ["DUR"]))
print(f"{start:.2f}", f"{end:.2f}")
PY
)
        if [[ -n "$money" ]]; then
            read -r EMPHASIS_START EMPHASIS_END <<< "$money"
            EMPHASIS_MOTION=punch
            EMPHASIS_STRENGTH="$EMPHASIS_PUNCH"
            printf 'emphasis: punching in on %ss-%ss\n' "$EMPHASIS_START" "$EMPHASIS_END" >&2
        else
            printf 'warning: EMPHASIS=1 but no word timings to pick a line from\n' >&2
        fi
    else
        printf 'warning: EMPHASIS=1 needs WORDS_JSON to pick the money line\n' >&2
    fi
fi

if [[ -n "$EMPHASIS_START" || -n "$EMPHASIS_END" ]]; then
    [[ -n "$EMPHASIS_START" && -n "$EMPHASIS_END" ]] || die "set both EMPHASIS_START and EMPHASIS_END"
    if ! [[ "$EMPHASIS_START" =~ ^[0-9]+([.][0-9]+)?$ && "$EMPHASIS_END" =~ ^[0-9]+([.][0-9]+)?$ ]]; then
        die "EMPHASIS_START and EMPHASIS_END must be seconds"
    fi
    if ! awk -v s="$EMPHASIS_START" -v e="$EMPHASIS_END" -v d="$DUR" 'BEGIN { exit !(s >= 0 && e <= d && e > s) }'; then
        die "emphasis window must satisfy 0 <= start < end <= $DUR"
    fi
    EMPHASIS_ACTIVE=1
fi

case "$EMPHASIS_MOTION" in
    none|zoom-in|zoom-out|pan-left|pan-right|punch) ;;
    *) die "bad EMPHASIS_MOTION: $EMPHASIS_MOTION" ;;
esac
if [[ "$EMPHASIS_ACTIVE" == "1" && "$EMPHASIS_MOTION" != "none" ]]; then
    awk -v s="$EMPHASIS_STRENGTH" 'BEGIN { exit !(s > 0 && s < 0.5) }' || die "EMPHASIS_STRENGTH must be between 0 and 0.5"
fi

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

detect_shots() {
    local outfile="${1:-$SHOTS_OUT}"
    command -v python3 >/dev/null 2>&1 || die "python3 not found"
    local gray="$TMP/clip.gray"
    "$FFMPEG" -y -nostdin -hide_banner -loglevel error \
        -ss "$START" -t "$DUR" -i "$SRC" \
        -vf "fps=${DETECT_FPS},crop=${BOX_W}:${BOX_H}:${BOX_X}:${BOX_Y},scale=${DETECT_W}:${DETECT_H},format=gray" \
        -f rawvideo "$gray"
    python3 - "$gray" "$DUR" "$DETECT_FPS" "$DETECT_THRESHOLD" "$DETECT_W" "$DETECT_H" > "$outfile" <<'PY'
import sys
path, dur, rate, thresh, w, h = sys.argv[1], float(sys.argv[2]), float(sys.argv[3]), float(sys.argv[4]), int(sys.argv[5]), int(sys.argv[6])
size = w * h
cuts = []
with open(path, 'rb') as fh:
    prev = fh.read(size)
    i = 1
    while True:
        cur = fh.read(size)
        if len(cur) < size:
            break
        score = sum(abs(a - b) for a, b in zip(cur, prev)) / size
        if score > thresh:
            t = i / rate
            if cuts and t - cuts[-1][0] < 0.6:
                if score > cuts[-1][1]:
                    cuts[-1] = (t, score)
            else:
                cuts.append((t, score))
        prev = cur
        i += 1
starts = [0.0] + [t for t, _ in cuts]
ends = [t for t, _ in cuts] + [dur]
for a, b in zip(starts, ends):
    if b - a >= 0.2:
        print(f"{a:.2f} {b:.2f} center")
PY
    if [[ "$outfile" == "$SHOTS_OUT" ]]; then
        printf 'wrote %s (%s shots); edit x to left/right/both, then run: SHOTS=%s ./make_short.sh\n' \
            "$SHOTS_OUT" "$(wc -l < "$SHOTS_OUT")" "$SHOTS_OUT" >&2
        head -10 "$SHOTS_OUT" >&2
    fi
}

SRC_W="${SRC_W:-}"
SRC_H="${SRC_H:-}"
if [[ -z "$SRC_W" || -z "$SRC_H" ]]; then
    command -v "$FFPROBE" >/dev/null 2>&1 || die "ffprobe not found; set SRC_W and SRC_H"
    dims=$("$FFPROBE" -v error -select_streams v:0 \
        -show_entries stream=width,height -of csv=s=x:p=0 "$SRC" | head -1)
    SRC_W="${dims%x*}"
    SRC_H="${dims#*x}"
fi
[[ "$SRC_W" =~ ^[0-9]+$ && "$SRC_H" =~ ^[0-9]+$ ]] || die "bad source dimensions: ${SRC_W}x${SRC_H}"

# Content box: the part of the frame that is actual picture (no black bars).
BOX_X=0; BOX_Y=0; BOX_W="$SRC_W"; BOX_H="$SRC_H"
detect_box() {
    [[ "$AUTOCROP" == "1" ]] || return 0
    local sample line cw ch cx cy
    sample=$(awk -v d="$DUR" 'BEGIN { printf "%.3f", (d < 40 ? d : 40) }')
    line=$("$FFMPEG" -nostdin -hide_banner -ss "$START" -t "$sample" -i "$SRC" \
        -vf "fps=2,cropdetect=limit=${BAR_LIMIT}:round=2:reset=1" -an -f null - 2>&1 \
        | grep -o 'crop=[0-9]*:[0-9]*:[0-9]*:[0-9]*' | sort | uniq -c | sort -rn | head -1 | awk '{ print $2 }' || true)
    [[ -n "$line" ]] || return 0
    IFS=: read -r cw ch cx cy <<< "${line#crop=}"
    [[ "$cw" =~ ^[0-9]+$ && "$ch" =~ ^[0-9]+$ && "$cx" =~ ^[0-9]+$ && "$cy" =~ ^[0-9]+$ ]] || return 0
    # Ignore tiny borders and implausible results (e.g. a near-black clip).
    (( SRC_W - cw >= 8 || SRC_H - ch >= 8 )) || return 0
    (( cw * 10 >= SRC_W * 3 && ch * 10 >= SRC_H * 3 )) || return 0
    BOX_W="$cw"; BOX_H="$ch"; BOX_X="$cx"; BOX_Y="$cy"
    printf 'letterbox detected: using %dx%d picture at (%d,%d) of %dx%d source\n' \
        "$BOX_W" "$BOX_H" "$BOX_X" "$BOX_Y" "$SRC_W" "$SRC_H" >&2
}
detect_box

CROP_Y_USER="${CROP_Y:-}"
if [[ -z "$CROP_H" && -z "$CROP_W" ]]; then
    CROP_H="$BOX_H"
    CROP_W=$(( CROP_H * OUT_W / OUT_H ))
    if (( CROP_W > BOX_W )); then
        CROP_W="$BOX_W"
        CROP_H=$(( CROP_W * OUT_H / OUT_W ))
    fi
else
    CROP_H="${CROP_H:-$BOX_H}"
    CROP_W="${CROP_W:-$(( CROP_H * OUT_W / OUT_H ))}"
fi
CROP_W=$(( CROP_W / 2 * 2 ))
CROP_H=$(( CROP_H / 2 * 2 ))
(( CROP_W > 0 && CROP_H > 0 )) || die "invalid crop size"
(( CROP_W <= BOX_W && CROP_H <= BOX_H )) || die "crop ${CROP_W}x${CROP_H} exceeds picture ${BOX_W}x${BOX_H}"
CROP_Y="${CROP_Y_USER:-$(( BOX_Y + (BOX_H - CROP_H) / 2 ))}"
CROP_Y=$(( CROP_Y / 2 * 2 ))
MAX_X=$(( BOX_W - CROP_W ))
if awk -v w="$CROP_W" -v h="$CROP_H" -v ow="$OUT_W" -v oh="$OUT_H" \
    'BEGIN { d = w * oh - h * ow; if (d < 0) d = -d; exit !(d > 0.01 * h * ow) }'; then
    printf 'warning: crop %dx%d does not match output %dx%d aspect\n' "$CROP_W" "$CROP_H" "$OUT_W" "$OUT_H" >&2
fi

if [[ "$MODE" == "--detect" ]]; then
    detect_shots
    exit 0
fi

if [[ "$MODE" == "--thumbs" ]]; then
    map="${SHOTS:-shots.txt}"
    [[ -f "$map" ]] || die "shot map not found: $map"
    grep -vE '^[[:space:]]*(#|$)' "$map" | tr -d '\r' | sort -n -k1,1 > "$TMP/shots.sorted" || true
    n=$(wc -l < "$TMP/shots.sorted")
    (( n > 0 )) || die "shot map is empty: $map"
    mkdir -p "$TMP/thumbs"
    i=0
    while read -r a b x; do
        i=$((i + 1))
        mid=$(awk -v a="$a" -v b="$b" 'BEGIN { printf "%.3f", (a + b) / 2 }')
        ss=$(awk -v s="$START" -v t="$mid" 'BEGIN { printf "%.3f", s + t }')
        "$FFMPEG" -y -nostdin -hide_banner -loglevel error \
            -ss "$ss" -i "$SRC" -frames:v 1 \
            -vf "scale=384:-2,drawtext=fontfile=/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf:text='${i}':x=8:y=8:fontsize=28:fontcolor=white:box=1:boxcolor=black@0.6" \
            -update 1 "$TMP/thumbs/shot_$(printf '%03d' "$i").jpg"
        printf 'shot %02d  %6.2f-%6.2f  mid=%6.2f  x=%s\n' "$i" "$a" "$b" "$mid" "$x"
    done < "$TMP/shots.sorted"
    cols=5
    rows=$(( (n + cols - 1) / cols ))
    "$FFMPEG" -y -nostdin -hide_banner -loglevel error \
        -pattern_type glob -i "$TMP/thumbs/shot_*.jpg" \
        -vf "tile=${cols}x${rows}:padding=4:margin=4" \
        -frames:v 1 -update 1 "$SHEET"
    echo "wrote $SHEET"
    exit 0
fi

[[ "$NO_CAPTIONS" == "1" || -n "$WORDS_JSON" || -f "$SRT" ]] || die "srt not found: $SRT"
if ! [[ "$MAX_LINES" =~ ^[1-9][0-9]*$ ]]; then
    die "MAX_LINES must be a positive integer"
fi
if ! [[ "$MAX_CHARS" =~ ^[1-9][0-9]*$ ]]; then
    die "MAX_CHARS must be a positive integer"
fi

resolve_x() {
    case "$1" in
        left) printf '%s' 0 ;;
        center) printf '%s' $(( MAX_X / 2 )) ;;
        right) printf '%s' "$MAX_X" ;;
        *) printf '%s' "$1" ;;
    esac
}

clamp_x() {
    local x="$1"
    if ! [[ "$x" =~ ^-?[0-9]+$ ]]; then
        die "bad crop x: $x"
    fi
    if (( x < 0 )); then x=0; fi
    if (( x > MAX_X )); then x=$MAX_X; fi
    printf '%s' $(( x / 2 * 2 ))
}

mkdir -p "$(dirname "$OUT")" "$(dirname "$ASS")"

if [[ "$TRIM_SILENCE" == "1" ]]; then
    [[ -n "$WORDS_JSON" ]] || die "TRIM_SILENCE=1 needs WORDS_JSON (scripts/transcribe.py writes captions.words.json)"
    [[ -f "$WORDS_JSON" ]] || die "words file not found: $WORDS_JSON"
    command -v python3 >/dev/null 2>&1 || die "python3 not found"
    echo "=== Trim ==="

    # Cut on the source's own frame grid, not the output one.
    trim_fps="$FPS"
    rate=$("$FFPROBE" -v error -select_streams v:0 -show_entries stream=r_frame_rate \
        -of csv=p=0 "$SRC" 2>/dev/null | head -1 || true)
    if [[ -n "$rate" ]]; then
        trim_fps=$(awk -v r="$rate" 'BEGIN { split(r, a, "/"); v = a[2] ? a[1] / a[2] : a[1] + 0; print (v > 0 ? v : 30) }')
    fi

    trim_shots_in=""; trim_shots_out=""
    if [[ -n "$SHOTS" ]]; then
        trim_shots_in="$SHOTS"
        trim_shots_out="$TMP/shots.trimmed.txt"
    fi

    DUR="$DUR" FPS="$trim_fps" MIN_PAUSE="$MIN_PAUSE" TRIM_PAD="$TRIM_PAD" MIN_CUT="$MIN_CUT" \
    FILLERS="$FILLERS" SHOTS_IN="$trim_shots_in" SHOTS_OUT="$trim_shots_out" \
    EMPHASIS_START="${EMPHASIS_START:-0}" EMPHASIS_END="${EMPHASIS_END:-0}" \
        python3 "$SCRIPT_DIR/scripts/trim_silence.py" "$WORDS_JSON" "$TMP/trim.json"

    trim_keeps=$(python3 -c 'import json,sys; print("\n".join("%.3f %.3f" % (a, b) for a, b in json.load(open(sys.argv[1]))["keeps"]))' "$TMP/trim.json")
    new_dur=$(python3 -c 'import json,sys; print("%.3f" % json.load(open(sys.argv[1]))["duration"])' "$TMP/trim.json")

    has_audio=0
    if "$FFPROBE" -v error -select_streams a:0 -show_entries stream=index -of csv=p=0 "$SRC" 2>/dev/null | grep -q '[0-9]'; then
        has_audio=1
    fi

    n=0; trim_filters=""; trim_concat=""
    while read -r ka kb; do
        [[ -n "$ka" && -n "$kb" ]] || continue
        n=$(( n + 1 ))
        trim_filters+="[0:v]trim=start=${ka}:end=${kb},setpts=PTS-STARTPTS[v${n}];"
        trim_concat+="[v${n}]"
        if [[ "$has_audio" == "1" ]]; then
            trim_filters+="[0:a]atrim=start=${ka}:end=${kb},asetpts=PTS-STARTPTS[a${n}];"
            trim_concat+="[a${n}]"
        fi
    done <<< "$trim_keeps"
    (( n > 0 )) || die "trim produced no ranges"

    # Video and audio are cut by the same filter graph, so they cannot drift.
    if [[ "$has_audio" == "1" ]]; then
        trim_filters+="${trim_concat}concat=n=${n}:v=1:a=1[vout][aout]"
        trim_maps=(-map "[vout]" -map "[aout]" -c:a pcm_s16le)
    else
        trim_filters+="${trim_concat}concat=n=${n}:v=1:a=0[vout]"
        trim_maps=(-map "[vout]" -an)
    fi
    "$FFMPEG" -y -nostdin -hide_banner -loglevel error \
        -ss "$START" -t "$DUR" -i "$SRC" \
        -filter_complex "$trim_filters" "${trim_maps[@]}" \
        -c:v libx264 -preset "$PRESET" -crf 18 -pix_fmt yuv420p \
        -threads "$THREADS" -avoid_negative_ts make_zero "$TMP/trimmed.mkv"

    SRC="$TMP/trimmed.mkv"
    START=0
    END="$new_dur"
    DUR="$new_dur"
    WORDS_JSON="$TMP/trim.words.json"
    if [[ -n "$trim_shots_out" ]]; then
        SHOTS="$trim_shots_out"
    fi
    if [[ "$EMPHASIS_ACTIVE" == "1" ]]; then
        read -r EMPHASIS_START EMPHASIS_END < <(python3 -c 'import json,sys; e=json.load(open(sys.argv[1]))["emphasis"] or [0, 0]; print("%.3f %.3f" % (e[0], e[1]))' "$TMP/trim.json")
        if ! awk -v s="$EMPHASIS_START" -v e="$EMPHASIS_END" 'BEGIN { exit !(e > s) }'; then
            EMPHASIS_ACTIVE=0
        fi
    fi
    printf 'trimmed clip: %ss, %s ranges, audio=%s\n' "$DUR" "$n" "$has_audio" >&2
fi

if [[ -z "$SHOTS" && "$AUTO_SHOTS" == "1" ]]; then
    # AUTO_SHOTS_OUT is often clips/shots.auto.txt. Ensure its parent exists
    # before invoking the detector; otherwise it fails on write and the
    # pipeline silently falls back to a static SPEAKER_X crop.
    mkdir -p "$(dirname "$AUTO_SHOTS_OUT")"
    echo "=== Auto shots ==="
    if awk -v o="$OUT_H" -v c="$CROP_H" -v m="$MAX_UPSCALE" 'BEGIN { exit !(o / c > m) }'; then
        printf 'low-res source (speaker crop would be enlarged %.1fx > %s): using the sharper "both" layout\n' \
            "$(awk -v o="$OUT_H" -v c="$CROP_H" 'BEGIN { print o / c }')" "$MAX_UPSCALE" >&2
        printf '0.00 %s both\n' "$DUR" > "$AUTO_SHOTS_OUT"
        SHOTS="$AUTO_SHOTS_OUT"
        # Framing does not need faces here, but the headline guard does.
        # Reuse the same detector on a throwaway shot map (scene cuts keep
        # the band per camera shot) and keep its face geometry next to the
        # "both" map.
        if ! detect_shots "$TMP/cuts.faces.txt"; then
            printf '0.00 %s\n' "$DUR" > "$TMP/cuts.faces.txt"
        fi
        if SRC="$SRC" START="$START" DUR="$DUR" BOX_X="$BOX_X" BOX_Y="$BOX_Y" \
           BOX_W="$BOX_W" BOX_H="$BOX_H" CROP_W="$CROP_W" FFMPEG="$FFMPEG" \
           python3 "$SCRIPT_DIR/scripts/auto_shots.py" \
               "$TMP/cuts.faces.txt" "$TMP/faces.detect.txt" 2>/dev/null; then
            cp "$TMP/faces.detect.txt.faces.json" "${AUTO_SHOTS_OUT}.faces.json" 2>/dev/null || true
        fi
    elif detect_shots "$TMP/cuts.txt" \
        && SRC="$SRC" START="$START" DUR="$DUR" BOX_X="$BOX_X" BOX_Y="$BOX_Y" BOX_W="$BOX_W" BOX_H="$BOX_H" \
           CROP_W="$CROP_W" FFMPEG="$FFMPEG" python3 "$SCRIPT_DIR/scripts/auto_shots.py" "$TMP/cuts.txt" "$AUTO_SHOTS_OUT"; then
        SHOTS="$AUTO_SHOTS_OUT"
        cat "$AUTO_SHOTS_OUT" >&2
    else
        printf 'warning: auto shots failed (need python3 + opencv-python-headless<5); using SPEAKER_X=%s\n' "$SPEAKER_X" >&2
    fi
fi

# Where the speaker's head is, in output pixels: over the first
# GRAPHICS_TITLE_HOLD seconds (headline guard) and over the punch-in window
# (so the zoom closes on the face, not the middle of the frame). Both come
# from the face band auto_shots.py writes; 0 means "not known".
FACE_TOP=0
FACE_CX_OUT=0
FACE_CY_OUT=0
face_file="${AUTO_SHOTS_OUT}.faces.json"
if [[ -f "$face_file" ]]; then
    face_out=$(BOX_Y="$BOX_Y" CROP_Y="$CROP_Y" CROP_W="$CROP_W" CROP_H="$CROP_H" \
        BOX_W="$BOX_W" BOX_H="$BOX_H" \
        OUT_W="$OUT_W" OUT_H="$OUT_H" SCRIPT_DIR="$SCRIPT_DIR" \
        python3 - "$face_file" "$GRAPHICS_TITLE_HOLD" "$AUTO_SHOTS_OUT" \
        "${EMPHASIS_START:-}" "${EMPHASIS_END:-}" <<'PY' || true
import json, os, sys

face_file, hold, shots_file = sys.argv[1], float(sys.argv[2]), sys.argv[3]
es = float(sys.argv[4]) if len(sys.argv) > 4 and sys.argv[4] else None
ee = float(sys.argv[5]) if len(sys.argv) > 5 and sys.argv[5] else None
try:
    data = json.load(open(face_file))
except Exception:
    raise SystemExit(0)
shots = data.get("shots") or []
# Face boxes are picture-relative; the crop is source-relative.
crop_y = float(os.environ["CROP_Y"]) - float(os.environ["BOX_Y"])
crop_h = max(1.0, float(os.environ["CROP_H"]))
crop_w = max(1.0, float(os.environ["CROP_W"]))
out_h = int(os.environ["OUT_H"])
out_w = int(os.environ["OUT_W"])
box_w = max(1.0, float(os.environ["BOX_W"]))
box_h = max(1.0, float(os.environ["BOX_H"]))
both_scale = min(out_w / box_w, out_h / box_h)
both_y = (out_h - box_h * both_scale) / 2


def to_out_y(v):
    return max(0, min(out_h, int(round((v - crop_y) * out_h / crop_h))))


def to_out_any_y(v, x):
    if x is None:
        return both_y + v * both_scale
    return (v - crop_y) * out_h / crop_h


def shot_x(t):
    try:
        rows = [l.split() for l in open(shots_file) if l.strip() and not l.startswith("#")]
    except OSError:
        return None
    for row in rows:
        if len(row) < 3:
            continue
        try:
            a, b = float(row[0]), float(row[1])
        except ValueError:
            continue
        if a - 1e-6 <= t < b:
            try:
                return float(row[2])
            except ValueError:
                return None  # "both": no crop to map through
    return None


head = [s for s in shots if float(s["a"]) < hold]
if head:
    tops = []
    for s in head:
        x = shot_x((float(s["a"]) + float(s["b"])) / 2)
        tops.append(to_out_any_y(float(s["top"]), x))
    print(int(round(min(tops))))
else:
    print(0)

if es is not None:
    row = next((s for s in shots if float(s["a"]) - 1e-6 <= es < float(s["b"])), None)
    x = shot_x(es)
    if row is not None and x is not None:
        ecx = int(round((float(row["cx"]) - x) * out_w / crop_w))
        print(max(0, min(out_w, ecx)), to_out_y(float(row["cy"])))
    else:
        print(0, 0)
else:
    print(0, 0)
PY
)
    if [[ -n "$face_out" ]]; then
        read -r FACE_TOP <<< "$(sed -n '1p' <<< "$face_out")"
        printf 'face band (headline guard): top=%spx\n' "$FACE_TOP" >&2
        if [[ -n "$(sed -n '2p' <<< "$face_out")" ]]; then
            read -r FACE_CX_OUT FACE_CY_OUT <<< "$(sed -n '2p' <<< "$face_out")"
            printf 'face centre (punch-in): %s,%s\n' "$FACE_CX_OUT" "$FACE_CY_OUT" >&2
        fi
    fi
fi

install_fonts() {
    # libass reads fonts through fontconfig: a headless runner only sees the
    # families installed here. Vendor the TTFs in fonts/ and copy them into
    # the user font dir so the ASS path can find Caveat/Inter with no network.
    [[ -d "$FONT_DIR" ]] || return 0
    local dest="${XDG_DATA_HOME:-$HOME/.local/share}/fonts" f base changed=0
    mkdir -p "$dest"
    shopt -s nullglob
    for f in "$FONT_DIR"/*.ttf "$FONT_DIR"/*.otf; do
        base="$(basename "$f")"
        if ! cmp -s "$f" "$dest/$base"; then
            cp "$f" "$dest/$base"
            changed=1
        fi
    done
    shopt -u nullglob
    if command -v fc-cache >/dev/null 2>&1; then
        fc-cache -f >/dev/null 2>&1 || fc-cache >/dev/null 2>&1 || true
    fi
    (( changed )) && printf 'fonts: installed %s into %s\n' "$FONT_DIR" "$dest" >&2
    return 0
}

words_ass() {
    command -v python3 >/dev/null 2>&1 || die "python3 not found"
    install_fonts
    local emph_size=$(( EMPHASIS_SIZE > FONT_SIZE ? EMPHASIS_SIZE : FONT_SIZE * 115 / 100 ))
    OUT_W="$OUT_W" OUT_H="$OUT_H" DUR="$DUR" FONT="$FONT" FONT_SIZE="$FONT_SIZE" \
    PRIMARY="$PRIMARY" HILITE="$HILITE" OUTLINE_COLOR="$OUTLINE_COLOR" BACK_COLOR="$BACK_COLOR" \
    BOLD="$BOLD" OUTLINE="$OUTLINE" SHADOW="$SHADOW" ALIGNMENT="$ALIGNMENT" \
    MARGIN_V="$MARGIN_V" MARGIN_L="$MARGIN_L" MARGIN_R="$MARGIN_R" UPPERCASE="$UPPERCASE" \
    CAPTION_TRACKING="$CAPTION_TRACKING" CAPTION_SHADOW="$CAPTION_SHADOW" \
    EMPHASIS_START="${EMPHASIS_START:-0}" EMPHASIS_END="${EMPHASIS_END:-0}" \
    EMPHASIS_COLOR="$EMPHASIS_COLOR" EMPHASIS_SIZE="$emph_size" \
    EMPHASIS_OUTLINE="$EMPHASIS_OUTLINE" EMPHASIS_BOLD="$EMPHASIS_BOLD" \
    WORDS_PER_PHRASE="$WORDS_PER_PHRASE" WORD_MAX_CHARS="$WORD_MAX_CHARS" \
    PHRASE_PAUSE="$PHRASE_PAUSE" POP_SCALE="$POP_SCALE" \
    python3 "$SCRIPT_DIR/scripts/words_to_ass.py" "$1" "$ASS"
}

echo "=== Captions ==="
if [[ "$NO_CAPTIONS" == "1" ]]; then
    echo '[]' > "$TMP/no_words.json"
    words_ass "$TMP/no_words.json"
elif [[ -n "$WORDS_JSON" ]]; then
    [[ -f "$WORDS_JSON" ]] || die "words file not found: $WORDS_JSON"
    words_ass "$WORDS_JSON"
else
awk -v START="$START" -v DUR="$DUR" -v OFFSET_MODE="$SRT_OFFSET" \
    -v MAX_CHARS="$MAX_CHARS" -v MAX_LINES="$MAX_LINES" -v MIN_CUE="$MIN_CUE" \
    -v UPPERCASE="$UPPERCASE" -v OUT_W="$OUT_W" -v OUT_H="$OUT_H" \
    -v FONT="$FONT" -v FONT_SIZE="$FONT_SIZE" \
    -v PRIMARY="$PRIMARY" -v SECONDARY="$SECONDARY" \
    -v OUTLINE_COLOR="$OUTLINE_COLOR" -v BACK_COLOR="$BACK_COLOR" \
    -v BOLD="$BOLD" -v OUTLINE="$OUTLINE" -v SHADOW="$SHADOW" \
    -v ALIGNMENT="$ALIGNMENT" -v MARGIN_V="$MARGIN_V" \
    -v MARGIN_L="$MARGIN_L" -v MARGIN_R="$MARGIN_R" -v FADE="$FADE" \
    -v EMPHASIS_START="${EMPHASIS_START:-0}" -v EMPHASIS_END="${EMPHASIS_END:-0}" \
    -v EMPHASIS_COLOR="$EMPHASIS_COLOR" -v EMPHASIS_SIZE="$EMPHASIS_SIZE" \
    -v EMPHASIS_OUTLINE="$EMPHASIS_OUTLINE" -v EMPHASIS_BOLD="$EMPHASIS_BOLD" '
function srt_to_sec(t, a) {
    gsub(/^[ \t]+|[ \t]+$/, "", t)
    gsub(/,/, ".", t)
    split(t, a, ":")
    return a[1] * 3600 + a[2] * 60 + a[3]
}

function sec_to_ass(sec, h, m, s, cs) {
    if (sec < 0) sec = 0
    h = int(sec / 3600)
    m = int((sec - h * 3600) / 60)
    s = int(sec - h * 3600 - m * 60)
    cs = int((sec - int(sec)) * 100 + 0.5)
    if (cs >= 100) { cs = 0; s++ }
    if (s >= 60) { s = 0; m++ }
    if (m >= 60) { m = 0; h++ }
    return sprintf("%d:%02d:%02d.%02d", h, m, s, cs)
}

function emit_dialogue(a, b, style, text) {
    if (b <= a) return
    printf "Dialogue: 0,%s,%s,%s,,0,0,0,,{\\fad(%d,%d)}%s\n", sec_to_ass(a), sec_to_ass(b), style, FADE, FADE, text
}

function strip(s) {
    gsub(/\r/, "", s)
    gsub(/<[^>]*>/, "", s)
    gsub(/\{[^}]*\}/, "", s)
    gsub(/[[:space:]]+/, " ", s)
    sub(/^ /, "", s)
    sub(/ $/, "", s)
    return s
}

function esc(s) {
    gsub(/\\/, "\\\\", s)
    gsub(/\{/, "\\{", s)
    gsub(/\}/, "\\}", s)
    return s
}

function flush_segment(    s, e, dur, n, i, line, lines, nlines, j, cue_count, cue_lines, cue_chars, current_cue, current_chars, current_lines, total_chars, k, cue_dur, remaining, min_cue, max_allowed, ass_start, ass_end, esc_line, tmp, words, cue_start) {
    s = start_sec
    e = end_sec
    if (e <= 0 || s >= DUR) { text = ""; return }
    if (s < 0) s = 0
    if (e > DUR) e = DUR
    dur = e - s
    if (dur <= 0) { text = ""; return }

    tmp = text
    if (UPPERCASE) tmp = toupper(tmp)
    n = split(tmp, words, " ")
    if (n == 0) { text = ""; return }

    nlines = 0
    line = ""
    for (i = 1; i <= n; i++) {
        if (line == "") {
            line = words[i]
        } else if (length(line) + 1 + length(words[i]) <= MAX_CHARS) {
            line = line " " words[i]
        } else {
            lines[++nlines] = line
            line = words[i]
        }
    }
    if (line != "") lines[++nlines] = line

    cue_count = 0
    current_cue = ""
    current_chars = 0
    current_lines = 0
    for (j = 1; j <= nlines; j++) {
        esc_line = esc(lines[j])
        if (current_cue == "") {
            current_cue = esc_line
            current_chars = length(lines[j])
            current_lines = 1
        } else if (current_lines >= MAX_LINES) {
            cue_count++
            cue_lines[cue_count] = current_cue
            cue_chars[cue_count] = current_chars
            current_cue = esc_line
            current_chars = length(lines[j])
            current_lines = 1
        } else {
            current_cue = current_cue "\\N" esc_line
            current_chars += length(lines[j])
            current_lines++
        }
    }
    if (current_cue != "") {
        cue_count++
        cue_lines[cue_count] = current_cue
        cue_chars[cue_count] = current_chars
    }
    if (cue_count == 0) { text = ""; return }

    total_chars = 0
    for (k = 1; k <= cue_count; k++) total_chars += cue_chars[k]
    if (total_chars == 0) total_chars = 1

    min_cue = MIN_CUE
    if (cue_count * min_cue > dur) min_cue = dur / cue_count
    if (min_cue < 0.05) min_cue = 0.05

    remaining = dur
    cue_start = s
    for (k = 1; k <= cue_count; k++) {
        if (k == cue_count) {
            cue_dur = remaining
        } else {
            cue_dur = dur * cue_chars[k] / total_chars
            if (cue_dur < min_cue) cue_dur = min_cue
            max_allowed = remaining - min_cue * (cue_count - k)
            if (cue_dur > max_allowed) cue_dur = max_allowed
            if (cue_dur < 0.05) cue_dur = 0.05
        }
        if (cue_dur > remaining) cue_dur = remaining
        if (cue_dur <= 0) break
        cue_end = cue_start + cue_dur
        if (EMPHASIS_END > EMPHASIS_START) {
            before_end = (cue_end < EMPHASIS_START ? cue_end : EMPHASIS_START)
            if (before_end > cue_start) emit_dialogue(cue_start, before_end, "Default", cue_lines[k])
            in_start = (cue_start > EMPHASIS_START ? cue_start : EMPHASIS_START)
            in_end = (cue_end < EMPHASIS_END ? cue_end : EMPHASIS_END)
            if (in_end > in_start) emit_dialogue(in_start, in_end, "Emphasis", cue_lines[k])
            after_start = (cue_start > EMPHASIS_END ? cue_start : EMPHASIS_END)
            if (cue_end > after_start) emit_dialogue(after_start, cue_end, "Default", cue_lines[k])
        } else {
            emit_dialogue(cue_start, cue_end, "Default", cue_lines[k])
        }
        cue_start += cue_dur
        remaining -= cue_dur
    }

    text = ""
    delete lines
    delete cue_lines
    delete cue_chars
}

BEGIN {
    print "[Script Info]"
    print "ScriptType: v4.00+"
    print "PlayResX: " OUT_W
    print "PlayResY: " OUT_H
    print "WrapStyle: 2"
    print "ScaledBorderAndShadow: yes"
    print ""
    print "[V4+ Styles]"
    print "Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, Alignment, MarginL, MarginR, MarginV, Encoding"
    printf "Style: Default,%s,%d,%s,%s,%s,%s,%d,0,0,0,100,100,0,0,1,%d,%d,%d,%d,%d,%d,1\n", FONT, FONT_SIZE, PRIMARY, SECONDARY, OUTLINE_COLOR, BACK_COLOR, BOLD, OUTLINE, SHADOW, ALIGNMENT, MARGIN_L, MARGIN_R, MARGIN_V
    printf "Style: Emphasis,%s,%d,%s,%s,%s,%s,%d,0,0,0,100,100,0,0,1,%d,%d,%d,%d,%d,%d,1\n", FONT, EMPHASIS_SIZE, EMPHASIS_COLOR, SECONDARY, OUTLINE_COLOR, BACK_COLOR, EMPHASIS_BOLD, EMPHASIS_OUTLINE, SHADOW, ALIGNMENT, MARGIN_L, MARGIN_R, MARGIN_V
    print ""
    print "[Events]"
    print "Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text"
    first = -1
    last = 0
    offset = 0
}

{ sub(/\r$/, "") }

NR == FNR {
    if ($0 ~ /-->/) {
        ln = $0
        sub(/^[ \t]+/, "", ln)
        sub(/[ \t]+$/, "", ln)
        n = split(ln, p, /[ \t]*-->[ \t]*/)
        if (n >= 2) {
            s = srt_to_sec(p[1])
            e = srt_to_sec(p[2])
            if (first < 0 || s < first) first = s
            if (e > last) last = e
        }
    }
    next
}

FNR == 1 {
    if (OFFSET_MODE == "auto") {
        if (first >= START) offset = START
        else if (last > DUR && first < START) offset = START
        else offset = 0
    } else {
        offset = OFFSET_MODE + 0
    }
}

/-->/ {
    if (text != "") flush_segment()
    ln = $0
    sub(/^[ \t]+/, "", ln)
    sub(/[ \t]+$/, "", ln)
    n = split(ln, p, /[ \t]*-->[ \t]*/)
    if (n >= 2) {
        start_sec = srt_to_sec(p[1]) - offset
        end_sec = srt_to_sec(p[2]) - offset
    }
    text = ""
    next
}

/^[ \t]*$/ {
    if (text != "") flush_segment()
    next
}

/^[0-9]+[ \t]*$/ { next }

{
    line = strip($0)
    if (line == "") next
    if (text == "") text = line
    else text = text " " line
}

END {
    if (text != "") flush_segment()
}
' "$SRT" "$SRT" > "$ASS"
fi

if [[ "$NO_CAPTIONS" != "1" ]]; then
    grep -q '^Dialogue:' "$ASS" || die "no caption cues fall inside ${START}-${END}"
fi
cp "$ASS" "$TMP/captions.ass"
cp "$ASS" "$TMP/captions.plain.ass"

if [[ "$GRAPHICS" == "1" ]]; then
    echo "=== Graphics ==="
    command -v python3 >/dev/null 2>&1 || die "GRAPHICS=1 needs python3"
    graphics_plan="$GRAPHICS_PLAN"
    if [[ -z "$graphics_plan" ]]; then
        graphics_plan="$GRAPHICS_OUT"
        words_for_graphics="$WORDS_JSON"
        if [[ -z "$words_for_graphics" || ! -f "$words_for_graphics" ]]; then
            echo '[]' > "$TMP/graphics_words.json"
            words_for_graphics="$TMP/graphics_words.json"
            echo "no word timings; graphics limited to the progress bar" >&2
        fi
        DUR="$DUR" OUT_W="$OUT_W" OUT_H="$OUT_H" MARGIN_V="$MARGIN_V" \
        GRAPHICS_MAX="$GRAPHICS_MAX" GRAPHICS_SAFE="$GRAPHICS_SAFE" \
        GRAPHICS_PROGRESS="$GRAPHICS_PROGRESS" GRAPHICS_LLM="$GRAPHICS_LLM" \
        GRAPHICS_LLM_MODEL="$GRAPHICS_LLM_MODEL" \
        GRAPHICS_LLM_BASE_URL="$GRAPHICS_LLM_BASE_URL" \
        GRAPHICS_LLM_KEY="$GRAPHICS_LLM_KEY" \
        GRAPHICS_TITLE="$GRAPHICS_TITLE" GRAPHICS_TITLE_HOLD="$GRAPHICS_TITLE_HOLD" \
        HEADLINE="$HEADLINE" FACE_TOP="$FACE_TOP" FACE_MARGIN_PX="$FACE_MARGIN_PX" \
        HEADLINE_FONT_SANS="$HEADLINE_FONT_SANS" HEADLINE_HAND_FONT="$HEADLINE_HAND_FONT" \
        HEADLINE_KEYWORD="$HEADLINE_KEYWORD" HEADLINE_TRACKING="$HEADLINE_TRACKING" \
        HEADLINE_SHADOW="$HEADLINE_SHADOW" HEADLINE_OUTLINE="$HEADLINE_OUTLINE" \
        HEADLINE_SIZE="$HEADLINE_SIZE" HEADLINE_HAND_SCALE="$HEADLINE_HAND_SCALE" \
        HEADLINE_COLOR="$HEADLINE_COLOR" \
        HEADLINE_KEYWORD_COLOR="$HEADLINE_KEYWORD_COLOR" \
            python3 "$SCRIPT_DIR/scripts/graphics_plan.py" "$words_for_graphics" "$graphics_plan"
    fi
    [[ -f "$graphics_plan" ]] || die "graphics plan not found: $graphics_plan"
    HEADLINE_FONT_SANS="$HEADLINE_FONT_SANS" HEADLINE_HAND_FONT="$HEADLINE_HAND_FONT" \
    HEADLINE_KEYWORD="$HEADLINE_KEYWORD" HEADLINE_TRACKING="$HEADLINE_TRACKING" \
    HEADLINE_SHADOW="$HEADLINE_SHADOW" HEADLINE_OUTLINE="$HEADLINE_OUTLINE" \
    HEADLINE_SIZE="$HEADLINE_SIZE" HEADLINE_HAND_SCALE="$HEADLINE_HAND_SCALE" \
    HEADLINE_COLOR="$HEADLINE_COLOR" \
    HEADLINE_KEYWORD_COLOR="$HEADLINE_KEYWORD_COLOR" \
    python3 "$SCRIPT_DIR/scripts/graphics_to_ass.py" \
        "$TMP/captions.ass" "$graphics_plan" "$TMP/captions.graphics.ass"
    mv "$TMP/captions.graphics.ass" "$TMP/captions.ass"
fi

echo "=== Render ==="
echo "source: ${SRC} (${SRC_W}x${SRC_H})"
echo "clip:   ${START}-${END}s (${DUR}s)"
echo "crop:   ${CROP_W}x${CROP_H}, x range 0..${MAX_X} within ${BOX_W}x${BOX_H} picture"
echo "output: ${OUT_W}x${OUT_H} @ ${FPS}fps"
echo "shots:  ${SHOTS:-<single ${SPEAKER_X}>}"

motion_filter() {
    local d="$1" mode="${2:-$MOTION}" frames
    frames=$(awk -v d="$d" -v fps="$FPS" 'BEGIN { printf "%d", (d * fps) + 0.5 }')
    (( frames > 0 )) || frames=1
    case "$mode" in
        none) printf '' ;;
        zoom-in)
            printf ",zoompan=z='min(1+%s*on/%d,1+%s)':x='iw/2-(iw/zoom/2)':y='ih/2-(ih/zoom/2)':d=1:s=%sx%s:fps=%s,setsar=1" \
                "$MOTION_STRENGTH" "$frames" "$MOTION_STRENGTH" "$OUT_W" "$OUT_H" "$FPS"
            ;;
        zoom-out)
            printf ",zoompan=z='max(1+%s-%s*on/%d,1)':x='iw/2-(iw/zoom/2)':y='ih/2-(ih/zoom/2)':d=1:s=%sx%s:fps=%s,setsar=1" \
                "$MOTION_STRENGTH" "$MOTION_STRENGTH" "$frames" "$OUT_W" "$OUT_H" "$FPS"
            ;;
        pan-left)
            printf ",zoompan=z='1+%s':x='(iw-iw/zoom)*(1-on/%d)':y='ih/2-(ih/zoom/2)':d=1:s=%sx%s:fps=%s,setsar=1" \
                "$MOTION_STRENGTH" "$frames" "$OUT_W" "$OUT_H" "$FPS"
            ;;
        pan-right)
            printf ",zoompan=z='1+%s':x='(iw-iw/zoom)*on/%d':y='ih/2-(ih/zoom/2)':d=1:s=%sx%s:fps=%s,setsar=1" \
                "$MOTION_STRENGTH" "$frames" "$OUT_W" "$OUT_H" "$FPS"
            ;;
        punch)
            # 1.00 -> 1+strength over 0.4s, hold, ease back, all in one
            # expression: two smoothstep ramps and a min(). No nested if(),
            # so ffmpeg's parser stays well clear of its limit. PUNCH_UP and
            # PUNCH_DOWN are seconds into this segment, so the ramp lands on
            # the sentence even when the shot cuts across it.
            local ramp up down zx zy
            ramp=$(awk -v f="$FPS" 'BEGIN { printf "%.3f", 0.4 * f }')
            up=$(awk -v v="${PUNCH_UP:-0}" -v f="$FPS" 'BEGIN { printf "%.3f", v * f }')
            down=$(awk -v v="${PUNCH_DOWN:-0}" -v f="$FPS" 'BEGIN { printf "%.3f", v * f }')
            if [[ "${FACE_CX_OUT:-0}" -gt 0 ]]; then
                zx="max(0,min(iw-iw/zoom,${FACE_CX_OUT}-(iw/zoom)/2))"
                zy="max(0,min(ih-ih/zoom,${FACE_CY_OUT:-$(( OUT_H / 2 ))}-(ih/zoom)/2))"
            else
                zx="iw/2-(iw/zoom)/2"
                zy="ih/2-(ih/zoom)/2"
            fi
            printf ",zoompan=z='1+%s*min((min(max((on-%s)/%s,0),1))*(min(max((on-%s)/%s,0),1))*(3-2*min(max((on-%s)/%s,0),1)),1-(min(max((on-%s)/%s,0),1))*(min(max((on-%s)/%s,0),1))*(3-2*min(max((on-%s)/%s,0),1)))':x='%s':y='%s':d=1:s=%sx%s:fps=%s,setsar=1" \
                "$MOTION_STRENGTH" "$up" "$ramp" "$up" "$ramp" "$up" "$ramp" \
                "$down" "$ramp" "$down" "$ramp" "$down" "$ramp" \
                "$zx" "$zy" "$OUT_W" "$OUT_H" "$FPS"
            ;;
    esac
}

render_segment() {
    local s="$1" e="$2" x="$3" target="$4" motion_override="${5:-}"
    local saved_motion="$MOTION" saved_strength="$MOTION_STRENGTH"
    local d ss vgraph xr motion nframes
    if [[ -n "$motion_override" ]]; then
        MOTION="$motion_override"
        MOTION_STRENGTH="${6:-$MOTION_STRENGTH}"
    fi
    printf '  shot %.2f-%.2fs x=%s\n' "$s" "$e" "$x" >&2
    d=$(awk -v a="$s" -v b="$e" 'BEGIN { printf "%.3f", b - a }')
    ss=$(awk -v a="$START" -v b="$s" 'BEGIN { printf "%.3f", a + b }')
    if [[ "$EMPHASIS_ACTIVE" == "1" && "$EMPHASIS_MOTION" == "punch" ]] &&
       awk -v a="$s" -v b="$e" -v es="$EMPHASIS_START" -v ee="$EMPHASIS_END" \
           'BEGIN { exit !(b > es && a < ee) }'; then
        # Negative up-time means the shot already starts inside the window,
        # so the zoom is held from its first frame instead of ramping again.
        PUNCH_UP=$(awk -v a="$s" -v es="$EMPHASIS_START" 'BEGIN { u = es - a; print (u < 0 ? -0.4 : u) }')
        PUNCH_DOWN=$(awk -v a="$s" -v ee="$EMPHASIS_END" 'BEGIN { d = ee - a; print (d < 0 ? 0 : d) }')
        keep_strength="$MOTION_STRENGTH"
        MOTION_STRENGTH="$EMPHASIS_STRENGTH"
        motion=$(motion_filter "$d" punch)
        MOTION_STRENGTH="$keep_strength"
    else
        motion=$(motion_filter "$d")
    fi
    nframes=$(awk -v d="$d" -v fps="$FPS" 'BEGIN { n = int(d * fps + 0.5); print (n < 1 ? 1 : n) }')
    if [[ "$x" == "both" ]]; then
        vgraph="[0:v]crop=${BOX_W}:${BOX_H}:${BOX_X}:${BOX_Y},split=2[src1][src2];[src1]scale=${OUT_W}:${OUT_H}:force_original_aspect_ratio=decrease:flags=lanczos,setsar=1[fg];[src2]scale=${OUT_W}:${OUT_H}:force_original_aspect_ratio=increase,crop=${OUT_W}:${OUT_H},boxblur=20:2,colorlevels=romax=0.5:gomax=0.5:bomax=0.5[bg];[bg][fg]overlay=(W-w)/2:(H-h)/2,setsar=1,setpts=PTS-STARTPTS,fps=${FPS},tpad=stop_mode=clone:stop=3${motion},setpts=PTS+${s}/TB,ass=filename=${TMP}/captions.ass,setpts=PTS-STARTPTS[v]"
    else
        xr=$(clamp_x "$(resolve_x "$x")")
        # A tracked path (from auto_shots) slides the crop with the face. It is
        # keyed by start time and x, so an edited shot map still wins.
        xexpr=""
        if [[ ( "$EMPHASIS_ACTIVE" != "1" || "$EMPHASIS_MOTION" == "punch" ) && -f "$AUTO_SHOTS_PATH" ]]; then
            xexpr=$(awk -v s="$s" -v x="$x" '$1 == s && $3 == x { $1 = ""; $2 = ""; $3 = ""; sub(/^[ \t]+/, ""); print; exit }' "$AUTO_SHOTS_PATH")
        fi
        if [[ -n "$xexpr" ]]; then
            vgraph="[0:v]crop=w=${CROP_W}:h=${CROP_H}:x='${BOX_X}+(${xexpr})':y=${CROP_Y},scale=${OUT_W}:${OUT_H}:flags=lanczos,setsar=1,setpts=PTS-STARTPTS,fps=${FPS},tpad=stop_mode=clone:stop=3${motion},setpts=PTS+${s}/TB,ass=filename=${TMP}/captions.ass,setpts=PTS-STARTPTS[v]"
        else
            vgraph="[0:v]crop=${CROP_W}:${CROP_H}:$(( BOX_X + xr )):${CROP_Y},scale=${OUT_W}:${OUT_H}:flags=lanczos,setsar=1,setpts=PTS-STARTPTS,fps=${FPS},tpad=stop_mode=clone:stop=3${motion},setpts=PTS+${s}/TB,ass=filename=${TMP}/captions.ass,setpts=PTS-STARTPTS[v]"
        fi
    fi
    "$FFMPEG" -y -nostdin -hide_banner -loglevel error \
        -filter_threads 1 -filter_complex_threads 1 \
        -ss "$ss" -t "$d" -i "$SRC" \
        -filter_complex "$vgraph" \
        -map "[v]" -an -frames:v "$nframes" \
        -c:v libx264 -preset "$PRESET" -crf "$CRF" -pix_fmt yuv420p -r "$FPS" \
        -threads "$THREADS" -avoid_negative_ts make_zero \
        "$target"
    MOTION="$saved_motion"
    MOTION_STRENGTH="$saved_strength"
}

audio_filter() {
    local fade_out af
    fade_out=$(awk -v d="$DUR" 'BEGIN { printf "%.3f", (d > 0.2 ? d - 0.06 : 0) }')
    af="afade=t=in:d=0.03,afade=t=out:st=${fade_out}:d=0.06"
    if [[ "$LOUDNORM" == "1" ]]; then
        local json m ln
        json=$("$FFMPEG" -nostdin -hide_banner -ss "$START" -t "$DUR" -i "$SRC" -vn \
            -af "loudnorm=I=${LOUDNORM_I}:TP=-1.5:LRA=11:print_format=json" -f null - 2>&1 \
            | sed -n '/^{/,/^}/p' || true)
        m=$(printf '%s' "$json" | python3 -c '
import json, sys
try:
    d = json.load(sys.stdin)
    v = [float(d[k]) for k in ("input_i", "input_tp", "input_lra", "input_thresh", "target_offset")]
    if any(x != x or abs(x) == float("inf") for x in v):
        raise ValueError
    print(*v)
except Exception:
    pass
' 2>/dev/null || true)
        if [[ -n "$m" ]]; then
            read -r mi mtp mlra mth moff <<< "$m"
            ln="loudnorm=I=${LOUDNORM_I}:TP=-1.5:LRA=11:measured_I=${mi}:measured_TP=${mtp}:measured_LRA=${mlra}:measured_thresh=${mth}:offset=${moff}:linear=true"
        else
            ln="loudnorm=I=${LOUDNORM_I}:TP=-1.5:LRA=11"
        fi
        af="${ln},aresample=44100,${af}"
    fi
    printf '%s' "$af"
}

if [[ -n "${TIMELINE_OUT:-}" ]]; then
    echo "=== Timeline clips ==="
    CLIPS_DIR="${CLIPS_DIR:-clips}"
    mkdir -p "$CLIPS_DIR"
    timeline_manifest="$CLIPS_DIR/manifest.tsv"
    : > "$timeline_manifest"
    clip_idx=0

    # Same crop/scale/face-following as render_segment, but deliberately
    # stops BEFORE the ASS overlay pass: Remotion is the canvas and draws the
    # captions, cards and takeovers from timeline.json.
    render_timeline_clip() {
        local s="$1" e="$2" x="$3" target="$4"
        local d ss vgraph xr xexpr nframes
        d=$(awk -v a="$s" -v b="$e" 'BEGIN { printf "%.3f", b - a }')
        ss=$(awk -v a="$START" -v b="$s" 'BEGIN { printf "%.3f", a + b }')
        nframes=$(awk -v d="$d" -v fps="$FPS" 'BEGIN { n = int(d * fps + 0.5); print (n < 1 ? 1 : n) }')
        if [[ "$x" == "both" ]]; then
            vgraph="[0:v]crop=${BOX_W}:${BOX_H}:${BOX_X}:${BOX_Y},split=2[src1][src2];[src1]scale=${OUT_W}:${OUT_H}:force_original_aspect_ratio=decrease:flags=lanczos,setsar=1[fg];[src2]scale=${OUT_W}:${OUT_H}:force_original_aspect_ratio=increase,crop=${OUT_W}:${OUT_H},boxblur=20:2,colorlevels=romax=0.5:gomax=0.5:bomax=0.5[bg];[bg][fg]overlay=(W-w)/2:(H-h)/2,setsar=1,setpts=PTS-STARTPTS,fps=${FPS},tpad=stop_mode=clone:stop=3[v]"
        else
            xr=$(clamp_x "$(resolve_x "$x")")
            xexpr=""
            if [[ -f "$AUTO_SHOTS_PATH" ]]; then
                xexpr=$(awk -v s="$s" -v x="$x" '$1 == s && $3 == x { $1 = ""; $2 = ""; $3 = ""; sub(/^[ \t]+/, ""); print; exit }' "$AUTO_SHOTS_PATH")
            fi
            if [[ -n "$xexpr" ]]; then
                vgraph="[0:v]crop=w=${CROP_W}:h=${CROP_H}:x='${BOX_X}+(${xexpr})':y=${CROP_Y},scale=${OUT_W}:${OUT_H}:flags=lanczos,setsar=1,setpts=PTS-STARTPTS,fps=${FPS},tpad=stop_mode=clone:stop=3[v]"
            else
                vgraph="[0:v]crop=${CROP_W}:${CROP_H}:$(( BOX_X + xr )):${CROP_Y},scale=${OUT_W}:${OUT_H}:flags=lanczos,setsar=1,setpts=PTS-STARTPTS,fps=${FPS},tpad=stop_mode=clone:stop=3[v]"
            fi
        fi
        printf '  clip %.2f-%.2fs x=%s -> %s\n' "$s" "$e" "$x" "$target" >&2
        "$FFMPEG" -y -nostdin -hide_banner -loglevel error \
            -filter_threads 1 -filter_complex_threads 1 \
            -ss "$ss" -t "$d" -i "$SRC" \
            -filter_complex "$vgraph" \
            -map "[v]" -an -frames:v "$nframes" \
            -c:v libx264 -preset "$PRESET" -crf "$CRF" -pix_fmt yuv420p -r "$FPS" \
            -threads "$THREADS" -avoid_negative_ts make_zero \
            "$target"
    }

    add_timeline_clip() {
        local s e x target
        s=$(awk -v v="$1" -v f="$FPS" 'BEGIN { printf "%.4f", int(v * f + 0.5) / f }')
        e=$(awk -v v="$2" -v f="$FPS" 'BEGIN { printf "%.4f", int(v * f + 0.5) / f }')
        x="${3:-$SPEAKER_X}"
        if awk -v a="$s" -v b="$e" 'BEGIN { exit !(b <= a) }'; then
            return
        fi
        clip_idx=$(( clip_idx + 1 ))
        target="$CLIPS_DIR/seg_$(printf '%03d' "$clip_idx").mp4"
        render_timeline_clip "$s" "$e" "$x" "$target"
        printf '%s\t%s\t%s\t%s\n' "$s" "$e" "$x" "$target" >> "$timeline_manifest"
    }

    if [[ -n "$SHOTS" ]]; then
        [[ -f "$SHOTS" ]] || die "shot map not found: $SHOTS"
        grep -vE '^[[:space:]]*(#|$)' "$SHOTS" | tr -d '\r' | sort -n -k1,1 > "$TMP/shots.timeline.sorted" || true
        prev_end=0.000
        while read -r a b x; do
            [[ -n "${a:-}" ]] || continue
            [[ "$a" =~ ^[0-9]+([.][0-9]+)?$ && "$b" =~ ^[0-9]+([.][0-9]+)?$ ]] || die "bad shot line: $a $b ${x:-}"
            a=$(awk -v v="$a" 'BEGIN { printf "%.3f", (v < 0 ? 0 : v) }')
            b=$(awk -v v="$b" -v d="$DUR" 'BEGIN { printf "%.3f", (v > d ? d : v) }')
            [[ -n "${x:-}" ]] || x="$SPEAKER_X"
            if awk -v a="$a" -v p="$prev_end" 'BEGIN { exit !(a > p + 0.05) }'; then
                add_timeline_clip "$prev_end" "$a" "$x"
            fi
            if awk -v a="$a" -v p="$prev_end" 'BEGIN { exit !(a < p) }'; then
                a="$prev_end"
            fi
            add_timeline_clip "$a" "$b" "$x"
            prev_end="$b"
        done < "$TMP/shots.timeline.sorted"
        if awk -v p="$prev_end" -v d="$DUR" 'BEGIN { exit !(p < d - 0.05) }'; then
            add_timeline_clip "$prev_end" "$DUR" "${x:-$SPEAKER_X}"
        fi
    else
        add_timeline_clip 0 "$DUR" "$SPEAKER_X"
    fi

    # Voice-only track for the React canvas (and the music/SFX mix).
    "$FFMPEG" -y -nostdin -hide_banner -loglevel error \
        -ss "$START" -t "$DUR" -i "$SRC" -vn \
        -af "$(audio_filter)" \
        -ar 44100 -ac 2 -c:a aac -b:a 192k "$CLIPS_DIR/voice.mp4"

    # TRIM_SILENCE replaces WORDS_JSON with a file inside this script's
    # temporary directory. The timeline assembler runs after this process
    # exits, so persist the remapped timings beside the rendered clips.
    if [[ "$TRIM_SILENCE" == "1" && -n "$WORDS_JSON" && -f "$WORDS_JSON" ]]; then
        stable_words="$CLIPS_DIR/trim.words.json"
        cp "$WORDS_JSON" "$stable_words"
        WORDS_JSON="$stable_words"
    fi

    # The canvas needs the explainer PLAN, not the rendered scenes, and this
    # branch exits before Render would build it.
    if [[ "$EXPLAIN" == "1" && -z "$EXPLAIN_PLAN" ]]; then
        words_for_explain="${WORDS_JSON:-}"
        if [[ -z "$words_for_explain" || ! -f "$words_for_explain" ]]; then
            echo '[]' > "$TMP/explain_words.json"
            words_for_explain="$TMP/explain_words.json"
        fi
        DUR="$DUR" EXPLAIN_LLM="$EXPLAIN_LLM" \
        EXPLAIN_LLM_MODEL="$EXPLAIN_LLM_MODEL" \
        EXPLAIN_LLM_BASE_URL="$EXPLAIN_LLM_BASE_URL" \
        EXPLAIN_LLM_KEY="$EXPLAIN_LLM_KEY" EXPLAIN_SPANS="$EXPLAIN_SPANS" \
        EXPLAIN_MIN="$EXPLAIN_MIN" EXPLAIN_MAX="$EXPLAIN_MAX" \
        EXPLAIN_VIDEO="$SRC" EXPLAIN_VIDEO_START="$START" \
        EXPLAIN_FRAMES="$EXPLAIN_FRAMES" EXPLAIN_FFMPEG="$FFMPEG" \
        EXPLAIN_RAW_OUT="${EXPLAIN_RAW_OUT:-}" \
            python3 "$SCRIPT_DIR/scripts/explain_plan.py" "$words_for_explain" "$EXPLAIN_OUT"
    fi

    TIMELINE_OUT="$TIMELINE_OUT" CLIPS_DIR="$CLIPS_DIR" \
    MANIFEST="$timeline_manifest" PIPELINE_OUT="$CLIPS_DIR/pipeline.json" \
    INPUT_SOURCE="$INPUT_SOURCE" INPUT_START="$INPUT_START" INPUT_END="$INPUT_END" INPUT_WORDS="$INPUT_WORDS" \
    SRC_PATH="$SRC" START="$START" DUR="$DUR" OUT_W="$OUT_W" OUT_H="$OUT_H" FPS="$FPS" \
    BOX_X="$BOX_X" BOX_Y="$BOX_Y" BOX_W="$BOX_W" BOX_H="$BOX_H" \
    CROP_W="$CROP_W" CROP_H="$CROP_H" CROP_Y="$CROP_Y" MAX_X="$MAX_X" \
    GRAPHICS_PLAN_PATH="${graphics_plan:-}" WORDS_PATH="${WORDS_JSON:-}" ASS_PATH="$ASS" \
    FACES_PATH="${AUTO_SHOTS_OUT}.faces.json" SHOTS_PATH="${SHOTS:-}" \
    HEADLINE_FONT_SANS="$HEADLINE_FONT_SANS" HEADLINE_HAND_FONT="$HEADLINE_HAND_FONT" \
    HEADLINE_KEYWORD="$HEADLINE_KEYWORD" HEADLINE_TRACKING="$HEADLINE_TRACKING" \
    HEADLINE_SHADOW="$HEADLINE_SHADOW" HEADLINE_OUTLINE="$HEADLINE_OUTLINE" \
    HEADLINE_SIZE="$HEADLINE_SIZE" HEADLINE_HAND_SCALE="$HEADLINE_HAND_SCALE" \
    HEADLINE_COLOR="$HEADLINE_COLOR" HEADLINE_KEYWORD_COLOR="$HEADLINE_KEYWORD_COLOR" \
    CAPTION_TRACKING="$CAPTION_TRACKING" CAPTION_SHADOW="$CAPTION_SHADOW" \
    CAPTION_FONT="${FONT:-DejaVu Sans}" CAPTION_SIZE="${FONT_SIZE:-64}" \
    CAPTION_OUTLINE="${OUTLINE:-5}" CAPTION_MARGIN_V="${MARGIN_V:-225}" \
    WORDS_PER_PHRASE="$WORDS_PER_PHRASE" WORD_MAX_CHARS="$WORD_MAX_CHARS" PHRASE_PAUSE="$PHRASE_PAUSE" \
    EMPHASIS="${EMPHASIS:-0}" EMPHASIS_PUNCH="${EMPHASIS_PUNCH:-0.08}" \
    MUSIC="$MUSIC" MUSIC_FILE="${MUSIC_FILE:-}" SFX="$SFX" EXPLAIN="${EXPLAIN:-0}" \
    EXPLAIN_OUT="${EXPLAIN_OUT:-explain.json}" \
    RENDERER="$RENDERER" FONT_DIR="$FONT_DIR" \
        python3 "$SCRIPT_DIR/scripts/pipeline_manifest.py"

    echo "timeline: wrote $CLIPS_DIR/pipeline.json and $clip_idx clip(s); run scripts/emit_timeline.py to assemble timeline.json" >&2
    exit 0
fi

render_list="$TMP/list.txt"
: > "$render_list"
idx=0
prev_end="0.000"

snap() { awk -v v="$1" -v f="$FPS" 'BEGIN { printf "%.4f", int(v * f + 0.5) / f }'; }

emit_segment() {
    local s e x="$3" motion="${4:-}" strength="${5:-}"
    # Snap cut points to the frame grid so rounding can't accumulate audio/video drift.
    s=$(snap "$1"); e=$(snap "$2")
    if awk -v a="$s" -v b="$e" 'BEGIN { exit !(b <= a) }'; then return; fi
    idx=$((idx + 1))
    local target="$TMP/seg_$(printf '%03d' "$idx").mp4"
    if [[ -n "$motion" ]]; then
        render_segment "$s" "$e" "$x" "$target" "$motion" "$strength"
    else
        render_segment "$s" "$e" "$x" "$target"
    fi
    printf "file '%s'\n" "$target" >> "$render_list"
}

render_range() {
    local s="$1" e="$2" x="$3"
    if awk -v a="$s" -v b="$e" 'BEGIN { exit !(b <= a) }'; then
        return
    fi
    if [[ "$EMPHASIS_ACTIVE" != "1" || "$EMPHASIS_MOTION" == "punch" ]]; then
        emit_segment "$s" "$e" "$x"
        return
    fi

    local es="$EMPHASIS_START" ee="$EMPHASIS_END"
    local before_end in_start in_end after_start
    before_end=$(awk -v a="$s" -v b="$e" -v es="$es" 'BEGIN { print (b < es ? b : es) }')
    if awk -v a="$s" -v b="$before_end" 'BEGIN { exit !(b > a) }'; then
        emit_segment "$s" "$before_end" "$x"
    fi
    in_start=$(awk -v a="$s" -v es="$es" 'BEGIN { print (a > es ? a : es) }')
    in_end=$(awk -v b="$e" -v ee="$ee" 'BEGIN { print (b < ee ? b : ee) }')
    if awk -v a="$in_start" -v b="$in_end" 'BEGIN { exit !(b > a) }'; then
        emit_segment "$in_start" "$in_end" "$x" "$EMPHASIS_MOTION" "$EMPHASIS_STRENGTH"
    fi
    after_start=$(awk -v a="$s" -v ee="$ee" 'BEGIN { print (a > ee ? a : ee) }')
    if awk -v a="$after_start" -v b="$e" 'BEGIN { exit !(b > a) }'; then
        emit_segment "$after_start" "$e" "$x"
    fi
}

if [[ -n "$SHOTS" ]]; then
    [[ -f "$SHOTS" ]] || die "shot map not found: $SHOTS"
    grep -vE '^[[:space:]]*(#|$)' "$SHOTS" | tr -d '\r' | sort -n -k1,1 > "$TMP/shots.sorted" || true
    [[ -s "$TMP/shots.sorted" ]] || die "shot map is empty: $SHOTS"

    last_x=""
    while read -r a b x; do
        if [[ -z "${a:-}" ]]; then
            continue
        fi
        if ! [[ "$a" =~ ^[0-9]+([.][0-9]+)?$ && "$b" =~ ^[0-9]+([.][0-9]+)?$ ]]; then
            die "bad shot line: $a $b ${x:-}"
        fi
        a=$(awk -v v="$a" 'BEGIN { printf "%.3f", (v < 0 ? 0 : v) }')
        b=$(awk -v v="$b" -v d="$DUR" 'BEGIN { printf "%.3f", (v > d ? d : v) }')
        if awk -v a="$a" -v b="$b" 'BEGIN { exit !(b <= a) }'; then
            printf 'warning: skipping empty shot %s-%s\n' "$a" "$b" >&2
            continue
        fi
        if [[ -z "${x:-}" ]]; then
            x="$SPEAKER_X"
        fi

        if awk -v a="$a" -v p="$prev_end" 'BEGIN { exit !(a > p + 0.05) }'; then
            # Fill a gap with the framing of the shot that follows it, so a
            # stray leading sliver does not flash a centre crop.
            render_range "$prev_end" "$a" "${x:-$SPEAKER_X}"
        fi

        if awk -v a="$a" -v p="$prev_end" 'BEGIN { exit !(a < p) }'; then
            a="$prev_end"
            if awk -v a="$a" -v b="$b" 'BEGIN { exit !(b <= a) }'; then
                continue
            fi
        fi

        render_range "$a" "$b" "$x"
        prev_end="$b"
        last_x="$x"
    done < "$TMP/shots.sorted"

    if awk -v p="$prev_end" -v d="$DUR" 'BEGIN { exit !(p < d - 0.05) }'; then
        render_range "$prev_end" "$DUR" "${last_x:-$SPEAKER_X}"
    fi
else
    render_range 0 "$DUR" "$SPEAKER_X"
fi

(( idx > 0 )) || die "no segments rendered"


echo "=== Concat + audio ==="
"$FFMPEG" -y -nostdin -hide_banner -loglevel error \
    -f concat -safe 0 -i "$render_list" -c copy "$TMP/video.mp4"

"$FFMPEG" -y -nostdin -hide_banner -loglevel error \
    -i "$TMP/video.mp4" \
    -ss "$START" -t "$DUR" -i "$SRC" \
    -map 0:v:0 -map 1:a:0? \
    -af "$(audio_filter)" \
    -c:v copy -c:a aac -b:a "$AUDIO_BITRATE" -ar 44100 -ac 2 \
    -movflags +faststart -shortest "$OUT"

if [[ "$EXPLAIN" == "1" ]]; then
    echo "=== Explainer ==="
    explain_plan_file="$EXPLAIN_PLAN"
    if [[ -z "$explain_plan_file" ]]; then
        explain_plan_file="$EXPLAIN_OUT"
        words_for_explain="$WORDS_JSON"
        if [[ -z "$words_for_explain" || ! -f "$words_for_explain" ]]; then
            echo '[]' > "$TMP/explain_words.json"
            words_for_explain="$TMP/explain_words.json"
        fi
        DUR="$DUR" EXPLAIN_LLM="$EXPLAIN_LLM" \
        EXPLAIN_LLM_MODEL="$EXPLAIN_LLM_MODEL" \
        EXPLAIN_LLM_BASE_URL="$EXPLAIN_LLM_BASE_URL" \
        EXPLAIN_LLM_KEY="$EXPLAIN_LLM_KEY" EXPLAIN_SPANS="$EXPLAIN_SPANS" \
        EXPLAIN_MIN="$EXPLAIN_MIN" EXPLAIN_MAX="$EXPLAIN_MAX" \
        EXPLAIN_VIDEO="$SRC" EXPLAIN_VIDEO_START="$START" \
        EXPLAIN_FRAMES="$EXPLAIN_FRAMES" EXPLAIN_FFMPEG="$FFMPEG" \
        EXPLAIN_RAW_OUT="${EXPLAIN_RAW_OUT:-}" \
            python3 "$SCRIPT_DIR/scripts/explain_plan.py" "$words_for_explain" "$explain_plan_file"
    fi
    [[ -f "$explain_plan_file" ]] || die "explain plan not found: $explain_plan_file"

    mapfile -t explain_spans < <(python3 -c 'import json,sys
for s in json.load(open(sys.argv[1]))["spans"]:
    print(s["start"], s["end"])' "$explain_plan_file")

    SFX_SPANS=("${explain_spans[@]}")
    if (( ${#explain_spans[@]} == 0 )); then
        echo "no explainer spans; leaving the short as it is"
    else
        python3 -c 'import PIL' 2>/dev/null || die "EXPLAIN=1 needs Pillow"
        python3 "$SCRIPT_DIR/scripts/explain_render.py" "$explain_plan_file" "$TMP/explain"

        enable=""
        for span in "${explain_spans[@]}"; do
            read -r s e <<< "$span"
            [[ -n "$enable" ]] && enable+="+"
            enable+="between(t,$s,$e)"
        done

        pip_side=$(( OUT_W * 62 / 100 ))
        pip_x=$(( (OUT_W - pip_side) / 2 ))
        pip_y=$(( OUT_H * 5 / 100 ))
        pip_w=$(( OUT_W * 26 / 100 ))
        pip_dx=$(( OUT_W - pip_w - 40 ))
        pip_dy=96

        if [[ "$EXPLAIN_PIP" == "rect" ]]; then
            fc="[0:v]split=3[base][pipsrc][bgsrc];"
        else
            fc="[0:v]split=2[base][bgsrc];"
        fi
        if [[ "$EXPLAIN_BG" == "blur" ]]; then
            fc+="[bgsrc]boxblur=20:3,eq=brightness=-0.12:saturation=0.5[bg];"
        else
            fc+="[bgsrc]drawbox=x=0:y=0:w=iw:h=ih:color=black@1.0:t=fill[bg];"
        fi
        fc+="[base][bg]overlay=0:0:enable='${enable}'[v1];"
        if [[ "$EXPLAIN_PIP" == "rect" ]]; then
            fc+="[pipsrc]crop=${pip_side}:${pip_side}:${pip_x}:${pip_y},scale=${pip_w}:${pip_w},"
            fc+="drawbox=x=0:y=0:w=iw:h=ih:color=0xFFD400@0.95:t=8[pip];"
        fi

        prev="v1"
        i=0
        for span in "${explain_spans[@]}"; do
            read -r s e <<< "$span"
            fc+="[$(( i + 1 )):v]setpts=PTS+${s}/TB[o${i}];"
            fc+="[${prev}][o${i}]overlay=0:0:enable='between(t,${s},${e})':eof_action=pass[v$(( i + 3 ))];"
            prev="v$(( i + 3 ))"
            i=$(( i + 1 ))
        done
        if [[ "$EXPLAIN_PIP" == "rect" ]]; then
            fc+="[${prev}][pip]overlay=${pip_dx}:${pip_dy}:enable='${enable}'[vpip];"
            prev="vpip"
        fi
        # The takeovers are opaque, so the captions burnt into the base video
        # disappear for as long as they last - which is most of a short that
        # has three of them. Burn the cues that fall inside a takeover on top.
        python3 - "$TMP/captions.plain.ass" "$TMP/explain_captions.ass" \
            "${explain_spans[@]}" <<'PY' || true
import sys

def secs(stamp):
    h, m, rest = stamp.strip().split(":")
    return int(h) * 3600 + int(m) * 60 + float(rest)

spans = []
for raw in sys.argv[3:]:
    a, b = raw.split()
    spans.append((float(a), float(b)))

src, dst = sys.argv[1], sys.argv[2]
out = []
for line in open(src, encoding="utf-8", errors="replace"):
    if line.startswith("Dialogue:"):
        start = secs(line.split(",", 3)[1])
        if not any(a - 0.01 <= start <= b for a, b in spans):
            continue
    out.append(line)
open(dst, "w", encoding="utf-8").write("".join(out))
PY
        if grep -q '^Dialogue:' "$TMP/explain_captions.ass" 2>/dev/null; then
            fc+="[${prev}]ass=filename=${TMP}/explain_captions.ass[vcap];"
            prev="vcap"
        fi
        fc="${fc%;}"

        explain_inputs=()
        for (( k = 0; k < ${#explain_spans[@]}; k++ )); do
            explain_inputs+=(-i "$TMP/explain/explain_${k}.mov")
        done

        "$FFMPEG" -y -nostdin -hide_banner -loglevel error \
            -i "$OUT" "${explain_inputs[@]}" \
            -filter_complex "$fc" -map "[$prev]" -map 0:a? \
            -c:v libx264 -preset "$PRESET" -crf "$CRF" -pix_fmt yuv420p \
            -c:a copy -movflags +faststart "$TMP/explained.mp4"
        mv "$TMP/explained.mp4" "$OUT"
        echo "explainer: ${#explain_spans[@]} takeover(s) composited"
    fi
fi

if [[ "$MUSIC" != "off" || "$SFX" == "on" || "$SFX" == "1" ]]; then
    echo "=== Music + SFX ==="
    if ! "$FFPROBE" -v error -select_streams a:0 -show_entries stream=index \
            -of csv=p=0 "$OUT" 2>/dev/null | grep -q .; then
        echo "no audio in the render; skipping the bed" >&2
    else
        bed_level=0
        case "$MUSIC" in
            low) bed_level=0.10 ;;
            normal) bed_level=0.18 ;;
        esac
        mix_inputs=(-i "$OUT")
        mix_fc="[0:a]asplit=2[voice][sc];"
        mix_map="voice"
        n=1
        if [[ "$MUSIC" != "off" ]]; then
            bed="$MUSIC_FILE"
            if [[ -z "$bed" ]]; then
                # Placeholder pad: a slow A5 drone, filtered until it sits
                # under a voice without competing with it.
                bed="$TMP/bed.wav"
                "$FFMPEG" -y -nostdin -hide_banner -loglevel error \
                    -f lavfi -i "aevalsrc='0.30*sin(2*PI*110*t)+0.22*sin(2*PI*164.81*t)+0.14*sin(2*PI*220*t)+0.10*sin(2*PI*329.63*t)':s=44100:d=8" \
                    -af "tremolo=f=0.18:d=0.35,lowpass=f=1600,afade=t=in:d=1.5,afade=t=out:st=6.5:d=1.5" \
                    "$bed"
            fi
            mix_inputs+=(-stream_loop -1 -i "$bed")
            mix_fc+="[$n:a]volume=${bed_level},atrim=0:${DUR},afade=t=out:st=$(awk -v d="$DUR" 'BEGIN { printf "%.2f", (d > 1.2 ? d - 0.8 : 0) }'):d=0.8[bed];"
            mix_fc+="[bed][sc]sidechaincompress=threshold=${MUSIC_DUCK}:ratio=6:attack=20:release=350[ducked];"
            mix_fc+="[voice][ducked]amix=inputs=2:duration=first:normalize=0[bedmix];"
            mix_map="bedmix"
            n=$(( n + 1 ))
        fi
        if [[ ( "$SFX" == "on" || "$SFX" == "1" ) && ${#SFX_SPANS[@]} -gt 0 ]]; then
            whoosh="$TMP/whoosh.wav"
            # Placeholder whoosh: shaped noise, 0.45s, no tone to go stale.
            "$FFMPEG" -y -nostdin -hide_banner -loglevel error -f lavfi \
                -i "anoisesrc=d=0.5:c=pink:a=0.5:r=44100" \
                -af "highpass=f=350,lowpass=f=4800,afade=t=in:d=0.16,afade=t=out:st=0.22:d=0.28,volume=0.6" \
                "$whoosh"
            mix_inputs+=(-i "$whoosh")
            splits=""
            for (( k = 0; k < ${#SFX_SPANS[@]}; k++ )); do
                splits+="[w${k}]"
            done
            mix_fc+="[$n:a]asplit=${#SFX_SPANS[@]}${splits};"
            labels=""
            for (( k = 0; k < ${#SFX_SPANS[@]}; k++ )); do
                read -r ws _we <<< "${SFX_SPANS[$k]}"
                # Start the whoosh a hair before the cut so it lands on it.
                ms=$(awk -v s="$ws" 'BEGIN { printf "%d", (s > 0.05 ? (s - 0.05) * 1000 : 0) }')
                mix_fc+="[w${k}]adelay=${ms}|${ms}[sfx${k}];"
                labels+="[sfx${k}]"
            done
            mix_fc+="[${mix_map}]${labels}amix=inputs=$(( ${#SFX_SPANS[@]} + 1 )):duration=first:normalize=0[sfxmix];"
            mix_map="sfxmix"
        fi
        mix_fc="${mix_fc%;}"
        "$FFMPEG" -y -nostdin -hide_banner -loglevel error "${mix_inputs[@]}" \
            -filter_complex "$mix_fc" -map 0:v:0 -map "[${mix_map}]" \
            -c:v copy -c:a aac -b:a "$AUDIO_BITRATE" -ar 44100 -ac 2 \
            -movflags +faststart -shortest "$TMP/mixed.mp4"
        mv "$TMP/mixed.mp4" "$OUT"
        echo "audio: bed=${MUSIC}${MUSIC_FILE:+ ($MUSIC_FILE)} sfx=${SFX} (${#SFX_SPANS[@]} takeover(s))"
    fi
fi

echo "=== Done: $OUT ==="
ls -lh "$OUT"
if command -v "$FFPROBE" >/dev/null 2>&1; then
    "$FFPROBE" -v error -select_streams v:0 \
        -show_entries stream=width,height -of csv=s=x:p=0 "$OUT"
    "$FFPROBE" -v error -show_entries format=duration -of default=nw=1:nk=1 "$OUT"
fi
