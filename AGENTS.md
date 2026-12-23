# love-it

Podcast → 1080×1920 vertical short. `make_short.sh` is the whole renderer;
`.github/workflows/make-short.yml` is the only caller that matters, and it
exposes just `source_url` / `source_path` — everything else defaults.

## Pipeline

Resolve source → Transcribe source (whole file, only to choose a moment) →
Pick moment → Fetch window → Transcribe window → Render → Upload.

`PICK_START` / `PICK_DUR` in `$GITHUB_ENV` are the handoff between steps; the
workflow writes fallback defaults there in case selection fails.

## Running it locally

```bash
SRC=input.mp4 START=0 DUR=60 WORDS_JSON=words.json AUTO_SHOTS=1 \
GRAPHICS=0 EXPLAIN=1 bash make_short.sh
```

`scripts/transcribe.py in.wav out.srt` writes `out.words.json` next to the srt.
`WHISPER_MODEL`, `WHISPER_BEAM`, `WHISPER_LANGUAGE` are the knobs. Timing on a
4-core box: tiny/5 ≈ 20× realtime, tiny/1 ≈ 33×, base/1 ≈ 13×.

Graphics overlays are off by default (`GRAPHICS=0`) and off in CI: no hook,
callout cards, arrows or progress bar. Explainers are separate and stay on in
CI (`EXPLAIN=1`), so the gauge/flowchart takeovers still cut in. Set
`GRAPHICS=1` to restore the overlays. When enabled, `GRAPHICS_TITLE` puts the
hook on screen for the first seconds and keeps every other graphic out of that
band. The planner does not generate number/stat cards; the yellow box with
black copy is gone from both renderers. `HEADLINE=auto` (the default) moves the
hook above the head when the band would cover it, and down to the lower third
when the crop leaves no room above; the face band comes from `auto_shots.py`,
including a face-only pass for the low-res "both" layout. `PICK_SLACK` is how
far past the target the picker may run to end on a finished sentence.

`scripts/caption_text.py` is the single source of truth for caption and
overlay copy: it repairs split clock times ("9" ".30" "p.m." -> "9:30 p.m."),
merges split homophones from its `CONFUSIONS` table (with context, so
"an action than" becomes "inaction than" but "an action movie" is left
alone), groups words into phrases that stay on screen together, picks the one
keyword that goes yellow, and picks the money line for the punch-in. Both
`words_to_ass.py` and `graphics_plan.py` import it, so a card cannot read
differently from the caption under it.

`graphics_plan.py` proofreads every callout card against the transcript
and rewrites one that carries a word nobody said, using the words actually
spoken over that card, then logs `graphics: [transcript fallback] <old> -> <new>`.
The editorial HOOK (`GRAPHICS_TITLE`) is not a transcript claim: on a mismatch
it logs `hook keeps its wording ...` and keeps the hook verbatim. The build
never stops for a paraphrase. `pick_moment.py` falls back the same way when
its model is unavailable, so a rules pick still ships a hook.

## Headline card

The hook floats, it is not a black box. The whole line is the clean sans face
(`HEADLINE_FONT_SANS`, default Inter) in white; exactly one word is the
semantic core and is the only word in a handwriting face and yellow:
`HEADLINE_KEYWORD=auto|off`, `HEADLINE_HAND_FONT=caveat|marker`. The picker
prefers a number, proper noun, or strong verb/noun and tie-breaks to the
earlier word; it logs `graphics: headline emphasis -> "<word>"`. Tracking is
`HEADLINE_TRACKING=-2` on the sans run, the hand run keeps its natural spacing.
The card has no fill: ASS uses `BorderStyle=1`, a dark 1px outline and a
layered shadow (`HEADLINE_SHADOW`); React uses text-shadow only. Placement
(`above_head` / `lower_third` from `card.rect`), 2-line word-safe wrap, and the
drop after the window are unchanged.

## Remotion canvas (Python is the brain)

Python owns every decision: YuNet/Haar faces, RDP smoothing, diarization and
active-speaker choice, caption grouping, the proofreader, and graphics DATA.
Remotion is the canvas only. It must never run ONNX or per-frame face
detection; it reads a JSON blueprint and paints it.

`scripts/emit_timeline.py` runs the existing pipeline and writes
`timeline.json` plus pre-cropped `clips/*.mp4` (talking-head segments, stop
before the overlay/ASS pass):

```json
{
  "canvas": {"w":1080, "h":1920, "fps":30, "duration_s":18.35},
  "fonts": {
    "headline_sans": {"family":"Inter","src":"fonts/Inter-Bold.ttf","tracking":-2,"font_scale":0.828},
    "headline_hand": {"family":"Caveat","src":"fonts/Caveat.ttf","scale":1.28},
    "caption": {"family":"Inter","src":"fonts/Inter-Bold.ttf","tracking":-1,"font_scale":0.828,"size":80,"outline":4,"margin_v":480,"wrap_chars":24,"shadow":{"depth":2,"color":"#000000"}}
  },
  "audio": {"voice":"clips/voice.mp4","music":{"src":...,"gain_db":...,"duck":true},"sfx":true,
            "whiteboard_sfx":true,"whiteboard_music":"sfx/pluck.wav"},
  "segments": [
    {"id","start","end","type":"talking_head","clip":"clips/seg_001.mp4","face":{"box":[...],"active_speaker":"host|guest"},"punch_in":{...}|null},
    {"id","start","end","type":"graphic_takeover","graphic":"gauge|flowchart|stat|whiteboard","payload":{...},"pip":{"clip":"clips/seg_001.mp4","face":{...}}|null}
  ],
  "captions": [{"start","end","words":[{"text","highlight","start","end","stopword"}]}],
  "cards": [{"id","start","end","text","kind":"hook|callout","emphasis_word","placement","rect","tracking","shadow","transcript_fallback"}],
  "proofreader_log": [...]
}
```

`cards[].rect` is the resolved safe rectangle and both renderers use it.
Takeover segments carry the planner's scene in `payload` plus `title_lines`
(and `text_lines` on flow steps and tree nodes). `emit_timeline.py` wraps
those with the same DejaVu metrics as `explain_render.py`, so the canvas gets
the ffmpeg line breaks instead of guessing with a character count.

`font_scale` is the measured libass factor (ASS `FontSize` renders at ~0.828
of a CSS pixel); both renderers apply it so the same JSON looks the same.
Caption words carry their own start/end so the yellow word follows the spoken
word like `words_to_ass.py`, with one keyword always lit.

Fonts are bundled, never fetched: vendor the `.ttf` under `fonts/`, install it
for the ffmpeg/ASS path, and serve the same file to React via `staticFile` and
`@remotion/fonts` (`loadFont`). CI is headless Linux with no handwriting fonts.

`RENDERER=ffmpeg|remotion|both` selects the path. CI defaults to `both` and
uploads `short-baseline-ffmpeg` (the untouched `make_short.sh` render) next to
`short-remotion`; local default stays `ffmpeg` until parity is proven. Run the
canvas with `npm run render --prefix remotion -- --json timeline.json --out out.mp4`.

When `EXPLAIN=1`, `emit_timeline.py` also asks `explain_plan.py` for the scene
plan. The timeline branch exits before the Render section, so without this the
canvas would see no takeovers. Python still decides every scene; Remotion only
paints the payload.

## Whiteboard takeover

`TAKEOVER_STYLE=auto|flowchart|gauge|whiteboard` chooses the takeover style.
`auto` (default) uses a whiteboard for a comparison/argument/2x2 matrix
(`tree` and `bars` scenes), a flowchart for a sequence (`flow`), and a gauge
for a `fill`. `whiteboard` forces tree/flow/bars to whiteboard; `flowchart`
and `gauge` keep the original mapping. Whiteboard geometry lives in
`scripts/whiteboard_plan.py`; `graphics_plan.takeover_graphic()` exposes the
takeover side of the contract and `emit_timeline.py` attaches it.
It only uses the `at` fields already produced by `explain_plan.py`'s Whisper
word boundaries, never a second timing source.

```json
{
  "type": "whiteboard",
  "kicker": "THE ARGUMENT",
  "title": "Why it feels slow",
  "title_underline": true,
  "paths": [
    {"d": "M 132 500 ...", "stroke": "#1C1C1C", "width": 6,
     "at": 5.0, "draw_dur": 0.62, "label": "", "label_at": 0}
  ],
  "accents": [{"d": "M ...", "color": "#2563EB", "at": 5.4}],
  "cutouts": [{"rect": [174, 522, 732, 114], "text": "you feel behind", "at": 5.2}]
}
```

`paths` and `accents` are drawn with `stroke-dashoffset` from `at` for
`draw_dur`; `cutouts` are drop-shadowed paper strips revealed at `at`. A felt-tip
nib follows the active stroke tip. The panel is framed and static: on 9:16 it
occupies the middle of the canvas, above the caption band and below the PiP.
Do not add an infinite pan unless `canvas.w > canvas.h`; there is no room for
one in a vertical short. The header reuses the bundled Caveat font; do not add
a web-font fetch. Captions and the existing `<PiP>` paint above the paper
(still the real active speaker, cropped around `pip.face.box` for whiteboard).

`WHITEBOARD_SFX=on|off` adds the marker/paper micro-SFX and the quiet pluck bed
from `remotion/public/sfx/` under a whiteboard beat. Voice stays dominant.
`render.mjs` applies `loudnorm=I=-14:TP=-1.5:LRA=11` after Remotion's mix so the
canvas matches the ffmpeg baseline; `LOUDNORM=off` opts out locally.

`TTS=off|edge` is the isolated faceless seed. With `edge`, run
`emit_timeline.py --tts edge --script "..."`; it uses `edge-tts`
(`WordBoundary` timestamps) to write `clips/tts/words.json`, builds the same
whiteboard payload, and emits no talking-head segments or source-video
dependency. Keep this path separate from the podcast render. The workflow only
installs `edge-tts` when `TTS=edge`.

Existing `Flowchart` and `Gauge` components and their payload mapping are
untouched; forcing `TAKEOVER_STYLE=flowchart` reproduces the old
gauge/flowchart/stat takeovers byte-for-byte.

`scripts/auto_shots.py cuts.txt out.txt` needs `SRC START DUR BOX_X BOX_Y
BOX_W BOX_H CROP_W` and reads `YUNET_MODEL` / `./yunet.onnx` for face
detection (falls back to Haar, which is much worse).

## Gotchas that cost a run each

- ffmpeg refuses an input and output that are the same file. A URL source
  already leaves `full.wav` behind, so the whole-file transcribe pass must
  reuse it rather than re-encode it.
- `-vf crop=x='<expr>'` runs through the expression parser, which gives up
  around a hundred nested `if()`. Keep generated paths under ~70 segments.
- The workflow steps are plain bash; `/tmp/dump_steps.py`-style extraction
  (parse the YAML, write each `run:` to a file) lets you drive them by hand
  with `GITHUB_ENV` pointed at a temp file instead of waiting for CI.
- Run is green ≠ selection worked. Check `SRC_TOTAL` / `PICK_START` in the
  log, and `pick.json` in the artifact, before believing the output.
- Explainer takeovers are opaque. ffmpeg composites them after the captions
  are burnt, so captions sit on top; the React canvas renders scenes first and
  captions last to match. The takeover PiP is a 669px square at x=205,y=96
  scaled to 280px with an 8px accent border in both paths.
- The music bed and the whooshes are mixed in a third pass *after* the
  explainer, so `MUSIC`/`SFX` cannot disturb the voice pass or the captions.
  `MUSIC=off SFX=off` runs no pass at all.
- `amix duration=first` takes its length from the first input, and an `asplit`
  with an unconnected output truncates the whole render (0.5s of whoosh out of
  an 18s short). Split the whoosh once, outside the per-span loop.
- `set -u` is on: an array that is only filled inside a conditional
  (`SFX_SPANS`) has to be initialised at the top.
