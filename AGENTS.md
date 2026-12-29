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
  "audio": {"voice":"clips/voice.mp4","music":{"src":...,"gain_db":...,"duck":true},"sfx":true},
  "segments": [
    {"id","start","end","type":"talking_head","clip":"clips/seg_001.mp4","face":{"box":[...],"active_speaker":"host|guest"},"punch_in":{...}|null},
    {"id","start","end","type":"graphic_takeover","graphic":"gauge|flowchart|stat","payload":{...},"pip":{"clip":"clips/seg_001.mp4","face":{...}}|null}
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

When `EXPLAIN=1`, `explain_plan.py` tries the configured OpenAI-compatible
planner, then falls back to transcript-grounded rules if the key is missing, the
request fails, or the model returns no usable scenes. The fallback recognises
spoken time quantities, a complex-to-attainable shift, and explicit focused-work
routines; it never invents numeric values. Set `EXPLAIN_FALLBACK=none` to
disable it. `EXPLAIN_LLM_TIMEOUT` and `EXPLAIN_LLM_RETRIES` control the
network retry budget.

For `RENDERER=both`, the first FFmpeg pass writes `explain.json`. The later
`emit_timeline.py` pass reuses that exact plan instead of calling the LLM
again; this keeps the FFmpeg and Remotion versions in sync and avoids replacing
a valid plan with an empty one. It must also inherit `TRIM_SILENCE` and the
same trim settings. The remapped `trim.words.json` is copied beside the
timeline clips before the temporary directory is removed. The workflow checks
that the Remotion canvas duration matches the FFmpeg baseline within 250 ms;
this catches a source-time/trimmed-time mismatch before a video is uploaded.

The Remotion explainer PiP uses each segment's `face.box` from the timeline
rather than a fixed crop near the top of the canvas. That matters when auto
framing chooses the `both` layout, where the speaker sits in a horizontal
band around the vertical frame's centre. Python still decides every scene;
Remotion only paints the payload.

`scripts/auto_shots.py cuts.txt out.txt` needs `SRC START DUR BOX_X BOX_Y
BOX_W BOX_H CROP_W` and reads `YUNET_MODEL` / `./yunet.onnx` for face
detection (falls back to Haar, which is much worse).

## 2D stick-figure beats (default for `animate_short.py`)

`animate_short.py --mode 2d` is the default path. The renderer is fixed SVG
(`animation/scratch/scene2d.html`); the model never writes renderer code, it
writes a choreography:

```json
{"headline": "WHY ARE YOU\nSTAYING IN?",
 "actors": [{"id": "you", "x": 0.34}],
 "props": [{"id": "door", "type": "door", "x": 0.78}],
 "steps": [{"t": 0, "actor": "you", "action": "walk", "x": 0.62},
           {"t": 1.2, "prop": "door", "action": "open"}],
 "labels": []}
```

`scripts/gen_scene_2d.py` prompts Nemotron for that JSON, then `coerce_plan`
keeps only the known vocabulary (actor verbs in `ACTOR_ACTIONS`, prop verbs in
`PROP_ACTIONS`, prop types in `PROP_TYPES`), clamps `x` to 0.12–0.88, drops
invented labels, and rejects a plan with no movement. Anything unusable falls
back to `fallback_plan`, which picks the phone for messages, the door for
staying in/leaving and a speech bubble otherwise, so the phrase always comes
from the beat.

`animation/scratch/build_scene2d.py spec.json` is the builder (same CLI as
`build_code.py`: `--snap 1.5,3.2` writes PNGs next to the mp4). Renders are
deterministic because the stage is fixed: the same plan always produces the
same frames, and there is no browser-side code validation step.

`animation/kit/pose_check.js <work/index.html>` answers the question a still
frame cannot: is the pose the action built still there at the end of the beat?
It reads the timeline, works out which tween owns each property (the last one
that starts before the sample, so a later action overrides an earlier one), and
expects a returning gesture — a yoyo tween with an even number of cycles, like
`nod` or `shake` — to be back at its start value rather than at its peak. It
steps forward frame by frame instead of seeking, because a jump leaves values
from tweens that already finished.

Rig rules worth knowing before touching `scene2d.html`:

- Every animated node sits inside a static transform wrapper. GSAP overwrites
  a node's `transform` attribute, so translate/scale must live on the wrapper
  and only rotation/opacity on the `.joint` child.
- Never scale the actor root: GSAP resolves percentage transform origins from
  the bounding box, which drops a scaled figure below the ground line. The
  rig has a dedicated `scale(s)` wrapper inside the translating root.
- Rotation is clockwise and limbs start pointing down, so a positive angle
  swings a limb to the left. Mirroring the whole rig flips the outward rest
  angles into crossing limbs — `turn` rotates the head and torso instead.
- A door opens by shrinking its panel (`scaleX: 0.14`) around the hinge; a 2D
  swing rotation reads as the door flying out of frame.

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


## Unified explainer profiles

The canonical style and renderer specification is
skills/shorts-explainer-suite/SKILL.md. It combines Map 3D, Fern-inspired Noir
3D and the existing drawn Remotion explainer under one timeline, caption and
audio pipeline.

EXPLAIN_MODE accepts drawn, auto, map3d and noir3d. The production workflow now
uses auto. The deterministic classifier keeps abstract/personal-development
topics drawn, geographic stories map-based, and investigations noir-styled.
Geographic investigations use Map 3D with a noir treatment.

ThreeExplainer.tsx contains deterministic, frame-driven Three.js scenes:
- Map 3D: procedural raised relief, coast ring, route, markers, aircraft and
  atmospheric cloud drift. Terrain is illustrative unless source data supplies
  verified geospatial locations; never imply the generated island is a real
  map.
- Noir 3D: atmospheric evidence-room diorama, server racks, faceless figures,
  dossier props, investigative path and restrained red/blue lighting.

Both renderers consume the existing timeline and keep the podcast voice,
captions and speaker PiP. The FFmpeg baseline intentionally falls back to its
diagram artwork for 3D scene types; the Remotion render is the full 3D output.

Run Python unit tests with:
python3 -m unittest discover -s tests -p 'test_*.py' -v

The e2e workflow renders both 3D smoke scenes and processes the Alex Hormozi
fixture in automatic mode. Inspect the returned MP4 and contact sheets before
calling a visual profile production-ready.

## Animation-skill renderer (branch `idea`)

`animation/` vendors a curated subset of
[artemnovitckii/claude-animation-skills](https://github.com/artemnovitckii/claude-animation-skills)
(MIT; see `animation/NOTICE.md`). It renders explainer scenes as 1080x1920 mp4s
with HyperFrames (headless Chrome) using the pipeline's own NVIDIA NIM plan, so
the same transcript-grounded scenes can get a richer art direction than the
hand-rolled Three.js/drawn diagrams.

`scripts/anim_skills.py` adapts the plan to each skill's spec:

| plan scene (`type`) | default skill | why |
|---|---|---|
| `map3d` with `minutes`+`distance` | `map-route` | 3D route/journey (heavy) |
| `map3d` without route facts | `kurzgesagt` | fast concept fallback |
| `noir3d` | `minimalistic-graphics` | fast B/W, investigative mood |
| `model` | `kurzgesagt` | flat-vector concept scene |
| `flow` / `tree` | `minimalistic-graphics` | ordered steps |
| `fill` / `bars` with values | `graph` | grounded number + line |

Nothing is invented: a value-based skill (`graph`, `map-route`) is only chosen
when the plan actually carries the numbers; otherwise the scene falls back to a
text-only style. Defaults that would assert a fact (vox `region`/`label`, the
`fill` placeholder) are always overridden.

Two inputs, both from existing infra:

```bash
# From the NVIDIA NIM plan (explain.json) — the LM output, no media needed
python3 scripts/anim_skills.py --explain explain.json --out-dir anim_scenes
# From the assembled Remotion timeline (graphic_takeover segments)
python3 scripts/build_anim_smoke_timeline.py --out anim-smoke-timeline.json
python3 scripts/anim_skills.py --timeline anim-smoke-timeline.json \
    --out-dir anim_scenes --assemble anim_preview.mp4 --total 22.4 --dry-run
```

Prerequisites (CI installs them): `ffmpeg`, Node 18+, and `bash animation/kit/setup.sh`
(playwright + three.js, a Chromium build, GSAP, HyperFrames). Point HyperFrames
at the browser with `HYPERFRAMES_BROWSER_PATH`; it has no usable default here.

Fast 2D styles (`kurzgesagt`, `graph`, `minimalistic-graphics`) render in ~10 s.
The 3D styles are heavy: `map-route` ~3 min, and `vox` can exceed several
minutes (it draws a full world map). For that reason the defaults pick fast
styles and the heavy 3D ones are opt-in via env overrides:

```bash
ANIM_MAP_SKILL=map-route ANIM_NOIR_SKILL=vox \
    python3 scripts/anim_skills.py --timeline ... --out-dir ...
```

CI: `.github/workflows/animation-skills.yml`. On push/PR to `idea` it runs the
unit tests, renders every scene in the deterministic smoke timeline with the
fast styles, assembles `anim_preview.mp4`, then runs the NIM planner over
`tests/fixtures/anim_nim_words.json` and maps `explain.json` to skills (falls
back deterministically when `NVIDIA_API_KEY` is absent, e.g. fork PRs). The
`heavy-3d` job is manual (`workflow_dispatch`) and best-effort.

`scripts/anim_skills.py` is covered by `tests/test_anim_skills.py` (mapping,
grounding, loaders, dry-run) — no browser needed for the unit gate.

### Full-episode animation

`scripts/animate_episode.py` animates the *whole* runtime instead of sparse
cutaways. It tiles the episode into contiguous scenes (no gaps or overlaps),
renders each with a vendored skill, stitches them to the audio length, burns the
word-synced captions and muxes the narration:

```bash
# Real episode: transcribe then animate (audio drives the length)
python3 scripts/transcribe.py audio.wav captions.srt     # -> captions.words.json
python3 scripts/animate_episode.py \
    --words captions.words.json --audio audio.wav --out episode.mp4
```

- Scene text comes from the transcript, so nothing is invented. Fast 2D styles
  are the default (`--filler-skill minimalistic-graphics`; heavy 3D is opt-in
  with `--allow-3d`).
- `--scene-seconds` (default 4) sets the window; `--max-seconds` bounds the run
  (0 = full episode). `--explain explain.json` folds in NIM-named scenes where
  the plan overlaps a window; every other beat is a caption card.
- Captions are burned by `scripts/words_to_ass.py` (auto); pass
  `--captions none` or an existing `.ass` to override. The on-clip headline is a
  short fragment — the full word-synced subtitles are burned on top.
- This is "the episode as a continuous animation with its own voice and
  subtitles", not a bespoke illustration per sentence: variety comes from
  rotating the skill templates. A whole 10-minute episode at 4 s/scene is
  ~150 clips; budget roughly 10 s per 2D clip.
- Caveat: the templates are topical (`kurzgesagt` = solar system, `vox` = world
  map, `map-route` = a journey). As generic filler for arbitrary content they
  look out of place (e.g. planets under a guitar talk). `minimalistic-graphics`
  is the neutral one — prefer `--filler-skill minimalistic-graphics` and keep
  NIM scenes limited to beats where their subject actually fits.

CI: `.github/workflows/animate-episode.yml` (`workflow_dispatch`). With no
`source_url` it animates a 20 s excerpt from the words fixture with a synthetic
track (fast, deterministic). Provide `source_url` plus `max_seconds` to download,
transcribe (faster-whisper) and animate a real clip; when `NVIDIA_API_KEY` is set
it also runs the NIM planner and passes its scenes through. Uploads
`animated-episode` (mp4 + plan + captions + contact sheets).

`tests/test_animate_episode.py` covers contiguity/coverage, NIM-span usage,
bounded runs and caption generation.

### Animated shorts generated from the pick

For a *short* (not the full episode) the animation is authored per beat instead
of picked from the skill templates. It runs **after** the short picker:

```bash
python3 scripts/pick_moment.py words.full.json 45 pick.json   # the short picker
python3 scripts/animate_short.py --pick pick.json --words words.full.json \
    --audio source.mp4 --out short.mp4
```

`scripts/animate_short.py` windows the transcript to the picked clip and splits
it into ~4.5 s beats. `scripts/gen_scene_code.py` asks NVIDIA NIM for a
**self-contained Three.js scene per beat** — a short key-phrase headline plus a
semantic 3D hero that moves; there is no template and no fixed vocabulary.
`animation/scratch/build_code.py` renders each scene, then the beats are
stitched to the clip, the word-synced captions are burned and the narration is
muxed — same `assemble`/`words_to_ass`/mux path as above.

Model code is not trusted blindly:

- each beat is planned first (`plan_shot`, which also rejects a repeated mechanism unless the previous AFTER is carried
  forward): CLAIM, HERO, MECHANISM, BEFORE/AFTER and three steps, composed vertically for 9:16. The hero and mechanism
  must be concrete things the beat names (a doorway, a room, a group) rather than invented forces. The code prompt gets
  the plan and the header `// CLAIM/MECHANISM/CHANGE`. Labels are a last resort: at most one, only a word that appears
  verbatim in the beat, because labels like "certainty bar" made shots harder to read, not easier;
- lint no longer counts meshes; the runtime validator requires at least three real meshes in the fitted subject;
- the runtime validator reads the rendered pixels at 35%, 60% and 85% of the beat and rejects a shot whose centre is as
  dark as the border (no bright hero on the deep-blue ground), which is how black doors and unlit phone screens were
  slipping through; the repair message names the rule;
- the runtime validator samples 19 timeline positions and rejects a shot whose meshes barely move (max world-matrix
  delta < 0.15), so camera-only moves, fades or headline swaps cannot pass as an explanation. The prompt asks for one
  action in three acts (hold BEFORE, transform through the middle, hold AFTER), since an instant jump reads as a glitch;
- static lint rejects network calls, DOM globals, eval/timers, external URLs,
  scenes without a headline, and concrete subjects (truck,
  tornado, plane, ship, fire, flood) that the code never depicts. People are
  deliberately not linted: abstract beats ("what causes doubt?") are often best
  told with a metaphor and the alias whitelist rejected good scenes;
- `normalize_three_code` repairs common idioms before lint: bare class names
  become `THREE.*`, scalar `scale` props become `x/y/z` on the Vector3, and a
  timeline position passed as the second argument moves after the vars object;
- `node --check` rejects syntax errors before render;
- `animation/scratch/code_scene.html` is a sandboxed shell: CSP with
  `connect-src 'none'` and no external assets, exposing `gsap`, `tl`, `stage`,
  `svg`, `headline`, `label`, `clamp`, `dur`, `W`, `H`, `THREE`, `fitCamera`, `popIn`,
  `rand`. `fitCamera` searches azimuths, fills 46% of the 1080x1920 height (42%
  is the validator floor), caps width at 1.85 (about 92% of frame width), allows a deliberate side crop for
  wide heroes, and pans the target so the hero is centred above the burned
  captions (centre y ~0.10 NDC). The shell also converts scalar `scale` tweens
  to Vector3 tweens and accepts a numeric timeline position as the second
  argument;
- a beat that cannot be generated after five attempts aborts the step with the
  rejected code and Chromium errors. There is no spec fallback: the workflow
  asserts `planner == "code"` and that every beat has `code`, so a green run
  always means four code-authored 3D scenes.

- Nothing is invented: the prompts and headlines only use words from the beat.
- Keep headlines above y=360 and the hero above the caption band: captions are
  burned across y ~1250-1440.
- ~4.5 s per scene; a 18 s short is ~4 beats.

CI: `.github/workflows/animate-short.yml` (dispatch + push on these files to
`idea` or `main`). It runs the unit gate, downloads the source video (dispatch
input `source_url`, default is the Hormozi test video), transcribes with
faster-whisper, runs `pick_moment.py`, then `animate_short.py` with NIM, and
uploads `animated-short` (mp4 + pick + plan + scenes + captions). A real source
video is mandatory; the synthetic fixture is only used by unit tests.

`tests/test_animate_short.py` covers beat bounds/coverage, schema validation,
grounding (no invented words/numbers), the code-scene lint/syntax guards, the
normalizer repairs, wide-subject portrait framing and a dry run of the full
orchestrator.
