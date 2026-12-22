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
GRAPHICS=1 EXPLAIN=1 bash make_short.sh
```

`scripts/transcribe.py in.wav out.srt` writes `out.words.json` next to the srt.
`WHISPER_MODEL`, `WHISPER_BEAM`, `WHISPER_LANGUAGE` are the knobs. Timing on a
4-core box: tiny/5 ≈ 20× realtime, tiny/1 ≈ 33×, base/1 ≈ 13×.

`GRAPHICS_TITLE` puts the hook on screen for the first seconds and keeps every
other graphic out of that band; number cards go to the lower third, which is
the part of a talking-head crop that is never a face. `HEADLINE=auto` (the
default) moves the hook above the head when the band would cover it, and down
to the lower third when the crop leaves no room above; the face band comes from
`auto_shots.py`, which writes `<AUTO_SHOTS_OUT>.faces.json`. `PICK_SLACK` is
how far past the target the picker may run to end on a finished sentence.

`scripts/caption_text.py` is the single source of truth for caption and
overlay copy: it repairs split clock times ("9" ".30" "p.m." -> "9:30 p.m."),
groups words into phrases that stay on screen together, picks the one keyword
that goes yellow, and picks the money line for the punch-in. Both
`words_to_ass.py` and `graphics_plan.py` import it, so a card cannot read
differently from the caption under it.

`graphics_plan.py` proofreads every card against the transcript and rewrites
one that carries a word nobody said, using the words actually spoken over
that card, then logs `graphics: [transcript fallback] <old> -> <new>`. The
build never stops for a paraphrase. `pick_moment.py` falls back the same way
when its model is unavailable, so a rules pick still ships a hook.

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
- Explainer takeovers are opaque and composited after the captions are burnt,
  so anything that has to survive a takeover is applied in that second pass.
- The music bed and the whooshes are mixed in a third pass *after* the
  explainer, so `MUSIC`/`SFX` cannot disturb the voice pass or the captions.
  `MUSIC=off SFX=off` runs no pass at all.
- `amix duration=first` takes its length from the first input, and an `asplit`
  with an unconnected output truncates the whole render (0.5s of whoosh out of
  an 18s short). Split the whoosh once, outside the per-span loop.
- `set -u` is on: an array that is only filled inside a conditional
  (`SFX_SPANS`) has to be initialised at the top.
