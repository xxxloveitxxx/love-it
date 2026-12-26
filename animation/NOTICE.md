# Vendored animation skills — attribution

The contents of this directory (`kit/` and `skills/`) are vendored from
[artemnovitckii/claude-animation-skills](https://github.com/artemnovitckii/claude-animation-skills),
MIT licensed (see `LICENSE`), so the podcast pipeline can render explainer
scenes with the same art direction without a network dependency in CI.

What is vendored (curated subset):

- `kit/` — the shared renderer (`anim.py`), fonts (SIL OFL 1.1), `package.json`
  (three.js + Playwright), `setup.sh` and `words.py`.
- `skills/map-route` — 3D city route (used for geographic `map3d` scenes).
- `skills/vox` — paper-collage map explainer (used for `noir3d` / investigative
  and geographic scenes without a route).
- `skills/kurzgesagt` — flat-vector concept scene (used for `model` / concept
  scenes and as the universal text-only fallback).
- `skills/graph` — line graph + counting number (used for grounded numeric scenes).
- `skills/minimalistic-graphics` — step art (used for `flow` / `tree` scenes).

Deliberately not vendored: the large game-style packs and the two voice engines
(`stick-figure`, `zach-3d-films`), which pull ~1 GB of models and are not needed
for explainer cutaways. The `docs/*.gif` demo reel is also excluded.

`scripts/anim_skills.py` is original to this repository: it adapts the pipeline's
NVIDIA NIM explainer plan to these skills' specs. The upstream skills are
unchanged; they are invoked through their own `build.py`.

Upstream credits (from its README): renders with HyperFrames by HeyGen; draws
with three.js; animates with GSAP; runs headless Chrome via Playwright. Fonts
are Inter, Inter Tight, Poppins, JetBrains Mono, Montserrat, Pixelify Sans,
Newsreader and Archivo Black, all under the SIL Open Font License 1.1.

## StickFigure Animation Engine

`kit/vendor/stickfigure-engine.iife.js` is a browser-compatible adaptation of the bundled JavaScript from [GmasterPo/StickFigure-Animation-Engine](https://github.com/GmasterPo/StickFigure-Animation-Engine), version 1.0.0, upstream commit `b8833fbe17aa5542daae141b88b3337a0bc4fa00`. The bundle implementation is unchanged; only its final ESM export list is attached to `window.StickFigureEngine` so the existing offline `file://` renderer can load it. The upstream MIT license is included at `kit/vendor/STICKFIGURE-ENGINE-LICENSE`.

The integration uses the upstream `Skeleton` forward-kinematics model and `SVGRenderer`; character proportions and rendering colors are configured locally by the adapter. The global leg-physics layer remains responsible for foot targets and load transfer.
