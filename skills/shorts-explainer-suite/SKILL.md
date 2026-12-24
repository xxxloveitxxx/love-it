---
name: shorts-explainer-suite
description: "Unified multi-style explainer production system for podcast Shorts and investigative mini-documentaries: transcript-grounded drawn diagrams, cinematic 3D map explainers, and Fern-inspired 3D noir dioramas, sharing one deterministic timeline, caption, audio, render and QA pipeline."
---

# Shorts Explainer Suite

## Purpose

Use one editorial and timing pipeline with multiple visual treatments. Do not maintain separate transcription, caption, audio-mastering, or delivery systems for each style.

The suite has three renderer profiles, with multiple content-specific 3D scene families:

1. **Drawn** — gauges, flowcharts, timelines and stat visuals for compact explanations.
2. **3D spatial / concept** — the `map3d` Remotion path. Geographic stories use maps and routes; skill-learning and abstract ideas use subject-specific 3D sets (for example, a guitar/fretboard for instrument learning or a tangled structure that separates into manageable steps for complex-task explanations). Do not reuse a generic island/map scene for non-geographic concepts.
3. **Noir 3D** — investigative-documentary scenes: dark tactical maps, architectural dioramas, faceless figures, evidence props and restrained dossier graphics.

All profiles share the same Python-authored timeline, original podcast audio, captions, PiP and final encode path. Select a 3D scene only when its objects and actions make the spoken claim easier to understand.

## 1. Mode selection

`EXPLAIN_MODE` accepts:

- `drawn` — force the existing diagram renderer.
- `auto` — choose a profile from the title and transcript. Geographic stories use maps; investigative stories use Noir 3D; skill-learning and selected conceptual explanations use a content-specific 3D set; compact charts and diagrams stay Drawn.
- `map3d` — force the geographic / mixed-media map renderer.
- `noir3d` — force the investigative / noir renderer.

Default: `drawn`, to preserve current output.

### Automatic routing rules

- Choose **Map 3D** when the story depends on geography, physical distance, territory, routes, ports, airports, coastlines, borders, terrain, infrastructure or the spatial relationship between places.
- Choose **Noir 3D** when the story is primarily an investigation: fraud, espionage, covert operations, cyber incidents, corruption, surveillance, leaks, hidden systems or evidence reveals.
- When both signals are strong, choose **Map 3D with a noir treatment**. The map carries spatial facts; noir lighting, dossier graphics and suspense pacing carry the investigative mood.
- Choose **3D concept scenes** when a concrete subject or spatial metaphor improves comprehension: learning an instrument, mastering a physical skill, turning a complex structure into smaller steps, or visualizing a process as objects changing state. Select a different archetype for each idea; never place an unrelated island, aircraft or route behind new captions.
- Choose **Drawn** for compact numeric comparisons, precise charts, or explanations where a 2D diagram communicates more clearly than a 3D set.
- Never select a 3D profile only because the topic sounds dramatic. The chosen visuals must clarify the spoken claim.

The mode classifier is a deterministic suggestion, not a fact checker. Editors can override `auto` with a deliberate mode after reviewing the transcript.

## 2. Shared production contract

The Python pipeline remains the editorial brain. It owns source selection, transcription, silence trimming, caption grouping, word timing, semantic claims, scene timing, and the timeline JSON. A visual renderer must not independently re-transcribe, re-time, or rewrite spoken claims.

Shared stages:

1. Resolve source and select the clip.
2. Transcribe the selected window and preserve word-level timestamps.
3. Apply one edit decision list for silence/filler trimming. Remap every word, caption, scene and SFX cue through the same EDL.
4. Build a deterministic beat sheet from transcript evidence. In multimodal mode, also sample up to four source frames for visual context. Every model label must be transcript-grounded; each relationship and action must carry a transcript evidence phrase; every number must be spoken or explicitly supplied source material.
5. Select a visual profile (`drawn`, `map3d`, `noir3d`, or `map3d` with noir treatment).
6. Render scenes against the same timeline.
7. Apply shared captions, original voice audio or explicitly requested generated narration, music/SFX mixing and final mux.
8. Inspect rendered frames and audio; fix defects before delivery.

### Audio and narration rules

- For podcast clips, preserve the speaker's original audio. Do not replace it with TTS just because a reference skill uses `edge-tts`.
- For a newly authored documentary without source narration, TTS is an optional voice-generation path. When used, retain `WordBoundary` timestamps and map every beat to those word times.
- Keep voice intelligible and foregrounded. The reference target is approximately −14 LUFS integrated, LRA ≤4 LU and true peak ≤−1 dBTP; measure the actual result instead of assuming the values.
- Sound effects are motivated by a story event, not every cut. Use sparse impacts, room tone, telemetry, page/prop foley, and restrained low-frequency accents. Duck music under narration.

### Timeline and renderer contract

A renderer consumes one deterministic scene manifest containing:

- canvas size, fps and final duration;
- scene start/end and type;
- scene-specific data and asset paths;
- camera keyframes / easing;
- subtitle-safe rectangles;
- clip/voice offsets;
- visual profile and treatment;
- optional SFX/music event cues.

All animation must be seek-safe: rendering frame `t` must not depend on which frame was rendered before it. Seed procedural variation; preload assets; clear/fill the frame every render; avoid wall-clock values and unseeded randomness. Verify forward and reverse seeking.

The existing `timeline.json` remains the shared handoff. The Three.js renderer should produce scene clips or frame sequences that Remotion/FFmpeg can compose; it must not fork the caption or audio logic. Prefer rendered scene clips as inputs to the existing final compositor during the first integration, rather than replacing the working pipeline at once.

## 3. Drawn profile — current production renderer

Use for abstract or compact explanations:

- gauges, batteries, tanks and counters for quantities or accumulation;
- flowcharts for ordered changes or cause/effect;
- trees for branching consequences;
- bars for comparisons only when the transcript explicitly supplies values.

Keep the current transcript-grounding and timing rules. Keep captions last in the layer stack and readable over the whole frame. Preserve the existing FFmpeg/Remotion duration-parity check and the face-aware PiP behavior.

## 4. 3D concept scene families — non-geographic explanations

The `map3d` Remotion path may render a content-specific concept scene instead of a map. Choose by the sanitized scene title, semantic type and spoken beat labels. Each scene must use a subject-specific model and a visible state change tied to the word timings.

- **Skill / instrument acquisition:** show the actual instrument or tool. For guitar learning, build a readable guitar body, neck, fretboard, strings and frets; animate a fretting hand and a practice-progress arc. The spoken timeframe may be shown as a count, but do not invent a practice schedule or claim that the process is completed.
- **Complexity becoming manageable:** begin with a dense, tangled or intimidating structure. As the speaker reaches the “more attainable” or equivalent beat, separate it into smaller physical modules or ascending steps and reveal the end goal. The metaphor should explain the change, not merely decorate the screen.
- **Potential versus inaction:** contrast a large, energized core trapped behind a stationary barrier with a smaller mechanism that is visibly moving. Reveal the comparison on the spoken “inaction” and “incompetence” beats; do not invent numerical ratios.
- **Ordered process:** use distinct platforms, components or mechanisms that appear in spoken order. A new beat should change the model state, camera emphasis or object arrangement.
- **Other topics:** add a dedicated archetype when the subject is recognizable. If the planner cannot identify a meaningful subject-specific visual, fall back to Drawn rather than guessing with an unrelated map.

The content-specific scene is still transcript-grounded: labels and numbers come from the spoken words, while the 3D object is a visual metaphor rather than a new factual assertion.

## 4.1 Multimodal subject-specific 3D blueprints

When `EXPLAIN_MODE=auto` and `NVIDIA_API_KEY` (or `EXPLAIN_LLM_KEY`) is configured, `scripts/explain_plan.py` sends the word-timed transcript to NVIDIA NIM and can optionally include sampled frames from the selected source clip.

- `EXPLAIN_LLM_BASE_URL` defaults to `https://integrate.api.nvidia.com/v1`; `EXPLAIN_LLM_MODEL` defaults to `nvidia/nemotron-3.5-super-vl-120b-a12b`. This Nemotron 3.5 Super VL NIM model accepts text, image, and sampled video-frame inputs and supports structured output.
- `EXPLAIN_FRAMES` controls source-frame sampling (0–4; default 3). Set 0 for transcript-only inference; this is the current integration-test mode while hosted image requests are unreliable.
- `EXPLAIN_VIDEO` and `EXPLAIN_VIDEO_START` are supplied by `make_short.sh`; frame timestamps follow the same selected clip timebase as word timing.
- The model can return a `model` scene containing 2–4 objects, bounded custom parts, connections, actions and word-timed steps. Built-in object families include people, phones, laptops, books, vehicles, houses, plants, cells, molecules, atoms, clocks, coins, rockets, instruments and simple primitives.
- The validator checks object labels against spoken words, rejects unsupported object IDs and action types, requires every relation/action to include an evidence phrase whose meaningful words occur in the transcript, and drops scenes without a valid connection or state change.
- A validated model scene can promote an otherwise unclassified topic to the 3D renderer. Geographic/noir profile selection remains available; an explicit `EXPLAIN_MODE` override still wins.

The GitHub Actions pipeline passes the existing `secrets.NVIDIA_API_KEY` secret into `EXPLAIN_LLM_KEY`; the integration workflow fails if that secret is missing or the NIM request does not return a valid response. Without a compatible LLM key, the existing deterministic fallback remains active. It is useful for known patterns and regression safety, but it does **not** promise custom object-level explanations for arbitrary subjects. Do not describe the pipeline as universal: unfamiliar ideas can still be rejected or rendered as a simpler diagram when the model cannot ground a clear visual.

## 5. Map 3D profile — geography and spatial explanations

Use three complementary scene families:

### A. Satellite / relief map

- Use a real, correctly located satellite or terrain plate. Do not invent coastlines, borders, roads, runways or geographic relationships.
- Build a high-resolution relief surface with restrained displacement, natural satellite color, subtle bathymetry, soft atmospheric clouds and a vignette.
- Use glowing markers, routes, boundary fills and callout lines only where they correspond to verified places or data.
- Keep maps deep-focus. Do not add ink outlines to the 3D terrain.

### B. Tabletop blueprint map

- Place a raised map slab on a cobalt blueprint desk with a warm-white edge, restrained grid lines and a soft contact shadow.
- Use camera tilt and shallow perspective to make the map feel physical.
- Use color fills, routes, distances and location labels sparingly. Every label must be legible and grounded.

### C. 3D rooms and hero-prop set-pieces

- Use cutaway offices, ports, airport interiors or other environments only when the story calls for them.
- Build one dominant prop per beat: aircraft, vehicle, passport, clock, schedule board, cargo container, token pile or magnifying glass.
- Give props physical contact shadows, bevels, restrained PBR materials and motivated interaction. Shallow depth of field is for hero props, not map surfaces.
- For aircraft and vehicles, align them with real surfaces (for example, a measured runway); do not float them over generic terrain.

### Mixed-media layer order

1. map / environment plate;
2. geographic overlays, routes and data lines;
3. 2D figures, photo cutouts or die-cut stickers with contact shadows;
4. one hero text group or prop label;
5. captions;
6. light atmosphere, bloom and grain.

Use white captions, one marker color per film, lime for money/value when needed, and red for danger/stamps. Keep the screen to one hero text group per beat plus captions. Remove decorative UI, repeated pills and micro-copy unless the information is essential.

## 6. Noir 3D profile — investigative documentaries

Use when the story is an investigation rather than a geography lesson:

- Build uncluttered architectural dioramas: offices, server rooms, ports, city blocks, warehouses or covert facilities.
- Use minimalist/faceless 3D figures with clear silhouettes, restrained gestures and matte clay/cloth materials. Avoid detailed character animation unless it advances the story.
- Use dark tactical maps, satellite flyovers, route arcs, target rings and evidence/document callouts when supported by the story.
- Use midnight-blue/slate shadows against warm amber, sodium-vapor or restrained crimson practical lights. Add subtle fog, rain/dust, selective bloom, shallow DOF on props, film grain and vignette. Keep shadow detail; never crush the image into unreadable black.
- Use minimal dossier labels such as `LOCATION // DATE // FILE`. HUD elements must communicate a clue, time, place or evidence state; no decorative dashboard clutter.
- Camera language is deliberate: slow creeping push-ins, overhead surveillance views, crane pull-backs, map-to-street match cuts and controlled reveal moves.
- Pace the piece as a sequence of evidence reveals and escalating consequences. Use chapter structure for longer documentaries and a concise hook / reveal / synthesis for Shorts.

## 7. Combined Map + Noir treatment

When an investigative story depends on geography (shipping routes, borders, supply chains, strategic islands, infrastructure, conflict corridors), use Map 3D as the scene family and apply Noir 3D lighting, sound and dossier typography. Do not build two separate scenes when one tactical map with restrained noir treatment explains the beat.

## 8. Format and caption policies

- Default social short: 9:16, 1080×1920, 30 fps CFR.
- Landscape documentary: 16:9, 1920×1080. Square is allowed only when requested.
- Keep the user's target runtime. The source references include compact 38–42s explainers, longer 60–86s map stories and 90–120s investigative mini-documentaries; these are examples, not mandatory durations.
- Drawn profile may retain the current pop-caption treatment (white text with one active yellow keyword).
- Map 3D profile defaults to clean all-white captions at lower center, 1–2 lines, with strong outline/shadow and prop-safe placement.
- Noir 3D profile defaults to restrained documentary subtitles, consistent size and safe-zone placement. Do not color individual subtitle words unless the selected project style explicitly requests it.
- Captions are always the topmost readable layer and must not cover the key map/prop evidence.

## 9. Camera, motion and transition rules

- Every beat needs a motivated visual change: camera drift, route reveal, object action, layout change, lighting/grade shift or information reveal. Do not leave a static hero scene unchanged for long stretches.
- Favor eased pushes, lateral drift, controlled orbits and measured crane moves. No arbitrary shake, whip-pan or crash zoom.
- Use a soft-focus cut mask only when it improves continuity. No blanket whoosh on every edit.
- Keep map plates deep-focus; use DOF on hero props / close-up dioramas only.
- Use consistent camera coordinate conventions and store all keyframes in the deterministic scene manifest.

## 10. QA gates — required before calling a renderer production-ready

### Visual

- Capture exact-resolution frames at every scene boundary, at the start/middle/end of each beat, and around every reveal or transition.
- Build a contact sheet and inspect full-resolution crops of the most important map, character and prop shots.
- No black/dead frames, clipped text, cropped faces, floating props, incorrect geography, subtitle collisions, unfilled rotated-map corners or stale pixels.
- Verify readable highlights and shadow detail; the noir look must still be legible on a phone.
- Check 3D camera framing and the whole shot, not just the first frame.

### Technical

- `vite build` succeeds; no console or WebGL errors.
- Forward and reverse seeking at multiple timestamps produces the same visual state.
- Rendered frame count, fps, resolution and duration match the timeline.
- WebGL scenes are composited to a standard MP4/frame sequence before final delivery; do not depend on the viewer's machine having a GPU.
- Final MP4 is H.264/yuv420p + AAC with `+faststart`; verify with `ffprobe`.

### Audio

- Measure integrated loudness, LRA and true peak after the final AAC encode.
- Check that narration is clear, SFX do not mask words, no clicks or abrupt audio tails occur, and scene events line up with spoken words.

### Regression protection

- Keep a drawn-mode fixture in CI while developing the 3D renderers.
- Compare output duration against the existing FFmpeg baseline (≤250 ms tolerance where frame rounding permits).
- Test the mode router independently from the renderers.
- Do not mark `map3d` or `noir3d` production-ready until each has a successful CI render artifact and inspected contact sheet.

## 11. Implementation status and next improvements

The integrated implementation is in `remotion/src/components/ThreeExplainer.tsx` and `remotion/src/components/ConceptThreeScenes.ts`.
It renders geographic maps, subject-specific concept scenes, and Noir 3D scenes directly from the shared Remotion timeline.
The existing Python pipeline owns word timing, scene spans and semantic content;
the Three.js layer only renders the 3D scene at a requested frame.

Completed integration:
1. Unified style spec and deterministic mode router.
2. Three.js dependency, map/noir renderers, frame-driven concept scenes, and a model-authored object-graph renderer for multimodal subject-specific 3D blueprints.
3. Planner converts sanitized scene spans—including evidenced model-authored object graphs—to `map3d` / `noir3d` timeline segments.
4. Remotion composes the 3D scenes with existing podcast voice, captions, speaker PiP and final mux.
5. CI tests both 3D renderer smoke scenes and the supplied Alex Hormozi skill-building sample in auto mode, including assertions for separate guitar and complex-task scene plans.

Next improvements after the end-to-end render passes:
1. Expand the built-in object library and introduce reusable rigged assets for subjects too detailed for primitive assembly.
2. Replace the illustrative procedural island with verified satellite/terrain assets and explicit geographic coordinates for map stories.
2. Add a reusable tabletop map-sheet mode and realistic hero-prop assets.
3. Add data-driven Noir scene templates for specific investigations, ports, server rooms, offices and evidence walls.
4. Add visual-regression thresholds, console/WebGL log capture, and seek-order tests at the final encoded MP4 stage.

## 12. Do not

- Do not replace the existing drawn renderer before the 3D engines are proven.
- Do not split transcription, captions, silence trimming, audio mixing or delivery into separate pipelines.
- Do not use generated TTS over an existing speaker recording without an explicit request.
- Do not invent geographic detail, numeric claims, evidence, dates or locations.
- Do not add 3D complexity where a simple drawn diagram is clearer.
- Do not make the map/room/hero prop look like a cartoon with ink outlines; reserve outlines for 2D cutouts/stickers.
- Do not sacrifice mobile readability for atmospheric darkness or excessive HUD detail.
- Do not call a render verified until its MP4 and representative frames have actually been inspected.

## Sources combined

- `3d-map-explainer` — mixed-media relief maps, tabletop map plates, stickers, 3D props, camera grammar, and visual/audio QA.
- `fern_3d_documentary` — investigative story structure, noir dioramas, faceless 3D figures, tactical maps, dossier HUDs, and cinematic lighting.
- Existing `openshorts` pipeline — transcript-grounded planning, trim-aware timestamps, Remotion composition, captions, original voice preservation, FFmpeg/Remotion parity and CI QA.