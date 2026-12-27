import argparse
import json
import re
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "animation" / "scratch"))
import gen_scene_specs as gen  # noqa: E402
import gen_scene_2d  # noqa: E402
import gen_scene_code as gen_code  # noqa: E402
import animate_short as short  # noqa: E402
import build_code  # noqa: E402
import visual_qa  # noqa: E402

WORDS = json.loads((ROOT / "tests" / "fixtures" / "anim_nim_words.json").read_text())


def spec_text(spec):
    out = []
    for e in spec["elements"]:
        if e.get("type") == "text":
            t = e.get("text")
            out.extend(t if isinstance(t, list) else [t])
    return " ".join(out)


class BeatTests(unittest.TestCase):
    def test_beats_tile_the_window_without_gaps(self):
        beats = gen.split_beats(WORDS, 0.0, 20.0, max_beat=4.5)
        self.assertEqual(beats[0]["start"], 0.0)
        for a, b in zip(beats, beats[1:]):
            self.assertEqual(a["end"], b["start"])
        self.assertAlmostEqual(beats[-1]["end"], 20.0, places=2)

    def test_beats_respect_max_length(self):
        for b in gen.split_beats(WORDS, 0.0, 25.0, max_beat=4.5):
            self.assertLessEqual(b["end"] - b["start"], 4.5 + 1e-6)


    def test_short_tail_is_rebalanced_to_two_seconds(self):
        words = [
            {"w": "first", "s": 0.0, "e": 0.4},
            {"w": "middle", "s": 2.2, "e": 2.6},
            {"w": "last", "s": 4.7, "e": 5.0},
        ]
        beats = gen.split_beats(words, 0.0, 5.1, max_beat=4.5)
        self.assertEqual(len(beats), 2)
        self.assertAlmostEqual(beats[-1]["end"] - beats[-1]["start"], 2.0, places=2)
        self.assertEqual(beats[0]["end"], beats[1]["start"])
        for beat in beats:
            self.assertLessEqual(beat["end"] - beat["start"], 4.5 + 1e-6)


class SpecTests(unittest.TestCase):
    def test_fallback_spec_is_valid_and_grounded(self):
        text = "he learned how to play the guitar in twenty hours"
        spec = gen.fallback_spec(text, 4.0, 1)
        self.assertEqual(gen.validate(spec), [])
        shown = set(re.findall(r"[a-z0-9]+", spec_text(spec).lower()))
        source = set(re.findall(r"[a-z0-9]+", text.lower()))
        self.assertTrue(shown.issubset(source), shown - source)

    def test_fallback_does_not_invent_numbers(self):
        text = "the guitar took twenty hours"
        spec = gen.fallback_spec(text, 3.5, 0)
        digits = set(re.findall(r"\d+", spec_text(spec)))
        self.assertTrue(digits.issubset(set(re.findall(r"\d+", text))))

    def test_validate_rejects_bad_specs(self):
        self.assertTrue(gen.validate({"duration": 4, "bg": "#000", "accent": "#fff",
                                      "elements": [{"type": "spaceship"}]}))
        self.assertTrue(gen.validate({"duration": 4, "bg": "#000", "accent": "#fff",
                                      "elements": [{"type": "text", "text": "x" * 200}]}))
        self.assertTrue(gen.validate({"duration": 99, "bg": "#000", "accent": "#fff",
                                      "elements": [{"type": "text", "text": "hi"}]}))

    def test_generate_specs_one_valid_spec_per_beat(self):
        beats = gen.split_beats(WORDS, 0.0, 12.0, max_beat=4.5)
        specs, planner = gen.generate_specs(beats, use_llm=False)
        self.assertEqual(planner, "rules")
        self.assertEqual(len(specs), len(beats))
        for spec in specs:
            self.assertEqual(gen.validate(spec), [])

    def test_coerce_repairs_model_slips(self):
        spec = {"duration": 4, "bg": "#000", "accent": "#fff", "elements": [
            {"type": "text", "text": "a " * 60, "x": "540", "y": "700", "size": "72", "anim": "typewriter"},
            {"type": "rect", "x": "100", "y": "200", "w": "300", "h": "8", "color": "#fff", "anim": "wipe"},
        ]}
        fixed = gen._coerce(spec)
        self.assertEqual(gen.validate(fixed), [])
        self.assertIsInstance(fixed["elements"][0]["x"], float)
        self.assertEqual(fixed["elements"][0]["anim"], "fade")
        self.assertLessEqual(len(fixed["elements"][0]["text"]), 3)


class WindowTests(unittest.TestCase):
    def test_window_rebases_to_zero(self):
        win = short.window_words(WORDS, 5.0, 16.0)
        self.assertTrue(win)
        self.assertGreaterEqual(min(w["s"] for w in win), 0.0)
        self.assertLessEqual(max(w["e"] for w in win), 11.0 + 1e-6)


class DryRunTests(unittest.TestCase):
    def test_dry_run_writes_a_plan(self):
        with tempfile.TemporaryDirectory() as tmp:
            pick = Path(tmp) / "pick.json"
            pick.write_text(json.dumps({"start": 5.5, "end": 17.0, "duration": 11.5}))
            args = argparse.Namespace(pick=str(pick), words=str(ROOT / "tests/fixtures/anim_nim_words.json"),
                                      audio="", out=str(Path(tmp) / "out.mp4"), work_dir=str(Path(tmp) / "w"),
                                      beat_seconds=4.5, mode="code", no_llm=True, dry_run=True)
            self.assertEqual(short.run(args), 0)
            plan = json.loads((Path(tmp) / "w" / "short_plan.json").read_text())
        self.assertGreaterEqual(len(plan["beats"]), 1)
        self.assertEqual(plan["planner"], "rules")
        for beat in plan["beats"]:
            self.assertEqual(gen.validate(beat["spec"]), [])


class CodeSceneTests(unittest.TestCase):
    GOOD = (
        "const truckGroup = new THREE.Group();\n"
        "const truckBody = new THREE.Mesh(new THREE.BoxGeometry(2.4,4.6,1.1), "
        "new THREE.MeshStandardMaterial({color:0xffcc33}));\n"
        "const wheelA = new THREE.Mesh(new THREE.TorusGeometry(0.32,0.12,12,24), "
        "new THREE.MeshStandardMaterial({color:0x111111}));\n"
        "const wheelB = new THREE.Mesh(new THREE.TorusGeometry(0.32,0.12,12,24), "
        "new THREE.MeshStandardMaterial({color:0x111111}));\n"
        "const wheelC = new THREE.Mesh(new THREE.TorusGeometry(0.32,0.12,12,24), "
        "new THREE.MeshStandardMaterial({color:0x111111}));\n"
        "const wheelD = new THREE.Mesh(new THREE.TorusGeometry(0.32,0.12,12,24), "
        "new THREE.MeshStandardMaterial({color:0x111111}));\n"
        "wheelA.position.set(-0.8,-1.5,0.65); wheelB.position.set(0.8,-1.5,0.65);\n"
        "wheelC.position.set(-0.8,1.5,0.65); wheelD.position.set(0.8,1.5,0.65);\n"
        "truckGroup.add(truckBody,wheelA,wheelB,wheelC,wheelD); scene.add(truckGroup);\n"
        "fitCamera(truckGroup,1.2);\n"
        "headline(['A TRUCK'],{y:210,size:56});\n"
        "tl.to(truckGroup.rotation,{y:0.2,duration:dur,ease:'power2.inOut'})\n"
        "  .to(truckBody.position,{y:0.2,duration:0.5,yoyo:true,repeat:1})\n"
        "  .to(wheelA.rotation,{x:Math.PI*2,duration:dur,ease:'none'});\n"
    )

    def test_extract_code_from_fence(self):
        self.assertEqual(gen_code.extract_code("here\n```js\nconst a = 1;\n```\n").strip(), "const a = 1;")

    def test_lint_accepts_a_real_threejs_scene(self):
        self.assertEqual(gen_code.lint(self.GOOD), [])

    def test_lint_rejects_invalid_svg_roots(self):
        bad_parent = self.GOOD + " const broken = svg('circle',{},svg);"
        bad_root = self.GOOD + " const broken = svg('path',{},svgStage);"
        self.assertTrue(any("invalid SVG root/parent" in e for e in gen_code.lint(bad_parent)))
        self.assertTrue(any("invalid SVG root/parent" in e for e in gen_code.lint(bad_root)))

    def test_generated_threejs_scene_executes_in_chromium(self):
        self.assertIsNone(gen_code.runtime_error(self.GOOD, "#000000", 3.0))

    def test_runtime_validator_attaches_unparented_subject_group(self):
        orphaned = self.GOOD.replace(" scene.add(truckGroup);", "")
        self.assertIsNone(gen_code.runtime_error(orphaned, "#000000", 3.0))

    def test_syntax_validator_allows_local_runtime_name_declarations(self):
        code = "const dur = 4.5; const W = 1080; const H = 1920; const subject = new THREE.Group();"
        self.assertIsNone(gen_code.syntax_error(code))

    def test_runtime_validator_rejects_broken_generated_scene(self):
        broken = self.GOOD + " const invalid = svg('path',{},svgStage);"
        error = gen_code.runtime_error(broken, "#000000", 3.0)
        self.assertIsNotNone(error)
        self.assertNotIn("__FALLBACK", error or "")

    def test_runtime_validator_fits_a_wide_subject_to_portrait(self):
        wide = (
            "const subject = new THREE.Group();\n"
            "for (let i = 0; i < 6; i++) {\n"
            "  const mesh = new THREE.Mesh(new THREE.BoxGeometry(8.08, 0.66, 5.49), "
            "new THREE.MeshStandardMaterial({color:0xffffff}));\n"
            "  mesh.position.y = -2 + i * 0.66; subject.add(mesh);\n"
            "}\n"
            "scene.add(subject); fitCamera(subject, 1.12);\n"
            "tl.to(subject.rotation,{y:0.6,duration:dur*0.4});\n"
            "tl.to(subject.position,{y:0.4,duration:dur*0.3},dur*0.4);\n"
            "tl.to(subject.scale,{x:1.1,y:1.1,z:1.1,duration:dur*0.3},dur*0.7);\n"
        )
        self.assertIsNone(gen_code.runtime_error(wide, "#000000", 3.0))

    def test_runtime_validator_repairs_scalar_mesh_scale(self):
        repaired = self.GOOD + " tl.from(truckGroup,{scale:0,duration:0.5},0);"
        self.assertIsNone(gen_code.runtime_error(repaired, "#000000", 3.0))

    def test_lint_rejects_unrelated_or_unlabelled_physical_subjects(self):
        errors = gen_code.lint(self.GOOD, "A tornado lifts a semi-truck trailer")
        self.assertTrue(any("subject" in e for e in errors))

    def test_lint_accepts_subject_specific_threejs_scene(self):
        code = self.GOOD + "\n// tornado funnel and truck trailer are modelled as distinct meshes"
        self.assertEqual(gen_code.lint(code, "A tornado lifts a semi-truck trailer"), [])

    def test_lint_accepts_person_scene_synonyms(self):
        code = self.GOOD + """
        const athlete = new THREE.Group();
        const athleteHead = new THREE.Mesh(
            new THREE.SphereGeometry(0.25, 16, 12),
            new THREE.MeshStandardMaterial({color:0xd7b18b})
        );
        athlete.add(athleteHead);
        """
        self.assertEqual(gen_code.lint(code, "A person misses a workout"), [])

    def test_lint_accepts_an_abstract_person_beat_without_a_literal_figure(self):
        self.assertEqual(gen_code.lint(self.GOOD, "A person misses a workout"), [])

    def test_lint_rejects_3d_text_without_a_font_loader(self):
        fonted = self.GOOD + "\nconst font = new THREE.Font({});"
        errs = gen_code.lint(fonted)
        self.assertTrue(any("3D text is unavailable" in e for e in errs))

    def test_normalize_three_code_routes_gsap_tweens_to_the_timeline(self):
        fixed = gen_code.normalize_three_code("gsap.to(mesh.position,{y:1,duration:0.4});")
        self.assertIn("tl.to(mesh.position,{y:1,duration:0.4});", fixed)
        self.assertNotIn("gsap.to", fixed)

    def test_normalize_three_code_closes_a_chain_after_a_vars_object(self):
        broken = 'tl.to(a, {y: 1, duration: 0.4}\n  .to(b, {y: 2, duration: 0.4}, 3.2);'
        fixed = gen_code.normalize_three_code(broken)
        self.assertIn("})\n  .to(", fixed)
        self.assertIsNone(gen_code.syntax_error(fixed))

    def test_runtime_validator_measures_a_hero_hidden_at_scale_zero(self):
        hidden = (
            "const subject = new THREE.Group();\n"
            "for (let i = 0; i < 6; i++) {\n"
            "  const mesh = new THREE.Mesh(new THREE.BoxGeometry(3.2, 0.6, 2.1), "
            "new THREE.MeshStandardMaterial({color:0xf3c56b}));\n"
            "  mesh.position.y = -1.5 + i * 0.6; subject.add(mesh);\n"
            "}\n"
            "scene.add(subject); subject.scale.set(0,0,0); fitCamera(subject, 1.12);\n"
            "popIn(subject, 0);\n"
            "tl.to(subject.rotation,{y:0.5,duration:dur*0.4},0.2);\n"
            "tl.to(subject.position,{y:0.3,duration:dur*0.3},dur*0.6);\n"
        )
        self.assertIsNone(gen_code.runtime_error(hidden, "#000000", 3.0))

    def test_runtime_validator_frames_hidden_or_flat_pieces(self):
        hidden = (
            "const subject = new THREE.Group();\n"
            "for (let i = 0; i < 6; i++) {\n"
            "  const mesh = new THREE.Mesh(new THREE.BoxGeometry(3.2, 0.6, 2.1), "
            "new THREE.MeshStandardMaterial({color:0xf3c56b}));\n"
            "  mesh.position.y = -1.5 + i * 0.6; mesh.visible = i > 1; subject.add(mesh);\n"
            "}\n"
            "scene.add(subject); fitCamera(subject, 1.12);\n"
            "tl.to(subject.rotation,{y:0.4,duration:dur*0.4});\n"
            "tl.to(subject.position,{y:0.2,duration:dur*0.3},dur*0.5);\n"
            "tl.to(subject.scale,{x:1.1,y:1.1,z:1.1,duration:dur*0.2},dur*0.8);\n"
        )
        self.assertIsNone(gen_code.runtime_error(hidden, "#000000", 3.0))

    def test_runtime_validator_frames_the_scene_when_the_target_is_empty(self):
        empty_target = (
            "const wrapper = new THREE.Group(); scene.add(wrapper);\n"
            "const subject = new THREE.Group();\n"
            "for (let i = 0; i < 6; i++) {\n"
            "  const mesh = new THREE.Mesh(new THREE.BoxGeometry(3.2, 0.6, 2.1), "
            "new THREE.MeshStandardMaterial({color:0xf3c56b}));\n"
            "  mesh.position.y = -1.5 + i * 0.6; subject.add(mesh);\n"
            "}\n"
            "scene.add(subject); fitCamera(wrapper, 1.12);\n"
            "tl.to(subject.rotation,{y:0.4,duration:dur*0.4});\n"
            "tl.to(subject.position,{y:0.2,duration:dur*0.3},dur*0.5);\n"
            "tl.to(subject.scale,{x:1.1,y:1.1,z:1.1,duration:dur*0.2},dur*0.8);\n"
        )
        self.assertIsNone(gen_code.runtime_error(empty_target, "#000000", 3.0))

    def test_runtime_validator_accepts_object_style_label_arguments(self):
        labels = self.GOOD + (' label("outside voices", {y: 180});'
                              ' label("certainty", 540, 180);')
        self.assertIsNone(gen_code.runtime_error(labels, "#000000", 3.0))

    def test_runtime_validator_rejects_a_hero_as_dark_as_the_background(self):
        dark = (
            "const subject = new THREE.Group();\n"
            "const accent = new THREE.Color(0xf3c56b);\n"
            "const spare = new THREE.SphereGeometry(0.2, 16, 16);\n"
            "for (let i = 0; i < 4; i++) {\n"
            "  const mesh = new THREE.Mesh(new THREE.BoxGeometry(2.0, 0.6, 1.0), "
            "new THREE.MeshStandardMaterial({color:0x05070c}));\n"
            "  mesh.position.y = -1.0 + i * 0.6; subject.add(mesh);\n"
            "}\n"
            "scene.add(subject); fitCamera(subject, 1.12);\n"
            "tl.to(subject.rotation,{y:0.5,duration:dur*0.6},0);\n"
            "tl.to(subject.position,{y:0.2,duration:dur*0.3},dur*0.6);\n"
            "tl.to(subject.rotation,{x:0.2,duration:dur*0.3},dur*0.7);\n"
        )
        err = gen_code.runtime_error(dark, "#0d1724", 3.0)
        self.assertIn("hero does not read", err or "")

    def test_runtime_validator_rejects_a_camera_only_shot(self):
        static = (
            "const subject = new THREE.Group();\n"
            "for (let i = 0; i < 6; i++) {\n"
            "  const mesh = new THREE.Mesh(new THREE.BoxGeometry(3.2, 0.6, 2.1), "
            "new THREE.MeshStandardMaterial({color:0xf3c56b}));\n"
            "  mesh.position.y = -1.5 + i * 0.6; subject.add(mesh);\n"
            "}\n"
            "scene.add(subject); fitCamera(subject, 1.12);\n"
            "tl.to(camera.position,{x:1.5,duration:dur*0.5},0);\n"
            "tl.to(camera.position,{y:0.4,duration:dur*0.4},dur*0.5);\n"
            "tl.to(camera.position,{z:6.5,duration:dur*0.3},dur*0.7);\n"
        )
        err = gen_code.runtime_error(static, "#000000", 3.0)
        self.assertIn("barely changes", err or "")

    def test_parse_plan_reads_json_even_with_a_fence(self):
        fenced = ('```json\n{"claim":"doubt shrinks resolve","hero":"a shrinking column",'
                  '"mechanism":"weight presses the column shorter","before":"full height",'
                  '"after":"half height","steps":["weight lands","column bends","column shortens"],'
                  '"labels":["doubt","resolve"]}\n```')
        plan = gen_code._parse_plan(fenced)
        self.assertEqual(plan["claim"], "doubt shrinks resolve")
        self.assertEqual(len(plan["steps"]), 3)
        self.assertEqual(plan["labels"], ["doubt", "resolve"])

    def test_plan_brief_and_header_carry_the_mechanism(self):
        plan = {"claim": "c", "hero": "h", "mechanism": "m", "before": "b", "after": "a",
                "steps": ["1", "2", "3"], "labels": []}
        self.assertIn("MECHANISM: m", gen_code.plan_brief(plan))
        self.assertIn("BEFORE: b", gen_code.plan_brief(plan))
        header = gen_code.plan_header(plan)
        self.assertTrue(header.startswith("// CLAIM: c"))
        self.assertIn("// CHANGE: b -> a", header)

    def test_storyboard_rejects_repeated_mechanism_that_resets_to_old_state(self):
        previous = {
            "claim": "outside doubt erodes certainty",
            "hero": "certainty bar and doubt weight",
            "mechanism": "a downward doubt weight compresses the certainty bar, shrinking its height",
            "before": "the certainty bar stands tall",
            "after": "the certainty bar is compressed into a short stub",
        }
        repeated = {
            "claim": "outside pressure reduces inner resolve",
            "hero": "a certainty bar under pressure",
            "mechanism": "the doubt weight presses the certainty bar down and makes it shorter",
            "before": "the certainty bar stands tall at full height",
            "after": "the certainty bar is compressed",
        }
        reason = gen_code._plan_redundancy_reason(repeated, [previous])
        self.assertIsNotNone(reason)
        self.assertIn("repeats beat 1", reason)

    def test_storyboard_allows_same_mechanism_when_it_continues_previous_after(self):
        previous = {
            "claim": "doubt compresses certainty",
            "hero": "certainty bar and doubt weight",
            "mechanism": "a doubt weight compresses a certainty bar",
            "before": "the bar stands at full height",
            "after": "the bar is compressed into a short stub",
        }
        continuation = {
            "claim": "the compressed certainty has almost disappeared",
            "hero": "certainty bar and doubt weight",
            "mechanism": "the doubt weight continues compressing the certainty bar",
            "before": "the bar remains compressed into a short stub",
            "after": "the bar is flattened beneath the weight",
        }
        self.assertIsNone(gen_code._plan_redundancy_reason(continuation, [previous]))

    def test_storyboard_allows_a_new_mechanism_in_the_same_visual_world(self):
        previous = {
            "hero": "certainty bar and doubt weight",
            "mechanism": "a doubt weight compresses a certainty bar",
            "after": "bar is compressed",
        }
        different = {
            "hero": "a phone showing messages from friends",
            "mechanism": "messages arrive and pull the person away from the door",
            "before": "the person is at the gym door",
            "after": "the person returns to the gym",
        }
        self.assertIsNone(gen_code._plan_redundancy_reason(different, [previous]))

    def test_normalize_three_code_drops_vectors_added_to_the_scene(self):
        fixed = gen_code.normalize_three_code(
            "subject.add(new THREE.Vector3(0,1,0)); scene.add(subject.position);")
        self.assertNotIn("Vector3", fixed)
        self.assertNotIn("scene.add(subject.position)", fixed)

    def test_normalize_three_code_drops_new_before_clone(self):
        fixed = gen_code.normalize_three_code("const m = new bubbleMat.clone();")
        self.assertEqual(fixed, "const m = bubbleMat.clone();")

    def test_normalize_three_code_moves_timeline_position_last(self):
        fixed = gen_code.normalize_three_code("tl.to(mesh, 0.5, {y:1,duration:0.4});")
        self.assertIn("tl.to(mesh, {y:1,duration:0.4}, 0.5);", fixed)

    def test_normalize_three_code_prefixes_bare_class_names(self):
        code = ("const g = new Group(); const m = new Mesh(new SphereGeometry(1), "
                "new MeshStandardMaterial());\nconst n = new THREE.Mesh(new THREE.BoxGeometry(1,1,1));")
        fixed = gen_code.normalize_three_code(code)
        self.assertIn("new THREE.Group()", fixed)
        self.assertIn("new THREE.SphereGeometry(1)", fixed)
        self.assertIn("new THREE.MeshStandardMaterial()", fixed)
        self.assertIn("new THREE.Mesh(new THREE.BoxGeometry(1,1,1))", fixed)

    def test_lint_accepts_runner_as_a_person_subject(self):
        code = self.GOOD + "\nconst runner = new THREE.Group();"
        self.assertEqual(gen_code.lint(code, "A person is running"), [])

    def test_lint_rejects_network_and_non_threejs_scenes(self):
        errs = gen_code.lint("const x = svg('circle',{}); fetch('/steal');")
        self.assertTrue(any("fetch" in e for e in errs))
        self.assertTrue(any("THREE.js" in e for e in errs))
        self.assertTrue(gen_code.lint("tl.to(stage,{duration:1});"))

    def test_generate_codes_without_key_is_rules(self):
        old_key, old_enabled = gen_code.KEY, gen_code.LLM_ENABLED
        gen_code.KEY, gen_code.LLM_ENABLED = "", True
        try:
            codes, planner = gen_code.generate_codes([{"start": 0, "end": 4, "text": "x"}])
        finally:
            gen_code.KEY, gen_code.LLM_ENABLED = old_key, old_enabled
        self.assertEqual(planner, "rules")
        self.assertEqual(codes, [None])

    def test_normalize_three_code_repairs_scalar_mesh_scale(self):
        code = "tl.from(mesh,{scale:0,duration:0.5}); tl.to(group,{scale:1});"
        fixed = gen_code.normalize_three_code(code)
        # Whitespace is formatting, not part of the generated JavaScript contract.
        compact = re.sub(r"\s+", "", fixed)
        self.assertIn("tl.from(mesh.scale,{x:0,y:0,z:0,duration:0.5})", compact)
        self.assertIn("tl.to(group.scale,{x:1,y:1,z:1})", compact)

    def test_normalize_three_code_uses_seeded_random(self):
        self.assertEqual(gen_code.normalize_three_code("const x = Math.random();"), "const x = rand();")

    def test_normalize_code_fixes_camelcase_svg_attrs(self):
        out = build_code.normalize_code("svg('circle',{strokeWidth:4,strokeDashoffset:880,fontSize:40})")
        self.assertIn("'stroke-width':4", out)
        self.assertIn("'stroke-dashoffset':880", out)
        self.assertIn("'font-size':40", out)

    def test_fallback_text_is_from_the_spec(self):
        spec = gen.fallback_spec("complex tasks felt", 3.0, 0)
        text = short.fallback_text(spec)
        self.assertIn("complex tasks", text)


class VisualQATests(unittest.TestCase):
    def test_visual_review_accepts_a_high_scoring_pass(self):
        report = visual_qa.parse_review(
            '{"verdict":"pass","score":91,"issues":[],"revised_plan":null}'
        )
        self.assertEqual(report["verdict"], "pass")
        self.assertEqual(report["score"], 91)

    def test_visual_review_downgrades_a_low_scoring_pass(self):
        report = visual_qa.parse_review(
            '{"verdict":"pass","score":54,"issues":[],"revised_plan":'
            '{"headline":"TRY AGAIN","actors":[{"id":"you","x":0.3}],'
            '"props":[],"steps":[{"t":0.2,"actor":"you","action":"jump"}],"labels":[]}}'
        )
        self.assertEqual(report["verdict"], "repair")
        self.assertTrue(report["issues"])

    def test_visual_review_rejects_unusable_responses(self):
        with self.assertRaises(ValueError):
            visual_qa.parse_review("not json")
        with self.assertRaises(ValueError):
            visual_qa.parse_review('{"verdict":"maybe","score":99,"issues":[]}')

    def test_visual_repair_bypasses_topic_specific_rewrites_but_keeps_schema(self):
        raw = {
            "headline": "A MODEL LEARNS MUSIC",
            "actors": [{"id": "you", "x": 0.3}],
            "props": [{"id": "stairs", "type": "stairs", "x": 0.7}],
            "steps": [
                {"t": 0.2, "actor": "you", "action": "walk", "x": 0.5},
                {"t": 1.4, "actor": "you", "action": "climb", "target": "stairs"},
            ],
            "labels": [],
        }
        strict = gen_scene_2d.coerce_plan(raw, "the model learns to compose music")
        repaired = gen_scene_2d.coerce_plan(
            raw, "the model learns to compose music", enforce_semantics=False
        )
        self.assertEqual(strict["props"][0]["type"], "bubble")
        self.assertEqual(repaired["props"][0]["type"], "stairs")
        self.assertIn("walk", [step["action"] for step in repaired["steps"]])
        self.assertTrue(gen_scene_2d._has_story_action(repaired))

    def test_visual_repair_converts_typed_crowd_actor_into_prop(self):
        current = gen_scene_2d.fallback_plan(
            "What causes doubt? Other people make you doubt yourself."
        )
        report = {
            "revised_plan": {
                "headline": "WHAT CAUSES DOUBT",
                "actors": [
                    {"id": "you", "x": 0.2},
                    {"id": "crowd", "type": "crowd", "x": 0.7},
                ],
                "props": [],
                "steps": [
                    {"t": 0.2, "actor": "you", "action": "walk", "x": 0.4},
                    {"t": 1.5, "actor": "you", "action": "think", "x": 0.4},
                    {"t": 2.5, "actor": "crowd", "action": "show"},
                    {"t": 3.5, "actor": "you", "action": "shrug", "x": 0.4},
                ],
                "labels": [],
            }
        }
        revised = visual_qa.repair_plan(
            report, "What causes doubt? Other people make you doubt yourself.",
            [], current,
        )
        self.assertIsNotNone(revised)
        self.assertEqual(revised["props"][0]["id"], "crowd")
        self.assertEqual(revised["props"][0]["type"], "crowd")
        crowd_steps = [step for step in revised["steps"] if step.get("prop") == "crowd"]
        self.assertEqual(len(crowd_steps), 1)
        self.assertIn("show", [step["action"] for step in crowd_steps])
        self.assertIn("press", [step["action"] for step in crowd_steps])
        self.assertTrue(any(
            step.get("target") == "crowd" and step["action"] == "overwhelm"
            for step in revised["steps"]
        ))
        self.assertTrue(gen_scene_2d._has_story_action(revised))

    def test_visual_repair_is_coerced_to_known_actions(self):
        current = gen_scene_2d.fallback_plan("he tries to lift a dumbbell")
        report = {
            "revised_plan": {
                "headline": "LIFT A DUMBBELL",
                "actors": [{"id": "you", "x": 0.3}],
                "props": [{"id": "weight", "type": "dumbbell", "x": 0.7}],
                "steps": [
                    {"t": 0.2, "actor": "you", "action": "walk", "x": 0.5},
                    {"t": 1.4, "actor": "you", "action": "lift", "target": "weight"},
                    {"t": 2.8, "actor": "you", "action": "teleport"},
                ],
                "labels": [],
            }
        }
        revised = visual_qa.repair_plan(report, "he tries to lift a dumbbell", [], current)
        self.assertIsNotNone(revised)
        self.assertNotIn("teleport", [step["action"] for step in revised["steps"]])
        self.assertIn("lift", [step["action"] for step in revised["steps"]])


    def test_visual_review_retries_transient_nim_503(self):
        from unittest import mock
        import urllib.error

        response = '{"verdict":"pass","score":92,"issues":[],"revised_plan":null}'
        transient = urllib.error.HTTPError(
            "https://example.invalid", 503, "Service Unavailable", {}, None
        )
        env = {
            "VISUAL_QA_MODEL": "primary-nemotron-vl",
            "VISUAL_QA_FALLBACK_MODEL": "backup-nemotron-omni",
        }
        with mock.patch.dict("os.environ", env), \
             mock.patch.object(visual_qa, "_post_for_model",
                               side_effect=[transient, (response, "stop")]) as post, \
             mock.patch.object(visual_qa.time, "sleep") as sleep:
            report, finish, model = visual_qa.request_review(
                [{"role": "user", "content": "test"}], attempts=2
            )
        self.assertEqual(report["verdict"], "pass")
        self.assertEqual(finish, "stop")
        self.assertEqual(model, "primary-nemotron-vl")
        self.assertEqual(post.call_count, 2)
        sleep.assert_called_once_with(1)

    def test_visual_review_falls_back_to_second_nemotron_model(self):
        from unittest import mock
        import urllib.error

        response = '{"verdict":"pass","score":92,"issues":[],"revised_plan":null}'
        unavailable = urllib.error.HTTPError(
            "https://example.invalid", 503, "Service Unavailable", {}, None
        )
        env = {
            "VISUAL_QA_MODEL": "primary-nemotron-vl",
            "VISUAL_QA_FALLBACK_MODEL": "backup-nemotron-omni",
        }
        with mock.patch.dict("os.environ", env), \
             mock.patch.object(visual_qa, "_post_for_model",
                               side_effect=[unavailable, (response, "stop")]) as post:
            report, finish, model = visual_qa.request_review(
                [{"role": "user", "content": "test"}], attempts=1
            )
        self.assertEqual(report["verdict"], "pass")
        self.assertEqual(model, "backup-nemotron-omni")
        self.assertEqual(post.call_count, 2)

    def test_visual_review_uses_gemini_compatible_streaming_request(self):
        from unittest import mock

        class FakeResponse:
            status = 200
            headers = {"Content-Type": "text/event-stream"}
            def __enter__(self):
                return self
            def __exit__(self, *_):
                return False
            def getcode(self):
                return self.status
            def __iter__(self):
                return iter([
                    b'data: {"choices":[{"delta":{"content":"ok"},"finish_reason":"stop"}]}\n',
                    b'data: [DONE]\n',
                ])

        with mock.patch.dict("os.environ", {"VISUAL_QA_TIMEOUT": "234"}), \
             mock.patch.object(visual_qa.nim, "URL",
                               "https://generativelanguage.googleapis.com/v1beta/openai"), \
             mock.patch.object(visual_qa.nim, "KEY", "test-gemini-key"), \
             mock.patch.object(
                 visual_qa.urllib.request, "urlopen", return_value=FakeResponse()
             ) as post:
            content, finish = visual_qa._post_for_model(
                [{"role": "user", "content": "inspect"}],
                "gemini-3.5-flash-lite",
            )
        request = post.call_args.args[0]
        payload = json.loads(request.data.decode())
        self.assertIn("generativelanguage.googleapis.com/v1beta/openai/chat/completions",
                      request.full_url)
        self.assertEqual(request.get_header("Accept"), "text/event-stream")
        self.assertEqual(payload["model"], "gemini-3.5-flash-lite")
        self.assertNotIn("chat_template_kwargs", payload)
        self.assertNotIn("top_k", payload)
        self.assertNotIn("reasoning_effort", payload)
        self.assertEqual(payload["max_tokens"], 1200)
        self.assertTrue(payload["stream"])
        self.assertEqual(content, "ok")
        self.assertEqual(finish, "stop")
        self.assertEqual(post.call_args.kwargs["timeout"], 234)

    def test_nvidia_202_response_polls_status_until_complete(self):
        from unittest import mock

        class FakeResponse:
            def __init__(self, status, payload):
                self.status = status
                self.headers = {"Content-Type": "application/json"}
                self.payload = payload
            def __enter__(self):
                return self
            def __exit__(self, *_):
                return False
            def getcode(self):
                return self.status
            def read(self):
                return json.dumps(self.payload).encode()

        pending = FakeResponse(202, {"requestId": "request-123"})
        complete = FakeResponse(200, {
            "choices": [{"message": {"content": "review done"}, "finish_reason": "stop"}]
        })
        with mock.patch.object(gen_code.urllib.request, "urlopen",
                               side_effect=[pending, complete]) as request, \
             mock.patch.object(gen_code.time, "sleep"):
            content, finish = gen_code._consume_nim_response(
                pending, base_url="https://example.invalid/v1",
                api_key="test", timeout=5,
            )
        self.assertEqual(content, "review done")
        self.assertEqual(finish, "stop")
        self.assertIn("/status/request-123", request.call_args.args[0].full_url)


    def test_choreography_falls_back_to_gemini_flash_lite_when_primary_is_unavailable(self):
        from unittest import mock
        import urllib.error

        plan_json = json.dumps({
            "headline": "PUSH THE BOULDER",
            "actors": [{"id": "you", "x": 0.3}],
            "props": [{"id": "rock", "type": "boulder", "x": 0.72}],
            "steps": [
                {"t": 0.2, "actor": "you", "action": "walk", "x": 0.55},
                {"t": 1.2, "actor": "you", "action": "push", "target": "rock", "x": 0.65},
                {"t": 2.6, "actor": "you", "action": "push", "target": "rock", "x": 0.82},
            ],
            "labels": [],
        })
        unavailable = urllib.error.HTTPError(
            "https://example.invalid", 503, "Service Unavailable", {}, None
        )
        env = {
            "GEN_SCENES_FALLBACK_MODEL": "gemini-3.1-flash-lite",
            "GEN_SCENES_MODEL_RETRIES": "1",
            "GEN_SCENES_FALLBACK_RETRIES": "1",
        }
        beat = {"start": 0.0, "end": 4.0,
                "text": "The person pushes a boulder forward."}
        with mock.patch.dict("os.environ", env), \
             mock.patch.object(gen_scene_2d.gc, "MODEL", "gemini-3.5-flash-lite"), \
             mock.patch.object(gen_scene_2d.gc, "KEY", "test-gemini-key"), \
             mock.patch.object(gen_scene_2d.gc, "LLM_ENABLED", True), \
             mock.patch.object(gen_scene_2d.gc, "_post", side_effect=unavailable), \
             mock.patch.object(gen_scene_2d.gc, "_post_for_model",
                               return_value=(plan_json, "stop")) as fallback:
            plan, authored = gen_scene_2d.plan_beat(beat)
        self.assertTrue(authored)
        self.assertTrue(gen_scene_2d._has_story_action(plan))
        fallback.assert_called_once()
        self.assertEqual(fallback.call_args.args[2], "gemini-3.1-flash-lite")



if __name__ == "__main__":
    unittest.main()
