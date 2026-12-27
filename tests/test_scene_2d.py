import argparse
import json
import re
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import animate_short as short  # noqa: E402
import gen_scene_2d as two  # noqa: E402
import stickman_studio_render as studio  # noqa: E402

TEMPLATE = ROOT / "animation" / "scratch" / "scene2d.html"


def beat(text, start=0.0, end=4.5):
    return {"start": start, "end": end, "text": text}


class CoerceTests(unittest.TestCase):
    def test_keeps_known_vocabulary_and_clamps_positions(self):
        plan = two.coerce_plan({
            "headline": "WHY ARE YOU\nSTAYING IN",
            "actors": [{"id": "you", "x": 3.4}],
            "props": [{"id": "door", "type": "door", "x": -1}],
            "steps": [{"t": 0.2, "actor": "you", "action": "walk", "x": 0.6},
                      {"t": 1.0, "prop": "door", "action": "open"}],
        }, "why are you staying in?")
        self.assertEqual(plan["actors"][0]["x"], 0.88)
        self.assertEqual(plan["props"][0]["x"], 0.12)
        self.assertEqual([s["action"] for s in plan["steps"]], ["walk", "open"])
        self.assertEqual(plan["headline"], "WHY ARE YOU\nSTAYING IN")

    def test_drops_unknown_verbs_and_props(self):
        self.assertIsNone(two.coerce_plan({
            "headline": "A TRUCK ARRIVES",
            "actors": [{"id": "you", "x": 0.3}],
            "props": [{"id": "spaceship", "type": "spaceship"}],
            "steps": [{"t": 0, "actor": "you", "action": "teleport"}],
        }, "a truck arrives"))

    def test_steps_start_early_and_stay_sorted(self):
        plan = two.coerce_plan({
            "headline": "YOU GO",
            "actors": [{"id": "you"}],
            "props": [{"id": "door", "type": "door"}],
            "steps": [{"t": 3.4, "prop": "door", "action": "close"},
                      {"t": 2.0, "actor": "you", "action": "walk", "x": 0.5}],
        }, "and you go")
        self.assertLessEqual(plan["steps"][0]["t"], 1.2)
        self.assertEqual([s["t"] for s in plan["steps"]], sorted(s["t"] for s in plan["steps"]))

    def test_bubble_text_must_be_verbatim(self):
        base = {"headline": "AND YOU GO", "actors": [{"id": "you"}],
                "steps": [{"t": 0, "prop": "b", "action": "show"}]}
        kept = two.coerce_plan({**base, "props": [{"id": "b", "type": "bubble", "text": "you go"}]}, "and you go, fuck.")
        self.assertEqual(kept["props"][0]["text"], "you go")
        repaired = two.coerce_plan({**base, "props": [{"id": "b", "type": "bubble", "text": "you leave"}]}, "and you go, fuck.")
        self.assertEqual(repaired["props"][0]["text"], "and you go")

    def test_prop_state_carries_over_between_beats(self):
        first = two.fallback_plan("open the door and walk outside")
        second = two.coerce_plan({
            "headline": "THE DOOR AGAIN",
            "actors": [{"id": "you", "x": 0.4}],
            "props": [{"id": "door", "type": "door", "x": 0.7}],
            "steps": [{"t": 0.4, "actor": "you", "action": "walk", "x": 0.6}],
        }, "the door again", [first])
        last = [s for s in first["steps"] if s.get("prop") == "door"][-1]["action"]
        self.assertEqual(second["steps"][0]["prop"], "door")
        self.assertEqual(second["steps"][0]["action"], last)


class HeadlineTests(unittest.TestCase):
    def test_headline_uses_only_spoken_words(self):
        text = "All of my friends are saying, well, why are you staying in?"
        source = set(re.findall(r"[a-z']+", text.lower()))
        shown = set(re.findall(r"[a-z']+", two.headline_for(text).lower()))
        self.assertTrue(shown <= source, shown - source)

    def test_headline_is_two_lines_at_most(self):
        headline = two.headline_for("because you want to go to the gym in the morning")
        self.assertLessEqual(len(headline.split("\n")), 2)
        self.assertTrue(headline)

    def test_accepts_a_verbatim_model_headline(self):
        text = "people who are in it cannot see the fact that they are in it"
        self.assertEqual(two.headline_for(text, "can't see the fact"), two.headline_for(text))

    def test_rejects_an_invented_model_headline(self):
        self.assertNotEqual(two.headline_for("and you go", "THE TRUCK ARRIVES"), "THE TRUCK ARRIVES")


class FallbackTests(unittest.TestCase):
    def test_messages_use_the_phone(self):
        plan = two.fallback_plan("all of my friends are saying, why are you staying in")
        self.assertEqual([p["type"] for p in plan["props"]], ["phone"])
        self.assertIn("message", [s.get("action") for s in plan["steps"]])

    def test_staying_in_uses_the_door(self):
        plan = two.fallback_plan("you are staying in your room all week")
        self.assertEqual([p["type"] for p in plan["props"]], ["door"])

    def test_plain_sentence_uses_a_speech_bubble(self):
        plan = two.fallback_plan("he learned to play the guitar in twenty hours")
        self.assertEqual([p["type"] for p in plan["props"]], ["bubble"])
        self.assertTrue(plan["props"][0]["text"])

    def test_every_plan_has_visible_motion(self):
        for text in ("and you go", "all of my friends are messaging me", "you stay in the room"):
            plan = two.fallback_plan(text)
            self.assertTrue(two.coerce_plan(plan, text), text)


class SubjectDirectionTests(unittest.TestCase):
    def test_requested_subject_guides_model_without_adding_unsupported_claims(self):
        old_key, old_enabled = two.gc.KEY, two.gc.LLM_ENABLED
        two.gc.KEY, two.gc.LLM_ENABLED = "test-key", True
        response = json.dumps({
            "headline": "STARTED RUNNING",
            "actors": [{"id": "you", "x": 0.3}],
            "props": [],
            "steps": [{"t": 0.2, "actor": "you", "action": "walk", "x": 0.6}],
            "labels": [],
        })
        try:
            with patch.object(two.gc, "_post", return_value=(response, "test-model")) as post:
                plan, authored = two.plan_beat(
                    beat("I started running today."), subject="running")
        finally:
            two.gc.KEY, two.gc.LLM_ENABLED = old_key, old_enabled
        prompt = post.call_args.args[0][1]["content"]
        self.assertTrue(authored)
        self.assertTrue(plan["headline"])
        self.assertIn("REQUESTED SUBJECT: 'running'", prompt)
        self.assertIn("unsupported by the beat text", prompt)


class TemplateContractTests(unittest.TestCase):
    def setUp(self):
        self.html = TEMPLATE.read_text(encoding="utf-8")

    def test_actor_is_drawn_as_a_proportional_stick_figure(self):
        actor = self.html.split("function makeActor(cfg)", 1)[1].split("function makeDoor(cfg)", 1)[0]
        self.assertIn('r: 70, fill: "#ffffff", stroke: INK, "stroke-width": 14', actor)
        self.assertIn('stroke-width": 18, "stroke-linecap": "round"', actor)
        self.assertIn("limb(8, -150, 100, 96, 16)", actor)
        self.assertIn("limb(-8, -150, 100, 96, 16)", actor)
        self.assertIn("const legR = leg(0, 1)", actor)
        self.assertIn("const legL = leg(0, -1)", actor)
        self.assertIn('translate(${x},-8)', actor)
        self.assertIn("y2: 106, stroke: INK, \"stroke-width\": 14", actor)
        self.assertIn('x2: mirror * 30, y2: 106, stroke: INK, "stroke-width": 18', actor)
        self.assertNotIn("y1: -142, x2: 24", actor)
        self.assertNotIn("x2: 20, y2: 0", actor)
        self.assertIn("gsap.set(joints.armR, {rotation: -60})", actor)
        self.assertIn("gsap.set(joints.armL, {rotation: 60})", actor)
        self.assertIn("gsap.set(joints.foreR, {rotation: 100})", actor)
        self.assertIn("gsap.set(joints.foreL, {rotation: -100})", actor)
        self.assertIn("M -25 -52 Q 0 -32 25 -52", actor)
        self.assertIn('cx: 0, cy: -5, rx: 54, ry: 9', actor)
        self.assertIn('background:#ffffff', self.html)
        self.assertIn('fill="#eeeeee"', self.html)
        self.assertNotIn('"stroke-width": 21', actor)
        self.assertIn("cy: lower, r: 11, fill: INK", actor)

    def test_shrug_has_anticipation_and_a_smooth_full_body_settle(self):
        shrug = self.html.split("    shrug(actor, step, at, span)", 1)[1].split("    nod(actor", 1)[0]
        self.assertIn("const prepAt = Math.max(0, at - 0.7)", shrug)
        self.assertIn('ease: "power1.in"', shrug)
        self.assertIn('ease: "power2.inOut"', shrug)
        self.assertIn("actor.joints.thighR", shrug)
        self.assertIn("actor.joints.thighL", shrug)
        self.assertNotIn("back.out(2)", shrug)

    def test_template_implements_every_actor_verb(self):
        body = self.html.split("const actionFns = {", 1)[1].split("const propFns = {", 1)[0]
        for verb in sorted(two.ACTOR_ACTIONS):
            self.assertRegex(body, rf"\n    {verb}\(", verb)

    def test_template_implements_every_prop_verb_and_type(self):
        body = self.html.split("const propFns = {", 1)[1]
        for verb in sorted(two.PROP_ACTIONS):
            self.assertRegex(body, rf"\n    {verb}\(", verb)
        for kind in sorted(two.PROP_TYPES):
            self.assertIn(f'make{kind.capitalize()}', self.html, kind)

    def test_template_never_injects_plan_text_as_markup(self):
        self.assertNotIn("innerHTML", self.html)
        self.assertNotIn("insertAdjacentHTML", self.html)


class SpecTests(unittest.TestCase):
    def test_scene_spec_carries_the_beat_length(self):
        plan = two.fallback_plan("you stay in the room")
        spec = two.scene_spec(beat("you stay in the room", 2.0, 6.5), plan, "#0d1724", "#f3c56b")
        self.assertEqual(spec["duration"], 4.5)
        self.assertIs(spec["plan"], plan)
        self.assertEqual(spec["headline"], plan["headline"])
        self.assertEqual(spec["ink"], "#111111")


class StudioRendererTests(unittest.TestCase):
    def test_schedule_uses_the_same_scene_step_timing(self):
        steps = studio.schedule_steps({
            "steps": [
                {"t": 0.3, "actor": "you", "action": "walk", "x": 0.6},
                {"t": 1.4, "actor": "you", "action": "shrug"},
            ],
        }, 4.0)
        self.assertEqual(steps[0][1], 0.3)
        self.assertAlmostEqual(steps[0][2], 0.88)
        self.assertEqual(steps[1][1], 1.4)

    def test_walk_moves_and_then_returns_to_a_standing_pose(self):
        actor = {"id": "you", "x": 0.3}
        schedule = studio.schedule_steps({
            "steps": [{"t": 0.2, "actor": "you", "action": "walk", "x": 0.6}],
        }, 4.0)
        halfway = studio.character_state(actor, schedule, 0.4)
        arrived = studio.character_state(actor, schedule, 1.0)
        self.assertGreater(halfway["x"], 0.3 * studio.WIDTH)
        self.assertEqual(halfway["facing"], "right")
        self.assertEqual(halfway["pose"], "WALK_RIGHT")
        self.assertEqual(arrived["x"], round(0.6 * studio.WIDTH))
        self.assertEqual(arrived["pose"], "STAND_BREATHE")


class ShortPipelineTests(unittest.TestCase):
    def test_dry_run_defaults_to_2d_plans(self):
        with tempfile.TemporaryDirectory() as tmp:
            pick = Path(tmp) / "pick.json"
            pick.write_text(json.dumps({"start": 5.5, "end": 17.0, "duration": 11.5}))
            args = argparse.Namespace(pick=str(pick), words=str(ROOT / "tests/fixtures/anim_nim_words.json"),
                                      audio="", out=str(Path(tmp) / "out.mp4"), work_dir=str(Path(tmp) / "w"),
                                      beat_seconds=4.5, mode="2d", no_llm=True, dry_run=True,
                                      subject="guitar practice")
            self.assertEqual(short.run(args), 0)
            plan = json.loads((Path(tmp) / "w" / "short_plan.json").read_text())
        self.assertEqual(plan["planner"], "2d-rules")
        self.assertEqual(plan["subject"], "guitar practice")
        self.assertGreaterEqual(len(plan["beats"]), 1)
        for entry in plan["beats"]:
            self.assertEqual(entry["renderer"], "2d")
            self.assertEqual(entry["scene_spec"]["duration"], round(entry["end"] - entry["start"], 3))
            self.assertTrue(entry["plan"]["steps"])


if __name__ == "__main__":
    unittest.main()
