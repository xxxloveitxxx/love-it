import argparse
import json
import math
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "animation" / "kit"))
import anim  # noqa: E402
import animate_short as short  # noqa: E402
import gen_scene_2d as two  # noqa: E402

NODE = shutil.which("node")
PLAYWRIGHT = (ROOT / "animation" / "kit" / "node_modules" / "playwright").exists()

TEMPLATE = ROOT / "animation" / "scratch" / "scene2d.html"


def beat(text, start=0.0, end=4.5):
    return {"start": start, "end": end, "text": text}


class ModelPlanningTests(unittest.TestCase):
    def test_model_choreography_is_not_rewritten_by_topic_keyword_rules(self):
        raw = {
            "headline": "BREAK IT INTO STEPS",
            "actors": [{"id": "you", "x": 0.28}],
            "props": [{"id": "stairs", "type": "stairs", "x": 0.78}],
            "steps": [
                {"t": 0.2, "actor": "you", "action": "walk", "x": 0.52},
                {"t": 1.4, "actor": "you", "action": "climb", "target": "stairs"},
            ],
            "labels": [],
        }
        with mock.patch.object(two.gc, "LLM_ENABLED", True), \
             mock.patch.object(two.gc, "KEY", "test-key"), \
             mock.patch.object(two.gc, "_post", return_value=(json.dumps(raw), "stop")):
            plan, authored = two.plan_beat(
                beat("the tangled problem becomes manageable one move at a time")
            )
        self.assertTrue(authored)
        self.assertEqual(plan["props"][0]["type"], "stairs")
        self.assertIn("walk", [step["action"] for step in plan["steps"]])
        self.assertIn("climb", [step["action"] for step in plan["steps"]])

    def test_short_is_marked_fully_ai_authored_only_when_every_beat_is_authored(self):
        authored_plan = two.fallback_plan("he climbs the stairs")
        fallback_plan = two.fallback_plan("he thinks about the next step")
        beats = [beat("the character climbs"), beat("the character thinks")]
        with mock.patch.object(
            two, "plan_beat", side_effect=[(authored_plan, True), (fallback_plan, False)]
        ):
            plans, planner = two.generate_scenes(beats, use_llm=True)
        self.assertEqual(len(plans), 2)
        self.assertEqual(planner, "2d-partial")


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
        self.assertEqual([s["action"] for s in plan["steps"]].count("open"), 1)
        self.assertIn("exit", [s["action"] for s in plan["steps"]])
        self.assertEqual(plan["headline"], "WHY ARE YOU\nSTAYING IN")

    def test_literal_chair_beat_overrides_stairs_and_requires_a_seated_result(self):
        raw = {
            "headline": "PULL UP A CHAIR AND SIT DOWN",
            "actors": [{"id": "you", "x": 0.30}],
            "props": [{"id": "chair", "type": "stairs", "x": 0.70}],
            "steps": [
                {"t": 0.2, "actor": "you", "action": "walk", "x": 0.5},
                {"t": 1.5, "actor": "you", "action": "pull", "target": "chair"},
                {"t": 2.8, "actor": "you", "action": "kneel"},
            ],
        }
        plan = two.coerce_plan(
            raw, "go, then pull up a chair and sit down.", enforce_semantics=False
        )
        self.assertEqual(plan["props"], [{"id": "chair", "type": "chair", "x": 0.7}])
        self.assertEqual(
            [step["action"] for step in plan["steps"]], ["walk", "reach", "pull", "sit"]
        )
        self.assertTrue(two._has_story_action(plan))
        fallback = two.fallback_plan("pull up a chair and sit down")
        self.assertEqual(fallback["props"][0]["type"], "chair")
        self.assertIn("sit", [step["action"] for step in fallback["steps"]])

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

    def test_point_target_cannot_be_the_actor(self):
        plan = two.coerce_plan({
            "headline": "WHY ARE YOU HERE",
            "actors": [{"id": "you", "x": 0.34}],
            "props": [{"id": "phone", "type": "phone", "x": 0.78}],
            "steps": [{"t": 0.2, "actor": "you", "action": "point", "x": 0.34}],
        }, "why are you here?")
        point = next(step for step in plan["steps"] if step["action"] == "point")
        self.assertAlmostEqual(point["x"], 0.78)

    def test_generic_or_repeated_shrugs_are_repaired(self):
        raw = {
            "headline": "THEY CANNOT SEE",
            "actors": [{"id": "you", "x": 0.34}],
            "props": [{"id": "phone", "type": "phone", "x": 0.78}],
            "steps": [{"t": 0.2, "actor": "you", "action": "shrug"}],
        }
        generic = two.coerce_plan(raw, "people can't see the fact that they are in it")
        generic_actor = next(step for step in generic["steps"] if step.get("actor"))
        self.assertEqual(generic_actor["action"], "look")
        previous = [{"headline": "WHAT CAUSES DOUBT", "actors": [{"id": "you"}],
                     "props": [], "steps": [{"t": 2, "actor": "you", "action": "shrug"}]}]
        repeated = two.coerce_plan(raw, "what causes doubt?", previous)
        repeated_actions = [step["action"] for step in repeated["steps"] if step.get("actor")]
        self.assertIn("boulder", [prop["type"] for prop in repeated["props"]])
        self.assertIn("kneel", repeated_actions)
        self.assertNotIn("push", repeated_actions)
        self.assertNotIn("shrug", repeated_actions)
        self.assertNotIn("think", repeated_actions)

    def test_filler_stand_becomes_a_look_and_repeated_look_varies(self):
        plan = two.coerce_plan({
            "headline": "FRIENDS ARE SAYING",
            "actors": [{"id": "you", "x": 0.34}],
            "props": [{"id": "phone", "type": "phone", "x": 0.78}],
            "steps": [
                {"t": 0.0, "actor": "you", "action": "stand"},
                {"t": 1.0, "prop": "phone", "action": "message"},
                {"t": 2.0, "actor": "you", "action": "look", "x": 0.78},
            ],
        }, "friends are saying something to you")
        actor_steps = [step for step in plan["steps"] if step.get("actor")]
        self.assertEqual(actor_steps[0]["action"], "look")
        self.assertAlmostEqual(actor_steps[0]["x"], 0.78)
        self.assertIn("push_away", [step["action"] for step in actor_steps])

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


class SemanticPropTests(unittest.TestCase):
    def test_semantic_crowd_prop_is_not_downgraded_to_a_speech_bubble(self):
        plan = two.coerce_plan({
            "headline": "PEOPLE OUTSIDE",
            "actors": [{"id": "you", "x": 0.3}],
            "props": [{"id": "crowd", "type": "crowd", "x": 0.78}],
            "steps": [{"t": 0.2, "actor": "you", "action": "look", "target": "crowd"},
                      {"t": 1.5, "actor": "you", "action": "shield", "target": "crowd"}],
        }, "people outside are judging me")
        self.assertIn("crowd", [prop["type"] for prop in plan["props"]])
        self.assertNotIn("boulder", [prop["type"] for prop in plan["props"]])
        self.assertTrue(any(step.get("action") == "push_away" for step in plan["steps"]))
        self.assertFalse(any(step.get("action") == "point" and step.get("target") == "crowd"
                             for step in plan["steps"]))
        self.assertTrue(any(step.get("prop") == "crowd" and step.get("action") == "shake"
                            for step in plan["steps"]))
        crowd_look = next(step for step in plan["steps"]
                          if step.get("actor") and step["action"] == "look")
        self.assertEqual(crowd_look["target"], "crowd")

    def test_people_multiplying_doubt_uses_crowd_pressure_not_a_prelude_walk(self):
        plan = two.coerce_plan({
            "headline": "DOUBT MULTIPLIED BY PEOPLE",
            "actors": [{"id": "you", "x": 0.3}],
            "props": [{"id": "crowd", "type": "crowd", "x": 0.78}],
            "steps": [
                {"t": 0.2, "actor": "you", "action": "look", "target": "crowd"},
                {"t": 1.0, "actor": "you", "action": "shield", "target": "crowd"},
            ],
        }, "the doubt is multiplied by people")
        crowd_steps = [step for step in plan["steps"]
                       if step.get("actor") and step.get("target") == "crowd"]
        self.assertTrue(any(step.get("action") == "overwhelm" for step in crowd_steps))
        self.assertFalse(any(step.get("action") in {"push_away", "walk"} for step in crowd_steps))
        self.assertTrue(any(step.get("prop") == "crowd" and step.get("action") == "press"
                            for step in plan["steps"]))
        self.assertNotIn("boulder", [prop["type"] for prop in plan["props"]])

    def test_fallback_multiplying_people_uses_pressing_crowd_and_recoil(self):
        plan = two.fallback_plan("Being multiplied by people who are outside of it")
        self.assertIn("crowd", [prop["type"] for prop in plan["props"]])
        self.assertTrue(any(step.get("action") == "overwhelm" for step in plan["steps"]))
        self.assertFalse(any(step.get("action") == "push_away" for step in plan["steps"]))
        self.assertTrue(any(step.get("prop") == "crowd" and step.get("action") == "press"
                            for step in plan["steps"]))

    def test_diminished_certainty_uses_a_pressing_crowd_and_recoil(self):
        plan = two.coerce_plan({
            "headline": "DIMINISHED BY PEOPLE",
            "actors": [{"id": "you", "x": 0.3}],
            "props": [{"id": "crowd", "type": "crowd", "x": 0.78}],
            "steps": [
                {"t": 0.2, "actor": "you", "action": "look", "target": "crowd"},
                {"t": 1.2, "actor": "you", "action": "push_away", "target": "crowd"},
            ],
        }, "their certainty is diminished by people who cannot see they are in it")
        self.assertIn("crowd", [prop["type"] for prop in plan["props"]])
        self.assertTrue(any(step.get("action") == "overwhelm" and step.get("target") == "crowd"
                            for step in plan["steps"]))
        self.assertFalse(any(step.get("action") == "push_away" for step in plan["steps"]))
        self.assertTrue(any(step.get("prop") == "crowd" and step.get("action") == "press"
                            for step in plan["steps"]))

    def test_multiplying_people_uses_pressing_crowd_recoil(self):
        plan = two.coerce_plan({
            "headline": "BEING MULTIPLIED BY PEOPLE",
            "actors": [{"id": "you", "x": 0.22}],
            "props": [{"id": "crowd", "type": "crowd", "x": 0.62}],
            "steps": [
                {"t": 0.0, "actor": "you", "action": "kneel"},
                {"t": 1.3, "actor": "you", "action": "shield", "target": "crowd"},
                {"t": 1.35, "actor": "you", "action": "push_away", "target": "crowd"},
            ],
        }, "being multiplied by people who are outside of it")
        actor_steps = [step for step in plan["steps"] if step.get("actor")]
        self.assertTrue(any(step.get("action") == "overwhelm" and step.get("target") == "crowd"
                            for step in actor_steps))
        self.assertFalse(any(step.get("action") in {"kneel", "shield", "push_away"}
                             for step in actor_steps))
        self.assertTrue(any(step.get("prop") == "crowd" and step.get("action") == "press"
                            for step in plan["steps"]))

    def test_getting_out_overrides_an_irrelevant_phone(self):
        plan = two.coerce_plan({
            "headline": "GETTING OUT",
            "actors": [{"id": "you", "x": 0.34}],
            "props": [{"id": "phone", "type": "phone", "x": 0.78}],
            "steps": [{"t": 0.5, "prop": "phone", "action": "message"}],
        }, "their certainty about wanting to get out of it")
        prop_types = [prop["type"] for prop in plan["props"]]
        self.assertIn("door", prop_types)
        self.assertNotIn("phone", prop_types)
        self.assertIn("open", [step.get("action") for step in plan["steps"]])

    def test_doubt_inside_a_person_is_not_misread_as_a_doorway(self):
        plan = two.coerce_plan({
            "headline": "DOUBT INSIDE OF ME",
            "actors": [{"id": "you", "x": 0.3}],
            "props": [
                {"id": "door", "type": "door", "x": 0.76},
                {"id": "rock", "type": "boulder", "x": 0.58},
            ],
            "steps": [
                {"t": 0.2, "actor": "you", "action": "exit", "target": "door", "x": 0.9},
                {"t": 1.2, "actor": "you", "action": "push", "target": "rock", "x": 0.62},
            ],
        }, "the doubt that already exists inside of me")
        self.assertIn("boulder", [prop["type"] for prop in plan["props"]])
        self.assertNotIn("door", [prop["type"] for prop in plan["props"]])
        self.assertNotIn("exit", [step.get("action") for step in plan["steps"]])
        self.assertIn("kneel", [step.get("action") for step in plan["steps"]])
        self.assertNotIn("push", [step.get("action") for step in plan["steps"]])

    def test_staying_in_to_go_to_gym_shows_door_then_weight(self):
        plan = two.coerce_plan({
            "headline": "WHY ARE YOU STAYING IN",
            "actors": [{"id": "you", "x": 0.34}],
            "props": [
                {"id": "crowd", "type": "crowd", "x": 0.78},
                {"id": "phone", "type": "phone", "x": 0.76},
                {"id": "weight", "type": "dumbbell", "x": 0.72},
            ],
            "steps": [
                {"t": 0.2, "actor": "you", "action": "shake"},
                {"t": 0.5, "actor": "you", "action": "pick_up", "target": "weight"},
                {"t": 0.9, "actor": "you", "action": "lift", "target": "weight"},
            ],
        }, "all of my friends are saying why are you staying in because you want to go to the gym in the morning")
        by_type = {prop["type"]: prop for prop in plan["props"]}
        self.assertEqual(set(by_type), {"door", "dumbbell"})
        self.assertAlmostEqual(by_type["door"]["x"], 0.48)
        self.assertAlmostEqual(by_type["dumbbell"]["x"], 0.82)
        actions = [step.get("action") for step in plan["steps"]]
        self.assertIn("open", actions)
        self.assertIn("exit", actions)
        self.assertIn("enter", actions)
        self.assertIn("pick_up", actions)
        self.assertIn("lift", actions)
        self.assertLess(actions.index("open"), actions.index("exit"))
        self.assertLess(actions.index("exit"), actions.index("enter"))
        self.assertLess(actions.index("enter"), actions.index("pick_up"))
        door_id = by_type["door"]["id"]
        weight_id = by_type["dumbbell"]["id"]
        step_by_action = {
            (step.get("action"), step.get("target")): step
            for step in plan["steps"]
        }
        self.assertLess(step_by_action[("walk", door_id)]["t"], step_by_action[("exit", door_id)]["t"])
        self.assertLess(step_by_action[("exit", door_id)]["t"], step_by_action[("walk", weight_id)]["t"])
        self.assertLess(step_by_action[("walk", weight_id)]["t"], step_by_action[("pick_up", weight_id)]["t"])
        self.assertLess(step_by_action[("pick_up", weight_id)]["t"], step_by_action[("lift", weight_id)]["t"])


    def test_weight_approach_walk_keeps_its_semantic_target(self):
        for prop_type in ("dumbbell", "barbell"):
            with self.subTest(prop_type=prop_type):
                plan = two.coerce_plan({
                    "headline": "LIFT WEIGHTS",
                    "actors": [{"id": "you", "x": 0.3}],
                    "props": [{"id": "weight", "type": prop_type, "x": 0.72}],
                    "steps": [
                        {"t": 0.4, "actor": "you", "action": "walk", "target": "weight", "x": 0.50},
                        {"t": 1.4, "actor": "you", "action": "pick_up", "target": "weight"},
                        {"t": 2.3, "actor": "you", "action": "lift", "target": "weight"},
                    ],
                }, "go to the gym and lift weights")
                walk = next(step for step in plan["steps"]
                            if step.get("actor") == "you" and step.get("action") == "walk")
                self.assertEqual(walk.get("target"), "weight")
                self.assertAlmostEqual(walk["x"], 0.50)

    def test_hard_thing_boulder_uses_actor_push_not_detached_prop_lift(self):
        plan = two.coerce_plan({
            "headline": "WANTING THIS HARD THING",
            "actors": [{"id": "you", "x": 0.40}],
            "props": [{"id": "boulder1", "type": "boulder", "x": 0.75}],
            "steps": [
                {"t": 0.2, "actor": "you", "action": "walk", "x": 0.50},
                {"t": 2.5, "actor": "you", "action": "lift", "target": "boulder1"},
                {"t": 3.8, "prop": "boulder1", "action": "lift"},
            ],
        }, "And my wanting of this hard thing and the efforts and",
           enforce_semantics=False)
        boulder = next(prop for prop in plan["props"] if prop["type"] == "boulder")
        self.assertTrue(any(step.get("actor") == "you" and step.get("action") == "push"
                            and step.get("target") == boulder["id"] for step in plan["steps"]))
        self.assertFalse(any(step.get("prop") == boulder["id"] and
                             step.get("action") in {"lift", "drop"} for step in plan["steps"]))
        self.assertFalse(any(step.get("actor") == "you" and step.get("action") == "lift"
                             and step.get("target") == boulder["id"] for step in plan["steps"]))

    def test_single_workout_weight_is_reachable_after_the_approach(self):
        plan = two.coerce_plan({
            "headline": "WORKOUT",
            "actors": [{"id": "you", "x": 0.3}],
            "props": [{"id": "weight", "type": "dumbbell", "x": 0.72}],
            "steps": [{"t": 0.2, "actor": "you", "action": "reach", "target": "weight"}],
        }, "you go to the gym and lift weights")
        weight = next(prop for prop in plan["props"] if prop["type"] == "dumbbell")
        walk = next(step for step in plan["steps"] if step.get("actor") and step["action"] == "walk")
        pickup = next(step for step in plan["steps"] if step.get("actor") and step["action"] == "pick_up")
        self.assertAlmostEqual(weight["x"], 0.58)
        self.assertAlmostEqual(walk["x"], 0.50)
        self.assertLess(abs(weight["x"] - walk["x"]), 0.10)
        self.assertLess(walk["t"], pickup["t"])

    def test_staying_in_dialogue_prioritizes_a_door_over_a_phone(self):
        plan = two.coerce_plan({
            "headline": "FRIENDS ARE SAYING",
            "actors": [{"id": "you", "x": 0.34}],
            "props": [{"id": "phone", "type": "phone", "x": 0.78}],
            "steps": [{"t": 0.5, "prop": "phone", "action": "message"}],
        }, "all of my friends are saying why are you staying in")
        prop_types = [prop["type"] for prop in plan["props"]]
        self.assertIn("door", prop_types)
        self.assertIn("crowd", prop_types)
        self.assertNotIn("phone", prop_types)
        self.assertIn("open", [step.get("action") for step in plan["steps"]])

    def test_ordinary_dialogue_uses_verbatim_speech_bubble_text(self):
        plan = two.coerce_plan({
            "headline": "WHAT CAUSES DOUBT",
            "actors": [{"id": "you", "x": 0.34}],
            "props": [{"id": "phone", "type": "phone", "x": 0.78}],
            "steps": [{"t": 0.5, "prop": "phone", "action": "message"}],
        }, "What causes doubt? This is another reason.")
        bubble = next(prop for prop in plan["props"] if prop["type"] == "bubble")
        self.assertEqual(bubble["text"], "What causes doubt")
        self.assertIn("boulder", [prop["type"] for prop in plan["props"]])
        self.assertIn("show", [step.get("action") for step in plan["steps"]])


    def test_llm_authored_bubble_cannot_be_pushed_away_and_is_shown(self):
        plan = two.coerce_plan({
            "headline": "ISN'T JUST SOMEBODY",
            "actors": [{"id": "you", "x": 0.35}],
            "props": [{"id": "bubble", "type": "bubble", "x": 0.75, "text": "somebody on a video"}],
            "steps": [
                {"t": 0.3, "actor": "you", "action": "walk", "x": 0.5},
                {"t": 1.2, "actor": "you", "action": "push_away", "target": "bubble"},
                {"t": 2.0, "prop": "bubble", "action": "hide"},
            ],
        }, "isn't just somebody on a video", enforce_semantics=False)
        self.assertFalse(any(step.get("action") == "push_away" for step in plan["steps"]))
        self.assertTrue(any(step.get("prop") == "bubble" and step.get("action") == "show"
                            for step in plan["steps"]))
        self.assertTrue(any(step.get("actor") == "you" and step.get("action") == "raise_hand"
                            for step in plan["steps"]))
        self.assertTrue(two._has_story_action(plan))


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
    def test_workout_beat_uses_a_weight_and_acts_on_it(self):
        plan = two.fallback_plan("What does it matter if you miss your workout?")
        self.assertEqual(plan["props"][0]["type"], "dumbbell")
        self.assertTrue(any(step.get("action") == "walk" for step in plan["steps"]))
        self.assertTrue(two._has_story_action(plan))

    def test_effort_and_tradeoffs_get_a_physical_obstacle_and_goal(self):
        plan = two.fallback_plan("The efforts and sacrifices and trade-offs to get there")
        self.assertEqual([p["type"] for p in plan["props"]], ["boulder", "goal"])
        self.assertIn("push", [step.get("action") for step in plan["steps"]])
        self.assertNotIn("climb", [step.get("action") for step in plan["steps"]])
        self.assertFalse(any(step.get("action") in {"lift", "carry", "drop", "pick_up"}
                             for step in plan["steps"]))

    def test_turning_down_volume_becomes_a_physical_interaction(self):
        plan = two.fallback_plan("Turn down the volume on people who don't understand")
        self.assertEqual(plan["props"][0]["type"], "volume")
        self.assertIn("turn_down", [step.get("action") for step in plan["steps"]])
        self.assertTrue(two._has_story_action(plan))

    def test_missed_workout_does_not_lift_the_dumbbell(self):
        plan = two.coerce_plan({
            "headline": "MISS YOUR WORKOUT",
            "actors": [{"id": "you", "x": 0.3}],
            "props": [{"id": "weight", "type": "dumbbell", "x": 0.72}],
            "steps": [
                {"t": 0.2, "actor": "you", "action": "look", "target": "weight"},
                {"t": 1.2, "actor": "you", "action": "lift", "target": "weight"},
                {"t": 2.4, "actor": "you", "action": "drop", "target": "weight"},
            ],
        }, "what does it matter if you miss your workout?")
        self.assertIn("dumbbell", [prop["type"] for prop in plan["props"]])
        self.assertTrue(any(step.get("actor") and step["action"] == "walk"
                            and step.get("x") == 0.16 for step in plan["steps"]))
        self.assertFalse(any(step.get("target") == "weight" and
                             step.get("action") in {"reach", "pick_up", "lift", "carry", "drop"}
                             for step in plan["steps"]))

    def test_effort_and_wanting_scene_uses_separated_goal_and_obstacle(self):
        plan = two.coerce_plan({
            "headline": "WANTING THIS HARD THING",
            "actors": [{"id": "you", "x": 0.3}],
            "props": [
                {"id": "weight", "type": "dumbbell", "x": 0.72},
                {"id": "rock", "type": "boulder", "x": 0.6},
            ],
            "steps": [
                {"t": 0.3, "actor": "you", "action": "lift", "target": "weight"},
                {"t": 1.0, "actor": "you", "action": "push", "target": "rock"},
            ],
        }, "my wanting of this hard thing and the efforts")
        by_type = {prop["type"]: prop for prop in plan["props"]}
        self.assertIn("boulder", by_type)
        self.assertIn("goal", by_type)
        self.assertNotIn("dumbbell", by_type)
        self.assertGreater(abs(by_type["goal"]["x"] - by_type["boulder"]["x"]), 0.25)
        walks = [step for step in plan["steps"] if step.get("actor") and step["action"] == "walk"]
        self.assertLessEqual(len(walks), 1)
        self.assertTrue(any(step.get("action") == "push" for step in plan["steps"]))
        self.assertTrue(any(step.get("action") == "point" for step in plan["steps"]))
        self.assertFalse(any(step.get("action") in {"reach", "climb", "lift", "carry", "drop", "pick_up"}
                             for step in plan["steps"]))

    def test_tradeoff_scene_has_one_approach_and_separate_scales_and_goal(self):
        plan = two.coerce_plan({
            "headline": "SACRIFICES AND TRADE-OFFS",
            "actors": [{"id": "you", "x": 0.3}],
            "props": [
                {"id": "scales", "type": "scales", "x": 0.7},
                {"id": "goal", "type": "goal", "x": 0.8},
            ],
            "steps": [
                {"t": 0.2, "actor": "you", "action": "walk", "x": 0.72},
                {"t": 1.2, "actor": "you", "action": "carry", "target": "scales", "x": 0.62},
                {"t": 2.2, "actor": "you", "action": "reach", "target": "goal"},
            ],
        }, "sacrifices and trade-offs I'm making in order to get there")
        by_type = {prop["type"]: prop for prop in plan["props"]}
        self.assertIn("scales", by_type)
        self.assertIn("goal", by_type)
        self.assertGreater(abs(by_type["goal"]["x"] - by_type["scales"]["x"]), 0.25)
        walk_steps = [step for step in plan["steps"] if step.get("actor") and step["action"] == "walk"]
        self.assertEqual(len(walk_steps), 1)
        self.assertTrue(any(step.get("action") == "reach" and step.get("target") == "scales"
                            for step in plan["steps"]))
        self.assertFalse(any(step.get("action") == "carry" and step.get("target") == "scales"
                             for step in plan["steps"]))
        self.assertTrue(any(step.get("action") == "point" for step in plan["steps"]))
        self.assertAlmostEqual(next(step for step in plan["steps"]
                                    if step.get("actor") and step.get("action") == "walk")["x"], 0.30)

    def test_generic_gestures_are_not_accepted_as_storyboards(self):
        plan = two.coerce_plan({
            "headline": "WHAT DOES IT MATTER",
            "actors": [{"id": "you", "x": 0.3}],
            "props": [],
            "steps": [{"t": 0, "actor": "you", "action": "nod"},
                      {"t": 1, "actor": "you", "action": "turn"},
                      {"t": 2, "actor": "you", "action": "shake"}],
        }, "what does it matter if you miss your workout?")
        self.assertIsNotNone(plan)
        self.assertIn("dumbbell", [prop["type"] for prop in plan["props"]])
        self.assertTrue(any(step.get("action") == "walk" and step.get("x") is not None
                            for step in plan["steps"]))
        self.assertTrue(two._has_story_action(plan))
        raw_gestures = {"props": [], "steps": [
            {"actor": "you", "action": "nod"},
            {"actor": "you", "action": "turn"},
            {"actor": "you", "action": "shake"},
        ]}
        self.assertFalse(two._has_story_action(raw_gestures))

    def test_staying_in_with_friends_uses_a_door_not_a_phone(self):
        plan = two.fallback_plan("all of my friends are saying, why are you staying in")
        self.assertEqual([p["type"] for p in plan["props"]], ["door"])
        self.assertIn("open", [s.get("action") for s in plan["steps"]])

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


class TemplateContractTests(unittest.TestCase):
    def setUp(self):
        self.html = TEMPLATE.read_text(encoding="utf-8")

    @unittest.skipUnless(NODE, "needs node for JavaScript syntax validation")
    def test_inline_scene_javascript_parses(self):
        scripts = re.findall(r"<script>([\s\S]*?)</script>", self.html)
        self.assertEqual(len(scripts), 1, "expected one inline scene script")
        with tempfile.NamedTemporaryFile(mode="w", suffix=".js", encoding="utf-8") as script:
            script.write(scripts[0])
            script.flush()
            check = subprocess.run([NODE, "--check", script.name], capture_output=True, text=True)
        self.assertEqual(check.returncode, 0, check.stdout + check.stderr)

    def test_template_implements_every_actor_verb(self):
        body = self.html.split("const actionFns = {", 1)[1].split("const propFns = {", 1)[0]
        for verb in sorted(two.ACTOR_ACTIONS):
            self.assertRegex(body, rf"\n    {verb}\(", verb)

    def test_template_animates_generic_prop_visibility(self):
        body = self.html.split("const propFns = {", 1)[1].split("};", 1)[0]
        self.assertRegex(body, r"\n    show\(")
        self.assertRegex(body, r"\n    hide\(")
        self.assertIn("tl.fromTo(prop.g, {opacity: 0}", body)
        self.assertIn("tl.to(prop.g, {opacity: 0", body)

    def test_lifted_props_follow_the_solved_hand_position(self):
        self.assertIn("function armToHand(actor, side, localX, localY", self.html)
        self.assertIn("function propToHand(actor, prop, localX, localY", self.html)
        self.assertIn("localX * actor.scale * actorFacing(actor)", self.html)
        self.assertIn("const y = rootY + (pelvisY - 206 + localY) * actor.scale - num(prop.centerOffsetY, 0)", self.html)
        self.assertIn("function tweenGroundedPickup(", self.html)
        self.assertIn("const depth = 270", self.html)
        self.assertIn("const rootY = GROUND + crouchDepth", self.html)
        self.assertIn("armToHand(actor, side, localX, localY", self.html)
        self.assertIn("propToHand(actor, targetProp, handX, handY", self.html)
        self.assertIn("const centerOffsetY = (type === \"dumbbell\" || type === \"barbell\")", self.html)
        self.assertIn("const rawRootX = planned.rootX ?? actor.x ?? gsap.getProperty(actor.g, \"x\")", self.html)
        self.assertIn("const rawRootY = planned.rootY ?? actor.plannedRootY ?? actor.y ?? gsap.getProperty(actor.g, \"y\")", self.html)
        self.assertIn("const rawRootX = actor.x ?? gsap.getProperty(actor.g, \"x\")", self.html)
        self.assertIn("const rawRootY = actor.plannedRootY ?? actor.y ?? gsap.getProperty(actor.g, \"y\")", self.html)
        enter_body = self.html.split("    enter(actor, step, at, span) {", 1)[1].split("    look(actor", 1)[0]
        self.assertIn("tl.set(actor.g", enter_body)
        self.assertNotIn("gsap.set(actor.g", enter_body)

    def test_sequential_walks_use_the_planned_actor_endpoint(self):
        walk_body = self.html.split("    walk(actor, step, at, span) {", 1)[1].split("    jump(actor", 1)[0]
        self.assertIn("Number.isFinite(Number(actor.x))", walk_body)
        self.assertIn("Number(actor.x)", walk_body)
        self.assertIn("const distance = target - startX", walk_body)

    def test_sitting_uses_pelvis_compensation_to_keep_feet_planted(self):
        sit = self.html.split("    sit(actor, step, at, span) {", 1)[1].split(
            "    point(actor, step, at, span) {", 1
        )[0]
        self.assertIn("const plantedFootY = 206 - drop;", sit)
        self.assertEqual(sit.count("y: plantedFootY"), 2)
        self.assertIn('mode: "twoBone", profileMode: true', sit)
        self.assertIn("applyLegPoseFrame(actor, targets", sit)

    def test_semantic_props_have_dedicated_renderers_and_interactions(self):
        for prop in ("dumbbell", "barbell", "goal", "boulder", "crowd", "volume",
                     "gift", "scales", "stairs", "chair"):
            self.assertIn(f"function make{prop.capitalize()}", self.html)
        prop_body = self.html.split("const propFns = {", 1)[1]
        for action in ("turn_down", "turn_up", "lift", "drop"):
            self.assertIn(f"    {action}(", prop_body)

    def test_template_implements_every_prop_verb_and_type(self):
        body = self.html.split("const propFns = {", 1)[1]
        for verb in sorted(two.PROP_ACTIONS):
            self.assertRegex(body, rf"\n    {verb}\(", verb)
        for kind in sorted(two.PROP_TYPES):
            self.assertIn(f'make{kind.capitalize()}', self.html, kind)

    def test_idle_drift_rides_its_own_wrapper(self):
        drift = self.html.split("slow idle drift", 1)[1].split("});", 1)[0]
        self.assertIn("jointTween(actor.sway", drift)
        self.assertNotIn("joints.", drift)

    def test_walk_uses_side_profile_ik_world_locked_feet_and_arm_counter_swing(self):
        walk = self.html.split("walk(actor, step, at, span) {", 1)[1].split("jump(actor", 1)[0]
        self.assertIn("const worldFeet = {};", walk)
        self.assertIn("const swingSide = stepIndex % 2 === 0 ? \"R\" : \"L\";", walk)
        self.assertIn("const nextX = anchorX + worldDirection * 2 * halfStepDistance;", walk)
        self.assertIn("const lift = Math.sin(Math.PI * phase) * 34 * actor.scale;", walk)
        self.assertIn('mode: "twoBone", profileMode: true, swingSide', walk)
        self.assertIn("applyLegPoseFrame(actor, targets", walk)
        self.assertIn("const settleAt = at + duration;", walk)
        self.assertIn("tweenLegPose(actor, PROFILE_STANCE_FEET, 0, settleAt", walk)
        self.assertIn("actor.profileMode = true;", walk)
        self.assertIn("actor.dynamicMotion = true", walk)
        self.assertIn('const hipX = profileMode ? (side === "R" ? 12 : -12)', self.html)
        self.assertIn("R: {x: 12, y: 206}", self.html)
        self.assertIn("L: {x: -12, y: 206}", self.html)

    def test_shrug_uses_folded_forearms_and_full_body_motion(self):
        shrug = self.html.split("shrug(actor, step, at, span) {", 1)[1].split("nod(actor", 1)[0]
        self.assertIn('armTo(actor, "R", -118, -76', shrug)
        self.assertIn('armTo(actor, "L", 118, 76', shrug)
        self.assertIn('shrug:     {direction: "face", strength: 0.6}', self.html)
        self.assertNotIn("addWeightShift", shrug)
        self.assertIn("actor.joints.torso", shrug)
        self.assertNotIn("actor.g", shrug)
        self.assertNotIn("actor.joints.thighR", shrug)

    def test_arm_rig_uses_continuous_strokes_without_bead_like_joints(self):
        limb = self.html.split('const limb = (x, y, upper, lower, width, kind = "arm") => {', 1)[1].split("const armR", 1)[0]
        self.assertIn('"stroke-linecap": "round"', limb)
        self.assertNotIn('r: 9, fill: INK', limb)
        self.assertNotIn('r: 10, fill: INK', limb)

    def test_character_has_a_clothed_silhouette_face_hands_and_shoes(self):
        self.assertIn('const jacket = el("path"', self.html)
        self.assertIn('fill: "#29445c"', self.html)
        self.assertIn('head.appendChild(el("ellipse"', self.html)
        self.assertIn('hand.appendChild(el("path"', self.html)
        self.assertIn('const shoePath = mirror > 0', self.html)
        self.assertIn('stroke: "#23384b"', self.html)

    def test_character_parts_use_their_actual_joint_origins(self):
        self.assertIn('const torso = el("g", {transform: "rotate(0 0 0)"});', self.html)
        self.assertIn('const head = el("g", {transform: "rotate(0 0 0)"});', self.html)
        self.assertIn('const root = el("g", {transform: "rotate(0 0 0)"});', self.html)
        self.assertIn('const joint = el("g", {transform: "rotate(0 0 0)"});', self.html)
        self.assertNotIn(".joint.pivot-bottom", self.html)
        self.assertNotIn(".joint.pivot-elbow", self.html)

    def test_articulated_parts_use_local_socket_pivots(self):
        self.assertIn('return `translate(${state.x} ${state.y}) rotate(${state.rotation} 0 0) scale(1 ${state.sy})`;', self.html)
        self.assertIn('node.setAttribute("transform", jointTransform(state));', self.html)
        self.assertIn("sy: 1", self.html)
        self.assertIn("proxyVars.onUpdate = () => {", self.html)
        self.assertIn("node.__jointState = state;", self.html)
        self.assertIn("function solveArmPose(side, requestedX, requestedY, profileMode = false)", self.html)
        self.assertIn("function actorFacing(actor)", self.html)
        self.assertIn("R: {x: 48, y: -20}", self.html)
        self.assertIn('overwhelm: {mode: "authored"}', self.html)
        self.assertIn('actionFns.kneel(actor, {...step, leanAway: true, holdLow: true}, at, span)', self.html)
        self.assertIn('press(prop, step, at, span)', self.html)
        self.assertIn('const gap = Math.abs(prop.x - actor.x);', self.html)
        self.assertIn('const travel = clamp(gap - 235, 0, 220);', self.html)
        self.assertIn('const endX = clamp(prop.x + direction * travel, 210, W - 210);', self.html)
        self.assertIn("R: {x: 44, y: -280}", self.html)
        self.assertIn("const scaleHandleX = targetProp.x - 55;", self.html)
        self.assertIn("g.__figures = figures", self.html)
        self.assertIn("const supportPose = solveArmPose(supportSide, localX, localY, true)", self.html)
        self.assertIn("progress: step.holdLow ? 0.78 : 0.28", self.html)
        self.assertIn('prop.type === "scales" && prop.balance', self.html)
        self.assertIn('if (targetProp?.type === "scales")', self.html)
        self.assertIn('kneel:     {mode: "authored"}', self.html)
        self.assertIn('tspan.setAttribute("textLength", "920")', self.html)
        push_body = self.html.split("    push(actor, step, at, span) {", 1)[1].split("    pull(actor", 1)[0]
        pull_body = self.html.split("    pull(actor, step, at, span) {", 1)[1].split("    shrug(actor", 1)[0]
        self.assertIn('schedulePhysicalContact(actor, step, at, span, "push")', push_body)
        self.assertIn('schedulePhysicalContact(actor, step, at, span, "pull")', pull_body)
        self.assertIn("function schedulePhysicalContact(", self.html)
        self.assertIn("function solveInteractionArmPose(", self.html)
        self.assertIn("InteractionPhysics.solveTwoBoneIK", self.html)
        self.assertIn("registerInteractionTelemetry(actor, step, at, span, rootStart)", self.html)
        self.assertIn("const footAnchors = {", self.html)
        self.assertIn("const maxReach = upper + lower - 8;", self.html)
        self.assertIn("const along = (upper * upper - lower * lower + distance * distance) / (2 * distance);", self.html)
        self.assertIn("jointTween(actor.joints[", self.html)
        self.assertIn("function jointTransform(state)", self.html)
        self.assertNotIn("options.onUpdate = ", self.html)
        self.assertIn("function solveLegPose(side, target, pelvisAngle = 0, pelvisX = 0, pelvisY = 0, options = {})", self.html)
        self.assertIn("function tweenLegPose(actor, targets, pelvisAngle, at, span", self.html)
        self.assertIn("foot: -(pelvisAngle + thigh + shin)", self.html)
        self.assertIn('const baseKneeOffset = profileMode ? 0 : (side === "R" ? 10 : -10);', self.html)
        self.assertIn("const loadKneeShift = Math.max(-6, Math.min(6, pelvisX * 0.55));", self.html)
        self.assertIn("const kneeOffset = baseKneeOffset + loadKneeShift;", self.html)
        self.assertIn("thighScale:", self.html)
        self.assertIn("shinScale:", self.html)
        self.assertIn("sy: pose.thighScale", self.html)
        self.assertIn("sy: pose.shinScale", self.html)
        self.assertIn("sway.appendChild(wrap);", self.html)

    def test_pointing_targets_the_object_and_keeps_a_small_elbow_bend(self):
        point = self.html.split("point(actor, step, at, span) {", 1)[1].split("push(actor", 1)[0]
        self.assertIn("Math.abs(target - actor.x) < actor.scale * 70", point)
        self.assertIn("const localX = (target - actor.x) / (actor.scale * facing);", point)
        self.assertIn("solveArmPose(side, localX, -230, actor.profileMode)", point)
        self.assertIn("armTo(actor, side, pose.shoulder, pose.elbow", point)

    def test_look_and_think_use_reachable_hand_positions(self):
        look = self.html.split("look(actor, step, at, span) {", 1)[1].split("think(actor", 1)[0]
        think = self.html.split("think(actor, step, at, span) {", 1)[1].split("exit(actor", 1)[0]
        self.assertIn("rotation: localDirection * 22", look)
        self.assertIn("const held = actor.carryingPropId", look)
        self.assertNotIn("solveArmPose", look)
        self.assertIn("solveArmPose(side, targetX, -200, actor.profileMode)", think)
        self.assertIn('look:      {direction: "target", strength: 0.65, torsoBalance: true}', self.html)
        self.assertIn('think:     {direction: "face", strength: 0.55, torsoBalance: true}', self.html)
        self.assertNotIn("actor.g", look)
        self.assertNotIn("actor.g", think)
        self.assertNotIn("actor.joints.thighR", look)

    def test_feet_have_their_own_pivot(self):
        self.assertIn("footR", self.html)
        self.assertIn('const foot = el("g", {transform: "rotate(0 0 0)"});', self.html)
        self.assertIn("function solveLegPose(side, target, pelvisAngle = 0, pelvisX = 0, pelvisY = 0, options = {})", self.html)
        self.assertIn("pose.foot", self.html)
        self.assertIn("sway.appendChild(wrap);", self.html)
        self.assertIn("const STANCE_FEET", self.html)

    def test_shoulders_are_anchored_at_the_torso_edges(self):
        self.assertIn("const armR = limb(30, -164, 88, 76, 17);", self.html)
        self.assertIn("const armL = limb(-30, -164, 88, 76, 17);", self.html)

    def test_pointing_uses_a_near_side_arm_and_bent_elbow(self):
        point = self.html.split("point(actor, step, at, span) {", 1)[1].split("push(actor", 1)[0]
        self.assertIn('const side = localX >= 0 ? "R" : "L";', point)
        self.assertIn("solveArmPose(side, localX, -230, actor.profileMode)", point)
        self.assertNotIn("rotation: 0", point)

    def test_global_leg_physics_profiles_cover_every_actor_action(self):
        profiles = self.html.split("const LEG_PHYSICS_PROFILES", 1)[1].split("function legLoadDirection", 1)[0]
        for action in ("stand", "idle", "walk", "exit", "jump", "point", "push", "pull", "kneel", "sit", "shrug",
                       "nod", "shake", "slump", "raise_hand", "turn", "enter", "look", "think"):
            with self.subTest(action=action):
                self.assertRegex(profiles, rf"\b{action}:")
        dispatch = self.html.split("const steps =", 1)[1].split("});", 1)[0]
        self.assertIn("applyGlobalLegPhysics(actor, step, at, span, rootStart);", dispatch)
        self.assertIn("const profile = LEG_PHYSICS_PROFILES[action] || {direction: \"face\", strength: 0.22};", self.html)
        self.assertIn("function solveLegPose(side, target, pelvisAngle = 0, pelvisX = 0, pelvisY = 0, options = {})", self.html)
        self.assertIn("const baseKneeOffset = profileMode ? 0 : (side === \"R\" ? 10 : -10);", self.html)
        self.assertIn("const loadKneeShift = Math.max(-6, Math.min(6, pelvisX * 0.55));", self.html)
        self.assertIn("const kneeOffset = baseKneeOffset + loadKneeShift;", self.html)
        self.assertIn("thighScale:", self.html)
        self.assertIn("shinScale:", self.html)
        self.assertIn("sy: pose.thighScale", self.html)
        self.assertIn("sy: pose.shinScale", self.html)
        self.assertIn("const rootAware = profile.rootAware !== false;", self.html)
        self.assertIn("actor.x - rootStart.x", self.html)
        self.assertIn("actor.y - rootStart.y", self.html)
        self.assertIn('enter:     {direction: "face", strength: 0.28, rootAware: false}', self.html)
        self.assertIn("rootDX / (actor.scale * facing)", self.html)
        self.assertIn("rootDY / actor.scale", self.html)
        self.assertNotIn("addWeightShift", self.html)
        self.assertNotIn("requestedKneeDirection", self.html)

    def test_stationary_gestures_keep_the_root_and_feet_planted(self):
        boundaries = {
            "nod": "shake",
            "shake": "slump",
            "slump": "raise_hand",
            "turn": "idle",
            "look": "think",
            "think": "exit",
            "raise_hand": "turn",
        }
        for action, following in boundaries.items():
            body = self.html.split(action + "(actor, step, at, span) {", 1)[1].split(following + "(actor", 1)[0]
            with self.subTest(action=action):
                self.assertNotIn("actor.g", body)
        self.assertIn("applyGlobalLegPhysics(actor, step, at, span, rootStart);", self.html)
        self.assertIn("tweenLegPose(actor, targets, pelvisAngle", self.html)
        self.assertIn("function solveLegPose(side, target, pelvisAngle = 0, pelvisX = 0, pelvisY = 0, options = {})", self.html)
        self.assertIn("sway.appendChild(wrap);", self.html)
        self.assertNotIn("hip.appendChild(wrap);", self.html)
        self.assertIn("R: {x: 22, y: 193}", self.html)
        self.assertIn("L: {x: -22, y: 193}", self.html)
        self.assertIn('const hip = el("g", {transform: "translate(0,-206)"});', self.html)

    def test_template_never_injects_plan_text_as_markup(self):
        self.assertNotIn("innerHTML", self.html)
        self.assertNotIn("insertAdjacentHTML", self.html)


class SpecTests(unittest.TestCase):
    def test_scene_spec_carries_the_beat_length(self):
        plan = two.fallback_plan("you stay in the room")
        spec = two.scene_spec(beat("you stay in the room", 2.0, 6.5), plan, "#0d1724", "#f3c56b")
        self.assertEqual(spec["duration"], 4.5)
        self.assertEqual(spec["actorRig"], "third-party")
        self.assertIs(spec["plan"], plan)
        self.assertEqual(spec["headline"], plan["headline"])


class ShortPipelineTests(unittest.TestCase):
    def test_dry_run_defaults_to_2d_plans(self):
        with tempfile.TemporaryDirectory() as tmp:
            pick = Path(tmp) / "pick.json"
            pick.write_text(json.dumps({"start": 5.5, "end": 17.0, "duration": 11.5}))
            args = argparse.Namespace(pick=str(pick), words=str(ROOT / "tests/fixtures/anim_nim_words.json"),
                                      audio="", out=str(Path(tmp) / "out.mp4"), work_dir=str(Path(tmp) / "w"),
                                      beat_seconds=4.5, mode="2d", no_llm=True, dry_run=True)
            self.assertEqual(short.run(args), 0)
            plan = json.loads((Path(tmp) / "w" / "short_plan.json").read_text())
        self.assertEqual(plan["planner"], "2d-rules")
        self.assertGreaterEqual(len(plan["beats"]), 1)
        for entry in plan["beats"]:
            self.assertEqual(entry["renderer"], "2d")
            self.assertEqual(entry["scene_spec"]["duration"], round(entry["end"] - entry["start"], 3))
            self.assertTrue(entry["plan"]["steps"])


@unittest.skipUnless(NODE and PLAYWRIGHT, "needs node and playwright chromium")
class WalkRuntimeTests(unittest.TestCase):
    def test_walk_uses_distance_driven_opposed_legs_and_counter_swing_arms(self):
        spec = {"duration": 4.5, "actorRig": "third-party", "headline": "YOU GO",
                "plan": {"headline": "YOU GO", "actors": [{"id": "you", "x": 0.3}],
                         "props": [{"id": "door", "type": "door", "x": 0.8}],
                         "steps": [{"t": 0.3, "actor": "you", "action": "walk", "x": 0.7}],
                         "labels": []}}
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp) / "work"
            anim.prepare(TEMPLATE, spec, 4.5, work)
            script = r"""
const path = require("path");
const {chromium} = require(process.argv[1]);
(async () => {
  const browser = await chromium.launch();
  const page = await browser.newPage({viewport: {width: 1080, height: 1920}});
  page.on("pageerror", (error) => console.error("PAGEERROR:", error.stack || error));
  page.on("console", (message) => {
    if (message.type() === "error") console.error("PAGECONSOLE:", message.text());
  });
  await page.goto("file://" + path.resolve(process.argv[2]));
  let sceneReady = false;
  for (let attempt = 0; attempt < 60 && !sceneReady; attempt++) {
    sceneReady = await page.evaluate(() => Boolean(window.__sceneReady));
    if (!sceneReady) await page.waitForTimeout(50);
  }
  if (!sceneReady) {
    const status = await page.evaluate(() => ({
      ready: Boolean(window.__sceneReady),
      hasGSAP: Boolean(window.gsap),
      sceneError: window.__scene2d?.sceneError || null,
    }));
    throw new Error("scene initialization did not complete: " + JSON.stringify(status));
  }
  const out = await page.evaluate(() => {
    const actor = window.__scene2d.actors[0], tl = window.__timelines.main;
    const sample = (time) => {
      tl.progress(0, true); tl.time(time);
      const bones = actor.renderer.skeleton.resolve(actor.pose).bones;
      const rootX = Number(gsap.getProperty(actor.g, "x"));
      const rootY = Number(gsap.getProperty(actor.g, "y"));
      const sway = actor.joints.sway.__jointState;
      const scale = actor.scale;
      const facing = actor.face >= 0 ? 1 : -1;
      const toStage = (point) => ({
        x: rootX + sway.x * scale + point.x * scale * facing,
        y: rootY + (sway.y - 206) * scale + point.y * scale,
      });
      return {
        x: rootX,
        thighR: actor.joints.thighR.__jointState.rotation,
        thighL: actor.joints.thighL.__jointState.rotation,
        armR: actor.joints.armR.__jointState.rotation,
        armL: actor.joints.armL.__jointState.rotation,
        kneeR: bones["thigh.R"].end.x - bones["thigh.R"].start.x,
        kneeL: bones["thigh.L"].end.x - bones["thigh.L"].start.x,
        ankleR: toStage(bones["shin.R"].end),
        ankleL: toStage(bones["shin.L"].end),
      };
    };
    return {
      gait: [sample(0.6), sample(0.8), sample(1.0), sample(1.1), sample(1.4), sample(1.6)],
      settled: sample(3.4),
    };
  });
  await browser.close(); process.stdout.write(JSON.stringify(out));
})().catch((error) => { console.error(error); process.exit(1); });
"""
            playwright = ROOT / "animation" / "kit" / "node_modules" / "playwright"
            run = subprocess.run(
                [NODE, "-e", script, str(playwright), str(work / "index.html")],
                capture_output=True, text=True)
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
            sample = json.loads(run.stdout)
        self.assertAlmostEqual(sample["settled"]["x"], 756, delta=2.0)
        gait = sample["gait"]
        self.assertGreater(max(frame["kneeR"] for frame in gait), 5,
                           "the right knee must bend forward during its swing phase")
        self.assertGreater(max(frame["kneeL"] for frame in gait), 5,
                           "the left knee must bend forward during its swing phase")
        arm_r = [frame["armR"] for frame in gait]
        arm_l = [frame["armL"] for frame in gait]
        self.assertGreater(max(arm_r) - min(arm_r), 20,
                           "the right arm must visibly counter-swing through the gait")
        self.assertGreater(max(arm_l) - min(arm_l), 20,
                           "the left arm must visibly counter-swing through the gait")
        self.assertGreater(max(abs(frame["kneeR"] - frame["kneeL"]) for frame in gait), 12,
                           "the stride must visibly separate the two legs")
        # During the first left-foot swing, the right foot must stay planted.
        right_stance_a, right_stance_b = gait[0]["ankleR"], gait[1]["ankleR"]
        left_swing_a, left_swing_b = gait[0]["ankleL"], gait[1]["ankleL"]
        self.assertLess(math.hypot(right_stance_b["x"] - right_stance_a["x"],
                                   right_stance_b["y"] - right_stance_a["y"]), 3.5,
                        "the right stance foot must remain locked in world space")
        self.assertGreater(math.hypot(left_swing_b["x"] - left_swing_a["x"],
                                      left_swing_b["y"] - left_swing_a["y"]), 24,
                           "the left swing foot must travel forward and lift")
        # The left foot plants through the next right-foot swing.
        left_stance_a, left_stance_b = gait[2]["ankleL"], gait[3]["ankleL"]
        right_swing_a, right_swing_b = gait[4]["ankleR"], gait[5]["ankleR"]
        self.assertLess(math.hypot(left_stance_b["x"] - left_stance_a["x"],
                                   left_stance_b["y"] - left_stance_a["y"]), 3.5,
                        "the left stance foot must remain locked in world space")
        self.assertGreater(math.hypot(right_swing_b["x"] - right_swing_a["x"],
                                      right_swing_b["y"] - right_swing_a["y"]), 24,
                           "the right swing foot must travel forward and lift")
        self.assertAlmostEqual(sample["settled"]["thighR"], 0, delta=3)
        self.assertAlmostEqual(sample["settled"]["thighL"], 0, delta=3)
        self.assertAlmostEqual(sample["settled"]["armR"], -9, delta=3)
        self.assertAlmostEqual(sample["settled"]["armL"], 9, delta=3)


@unittest.skipUnless(NODE and PLAYWRIGHT, "needs node and playwright chromium")
class SemanticActionRuntimeTests(unittest.TestCase):
    @unittest.skipUnless(NODE and PLAYWRIGHT, "needs Node and Playwright")
    def test_semantic_props_and_character_interactions_render_in_browser(self):
        props = [
            {"id": "weight", "type": "dumbbell", "x": 0.52},
            {"id": "bar", "type": "barbell", "x": 0.65},
            {"id": "goal", "type": "goal", "x": 0.82},
            {"id": "rock", "type": "boulder", "x": 0.58},
            {"id": "crowd", "type": "crowd", "x": 0.8},
            {"id": "volume", "type": "volume", "x": 0.7},
            {"id": "gift", "type": "gift", "x": 0.72},
            {"id": "scale", "type": "scales", "x": 0.62},
            {"id": "stairs", "type": "stairs", "x": 0.78},
            {"id": "chair", "type": "chair", "x": 0.70},
        ]
        spec = {
            "duration": 6.0,
            "actorRig": "third-party",
            "headline": "ACTIONS HAVE MEANING",
            "plan": {
                "headline": "ACTIONS HAVE MEANING",
                "actors": [{"id": "you", "x": 0.3}],
                "props": props,
                "steps": [
                    {"t": 0.2, "actor": "you", "action": "pick_up", "target": "weight"},
                    {"t": 0.8, "actor": "you", "action": "lift", "target": "weight"},
                    {"t": 1.4, "actor": "you", "action": "push", "target": "rock", "x": 0.62},
                    {"t": 2.1, "actor": "you", "action": "reach", "target": "volume"},
                    {"t": 2.7, "prop": "volume", "action": "turn_down"},
                    {"t": 3.2, "actor": "you", "action": "cover_ears", "target": "crowd"},
                    {"t": 4.0, "actor": "you", "action": "give", "target": "gift", "x": 0.88},
                    {"t": 4.8, "actor": "you", "action": "climb", "target": "stairs", "x": 0.82},
                    {"t": 5.3, "actor": "you", "action": "sit", "target": "chair"},
                ],
                "labels": [],
            },
        }
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp) / "work"
            anim.prepare(TEMPLATE, spec, 6.0, work)
            script = r"""
const path = require("path");
const {chromium} = require(process.argv[1]);
(async () => {
  const browser = await chromium.launch();
  const page = await browser.newPage({viewport: {width: 1080, height: 1920}});
  page.on("pageerror", (error) => console.error("PAGEERROR:", error.stack || error));
  page.on("console", (message) => {
    if (message.type() === "error") console.error("PAGECONSOLE:", message.text());
  });
  await page.goto("file://" + path.resolve(process.argv[2]));
  let ready = false;
  for (let attempt = 0; attempt < 80 && !ready; attempt++) {
    ready = await page.evaluate(() => Boolean(window.__sceneReady));
    if (!ready) await page.waitForTimeout(50);
  }
  if (!ready) throw new Error("semantic scene did not initialize");
  const result = await page.evaluate(() => {
    window.__timelines.main.time(5.6);
    return {
      error: window.__scene2d.sceneError,
      props: window.__scene2d.props.map((prop) => prop.type).sort(),
      actors: window.__scene2d.actors.length,
      sittingDrop: window.__scene2d.actors[0].joints.sway.__jointState.y,
      timeline: window.__timelines.main.time(),
    };
  });
  await browser.close();
  process.stdout.write(JSON.stringify(result));
})().catch((error) => { console.error(error); process.exit(1); });
"""
            playwright = ROOT / "animation" / "kit" / "node_modules" / "playwright"
            run = subprocess.run(
                [NODE, "-e", script, str(playwright), str(work / "index.html")],
                capture_output=True, text=True,
            )
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
            result = json.loads(run.stdout)
            self.assertIsNone(result["error"], result["error"])
            self.assertEqual(result["actors"], 1)
            self.assertEqual(len(result["props"]), len(props))
            self.assertIn("volume", result["props"])
            self.assertIn("chair", result["props"])
            self.assertGreater(result["sittingDrop"], 0)
            self.assertAlmostEqual(result["timeline"], 5.6, delta=0.02)


class GestureRuntimeTests(unittest.TestCase):
    def _sample_point(self, actor_x, target_x, action="point"):
        spec = {
            "duration": 4.5,
            "headline": "LOOK OVER THERE",
            "plan": {
                "headline": "LOOK OVER THERE",
                "actors": [{"id": "you", "x": actor_x}],
                "props": [{"id": "door", "type": "door", "x": target_x}],
                "steps": [{"t": 0.3, "actor": "you", "action": action, "x": target_x}],
                "labels": [],
            },
        }
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp) / "work"
            anim.prepare(TEMPLATE, spec, 4.5, work)
            script = r"""
const path = require("path");
const {chromium} = require(process.argv[1]);
(async () => {
  const browser = await chromium.launch();
  const page = await browser.newPage({viewport: {width: 1080, height: 1920}});
  page.on("pageerror", (error) => console.error("PAGEERROR:", error.stack || error));
  page.on("console", (message) => {
    if (message.type() === "error") console.error("PAGECONSOLE:", message.text());
  });
  await page.goto("file://" + path.resolve(process.argv[2]));
  let sceneReady = false;
  for (let attempt = 0; attempt < 60 && !sceneReady; attempt++) {
    sceneReady = await page.evaluate(() => Boolean(window.__sceneReady));
    if (!sceneReady) await page.waitForTimeout(50);
  }
  if (!sceneReady) {
    const status = await page.evaluate(() => ({
      ready: Boolean(window.__sceneReady),
      hasGSAP: Boolean(window.gsap),
      sceneError: window.__scene2d?.sceneError || null,
    }));
    throw new Error("scene initialization did not complete: " + JSON.stringify(status));
  }
  const out = await page.evaluate(() => {
    const tl = window.__timelines.main;
    const actor = window.__scene2d.actors[0];
    const svg = document.getElementById("stage");
    const vectorFor = (group) => {
      const line = group.querySelector("line");
      const p1 = svg.createSVGPoint();
      const p2 = svg.createSVGPoint();
      p1.x = line.x1.baseVal.value; p1.y = line.y1.baseVal.value;
      p2.x = line.x2.baseVal.value; p2.y = line.y2.baseVal.value;
      const matrix = line.getCTM();
      const a = p1.matrixTransform(matrix), b = p2.matrixTransform(matrix);
      return {dx: b.x - a.x, dy: b.y - a.y};
    };
    const angleFor = (node) => {
      const match = (node.getAttribute("transform") || "").match(/rotate\(\s*(-?[\d.]+)/);
      return match ? Number(match[1]) : 0;
    };
    const originFor = (node) => {
      const point = svg.createSVGPoint();
      point.x = 0; point.y = 0;
      const p = point.matrixTransform(node.getCTM());
      return {x: p.x, y: p.y};
    };
    const kneeFor = (node) => {
      const point = svg.createSVGPoint();
      point.x = 0; point.y = 0;
      const world = point.matrixTransform(node.getCTM());
      const local = world.matrixTransform(actor.joints.sway.getCTM().inverse());
      return {x: local.x, y: local.y};
    };
    const handClearance = (actor, side) => {
      const circle = actor.joints.head.querySelector("circle");
      const path = actor.joints["fore" + side].querySelector("path");
      const headPoint = svg.createSVGPoint();
      headPoint.x = circle.cx.baseVal.value; headPoint.y = circle.cy.baseVal.value;
      const center = headPoint.matrixTransform(circle.getCTM());
      const tip = svg.createSVGPoint();
      tip.x = 0; tip.y = 19;
      const fingertip = tip.matrixTransform(path.getCTM());
      const matrix = circle.getCTM();
      const radius = circle.r.baseVal.value * Math.hypot(matrix.a, matrix.b);
      return Math.hypot(fingertip.x - center.x, fingertip.y - center.y) - radius;
    };
    const sample = (time) => {
      tl.progress(0, true);
      tl.time(time);
      return {
        x: Number(gsap.getProperty(actor.g, "x")),
        y: Number(gsap.getProperty(actor.g, "y")),
        torso: angleFor(actor.joints.torso),
        head: angleFor(actor.joints.head),
        pelvis: actor.joints.sway.__jointState.rotation,
        pelvisX: actor.joints.sway.__jointState.x,
        pelvisY: actor.joints.sway.__jointState.y,
        thighR: actor.joints.thighR.__jointState.rotation,
        thighL: actor.joints.thighL.__jointState.rotation,
        thighScaleR: actor.joints.thighBoneR.__jointState.sy,
        thighScaleL: actor.joints.thighBoneL.__jointState.sy,
        shinScaleR: actor.joints.shinBoneR.__jointState.sy,
        shinScaleL: actor.joints.shinBoneL.__jointState.sy,
        armR: angleFor(actor.joints.armR),
        foreR: angleFor(actor.joints.foreR),
        armL: angleFor(actor.joints.armL),
        foreL: angleFor(actor.joints.foreL),
        upperR: vectorFor(actor.joints.armR),
        lowerR: vectorFor(actor.joints.foreR),
        upperL: vectorFor(actor.joints.armL),
        lowerL: vectorFor(actor.joints.foreL),
        rightFoot: originFor(actor.joints.footR),
        leftFoot: originFor(actor.joints.footL),
        kneeR: kneeFor(actor.joints.kneeWrapR),
        kneeL: kneeFor(actor.joints.kneeWrapL),
        handClearanceR: handClearance(actor, "R"),
        handClearanceL: handClearance(actor, "L"),
        interactionFootAnchors: actor.interactionFootAnchors || null,
      };
    };
    return {initial: sample(0.32), moving: sample(0.55), contact: sample(1.02), held: sample(2.0)};
  });
  await browser.close();
  process.stdout.write(JSON.stringify(out));
})().catch((error) => { console.error(error); process.exit(1); });
"""
            playwright = ROOT / "animation" / "kit" / "node_modules" / "playwright"
            run = subprocess.run(
                [NODE, "-e", script, str(playwright), str(work / "index.html")],
                capture_output=True, text=True,
            )
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
            return json.loads(run.stdout)

    def test_looking_at_an_object_turns_the_head_without_pointing_arms(self):
        for actor_x, target_x, direction in ((0.3, 0.8, 1), (0.7, 0.18, -1)):
            with self.subTest(direction=direction):
                sample = self._sample_point(actor_x, target_x, action="look")["held"]
                self.assertGreater(sample["head"] * direction, 10.0,
                                   "the head must turn toward the object's side")
                self.assertLess(abs(sample["armR"]), 28.0,
                                "looking must not raise the right arm into a pointing pose")
                self.assertLess(abs(sample["armL"]), 28.0,
                                "looking must not raise the left arm into a pointing pose")
                self.assertLess(abs(sample["foreR"]), 22.0)
                self.assertLess(abs(sample["foreL"]), 22.0)

    def test_right_and_left_points_bend_the_elbow_without_sliding_the_feet(self):
        for actor_x, target_x, side in ((0.3, 0.8, "R"), (0.7, 0.18, "L")):
            with self.subTest(side=side):
                samples = self._sample_point(actor_x, target_x)
                initial, moving, held = samples["initial"], samples["moving"], samples["held"]
                shoulder = moving[f"arm{side}"]
                elbow = held[f"fore{side}"]
                self.assertGreater(abs(shoulder), 45)
                self.assertGreater(abs(elbow), 20)
                self.assertLess(abs(elbow), 45)
                self.assertAlmostEqual(moving["x"], actor_x * 1080, delta=1.5)
                self.assertAlmostEqual(moving["y"], 1250, delta=1.5)
                self.assertGreater(abs(moving["torso"]), 1.5)
                self.assertGreater(abs(held["torso"]), 2)
                self.assertGreater(abs(held["pelvisX"]), 5)
                self.assertGreater(held["pelvisY"], 1)
                self.assertGreater(abs(held["pelvis"]), 0.5)
                self.assertGreater(
                    max(
                        abs(held[f"thighScale{side}"] - initial[f"thighScale{side}"]),
                        abs(held[f"shinScale{side}"] - initial[f"shinScale{side}"]),
                    ),
                    0.005,
                )
                knee_dx = held[f"knee{side}"]["x"] - initial[f"knee{side}"]["x"]
                knee_dy = held[f"knee{side}"]["y"] - initial[f"knee{side}"]["y"]
                self.assertGreater(
                    (knee_dx ** 2 + knee_dy ** 2) ** 0.5,
                    5.0,
                    "the planted-foot knee must articulate relative to the pelvis",
                )
                self.assertLess(
                    held[f"knee{side}"]["y"],
                    initial[f"knee{side}"]["y"] - 3.0,
                    "the loaded knee must flex toward the hip relative to the pelvis",
                )
                upper = held[f"upper{side}"]
                lower = held[f"lower{side}"]
                expected_dx_sign = 1 if target_x > actor_x else -1
                self.assertGreater(upper["dx"] * expected_dx_sign, 15, upper)
                self.assertLess(upper["dy"], -15, upper)
                self.assertGreater(lower["dx"] * expected_dx_sign, 15, lower)
                self.assertLess(abs(lower["dy"]), 45, lower)
                self.assertGreater(held[f"handClearance{side}"], 0)
                for foot in ("rightFoot", "leftFoot"):
                    self.assertAlmostEqual(moving[foot]["x"], held[foot]["x"], delta=4.0)
                    self.assertAlmostEqual(moving[foot]["y"], held[foot]["y"], delta=4.0)

    def test_push_and_pull_use_global_ik_without_sliding_planted_feet(self):
        for action, actor_x, target_x in (("push", 0.3, 0.8), ("pull", 0.7, 0.18)):
            with self.subTest(action=action):
                samples = self._sample_point(actor_x, target_x, action=action)
                initial, held = samples["initial"], samples["held"]
                self.assertGreater(abs(held["x"] - initial["x"]), 15)
                self.assertGreater(abs(held["pelvisX"]), 5)
                foot_origin = held["interactionFootAnchors"]
                self.assertIsNotNone(foot_origin, "interaction must capture planted feet at contact")
                for label, anchor in (("rightFoot", foot_origin["R"]), ("leftFoot", foot_origin["L"])):
                    self.assertAlmostEqual(anchor["x"], held[label]["x"], delta=5.0)
                    self.assertAlmostEqual(anchor["y"], held[label]["y"], delta=5.0)

    def test_thinking_hand_stays_outside_the_head(self):
        held = self._sample_point(0.34, 0.78, action="think")["held"]
        self.assertGreater(held["handClearanceR"], 3.0)



@unittest.skipUnless(NODE and PLAYWRIGHT, "needs node and playwright chromium")
class ThirdPartyRigRuntimeTests(unittest.TestCase):
    def _sample(self, action, actor_x=0.3, target_x=0.8):
        spec = {
            "duration": 4.5,
            "actorRig": "third-party",
            "headline": "THIRD-PARTY RIG",
            "plan": {
                "headline": "THIRD-PARTY RIG",
                "actors": [{"id": "you", "x": actor_x}],
                "props": [{"id": "door", "type": "door", "x": target_x}],
                "steps": [{"t": 0.3, "actor": "you", "action": action, "x": target_x}],
                "labels": [],
            },
        }
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp) / "work"
            anim.prepare(TEMPLATE, spec, 4.5, work)
            script = r"""
const path = require("path");
const {chromium} = require(process.argv[1]);
(async () => {
  const browser = await chromium.launch();
  const page = await browser.newPage({viewport: {width: 1080, height: 1920}});
  page.on("pageerror", (error) => console.error("PAGEERROR:", error.stack || error));
  page.on("console", (message) => {
    if (message.type() === "error") console.error("PAGECONSOLE:", message.text());
  });
  await page.goto("file://" + path.resolve(process.argv[2]));
  let sceneReady = false;
  for (let attempt = 0; attempt < 60 && !sceneReady; attempt++) {
    sceneReady = await page.evaluate(() => Boolean(window.__sceneReady));
    if (!sceneReady) await page.waitForTimeout(50);
  }
  if (!sceneReady) {
    const status = await page.evaluate(() => ({
      ready: Boolean(window.__sceneReady),
      hasGSAP: Boolean(window.gsap),
      sceneError: window.__scene2d?.sceneError || null,
    }));
    throw new Error("scene initialization did not complete: " + JSON.stringify(status));
  }
  const out = await page.evaluate(() => {
    const actor = window.__scene2d.actors[0];
    const tl = window.__timelines.main;
    const stage = document.getElementById("stage");
    const sample = (time) => {
      tl.progress(0, true);
      tl.time(time);
      const resolved = actor.renderer.skeleton.resolve(actor.pose);
      // The nested renderer's CTM stops at its own SVG viewport in Chromium.
      // Compose the outer actor translation and the renderer's scale explicitly
      // so push/pull tests compare true stage-space foot contacts.
      const sway = actor.joints.sway.__jointState;
      const rootX = Number(gsap.getProperty(actor.g, "x"));
      const rootY = Number(gsap.getProperty(actor.g, "y"));
      const scale = actor.scale;
      const facing = actor.profileMode && actor.face < 0 ? -1 : 1;
      const toStage = (p) => ({
        x: rootX + sway.x * scale + p.x * scale * facing,
        y: rootY + (sway.y - 206) * scale + p.y * scale,
      });
      const bones = resolved.bones;
      const hip = toStage({x: 0, y: 0});
      const hipR = toStage(bones["thigh.R"].start);
      const hipL = toStage(bones["thigh.L"].start);
      const kneeR = toStage(bones["thigh.R"].end);
      const kneeL = toStage(bones["thigh.L"].end);
      const shoulderR = toStage(bones["upperArm.R"].start);
      const shoulderL = toStage(bones["upperArm.L"].start);
      const chestEnd = toStage(bones.chest.end);
      const ankleR = toStage(bones["shin.R"].end);
      const ankleL = toStage(bones["shin.L"].end);
      const toeR = toStage(bones["foot.R"].end);
      const toeL = toStage(bones["foot.L"].end);
      return {
        rootX: Number(gsap.getProperty(actor.g, "x")),
        rootY: Number(gsap.getProperty(actor.g, "y")),
        face: actor.face,
        head: actor.joints.head.__jointState.rotation,
        pelvis: actor.joints.sway.__jointState.rotation,
        pelvisX: actor.joints.sway.__jointState.x,
        interactionFootAnchors: actor.interactionFootAnchors || null,
        kneeRelRY: kneeR.y - hip.y,
        kneeRelLY: kneeL.y - hip.y,
        kneeR, kneeL, ankleR, ankleL, toeR, toeL, hip, hipR, hipL,
        shoulderR, shoulderL, chestEnd,
        thighR: actor.joints.thighR.__jointState.rotation,
        thighL: actor.joints.thighL.__jointState.rotation,
        armR: actor.joints.armR.__jointState.rotation,
        armL: actor.joints.armL.__jointState.rotation,
        handR: toStage(bones["hand.R"].end), handL: toStage(bones["hand.L"].end),
        headCenter: toStage(bones.head.end),
      };
    };
    return {
      rig: actor.rig,
      engineVersion: window.StickFigureEngine.versionString(),
      boneCount: actor.renderer.skeleton.bones.length,
      before: sample(0.25),
      initial: sample(0.32),
      contact: sample(1.02),
      air: sample(0.65),
      jumpPose: sample(0.95),
      moving: sample(0.85),
      held: sample(2.0),
      settled: sample(3.5),
      sceneError: window.__scene2d.sceneError,
    };
  });
  await browser.close();
  process.stdout.write(JSON.stringify(out));
})().catch((error) => { console.error(error); process.exit(1); });
"""
            playwright = ROOT / "animation" / "kit" / "node_modules" / "playwright"
            run = subprocess.run(
                [NODE, "-e", script, str(playwright), str(work / "index.html")],
                capture_output=True, text=True,
            )
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
            return json.loads(run.stdout)

    def test_crowd_press_moves_inward_while_actor_recoils_without_sliding_feet(self):
        spec = {
            "duration": 4.5,
            "actorRig": "third-party",
            "headline": "BEING MULTIPLIED BY PEOPLE",
            "plan": {
                "headline": "BEING MULTIPLIED BY PEOPLE",
                "actors": [{"id": "you", "x": 0.22}],
                "props": [{"id": "crowd", "type": "crowd", "x": 0.62}],
                "steps": [
                    {"t": 0.15, "prop": "crowd", "action": "show"},
                    {"t": 0.90, "prop": "crowd", "action": "press"},
                    {"t": 1.15, "actor": "you", "action": "overwhelm", "target": "crowd"},
                ],
                "labels": [],
            },
        }
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp) / "work"
            anim.prepare(TEMPLATE, spec, 4.5, work)
            script = r"""
const path = require("path");
const {chromium} = require(process.argv[1]);
(async () => {
  const browser = await chromium.launch();
  const page = await browser.newPage({viewport: {width: 1080, height: 1920}});
  page.on("pageerror", (error) => console.error("PAGEERROR:", error.stack || error));
  page.on("console", (message) => {
    if (message.type() === "error") console.error("PAGECONSOLE:", message.text());
  });
  await page.goto("file://" + path.resolve(process.argv[2]));
  let ready = false;
  for (let attempt = 0; attempt < 80 && !ready; attempt++) {
    ready = await page.evaluate(() => Boolean(window.__sceneReady));
    if (!ready) await page.waitForTimeout(50);
  }
  if (!ready) throw new Error("crowd-pressure scene did not initialize");
  const result = await page.evaluate(() => {
    const actor = window.__scene2d.actors[0];
    const crowd = window.__scene2d.props.find((prop) => prop.id === "crowd");
    const tl = window.__timelines.main;
    const sample = (time) => {
      tl.progress(0, true);
      tl.time(time);
      const resolved = actor.renderer.skeleton.resolve(actor.pose);
      const sway = actor.joints.sway.__jointState;
      const rootX = Number(gsap.getProperty(actor.g, "x"));
      const rootY = Number(gsap.getProperty(actor.g, "y"));
      const toStage = (point) => ({
        x: rootX + sway.x * actor.scale + point.x * actor.scale,
        y: rootY + (sway.y - 206) * actor.scale + point.y * actor.scale,
      });
      return {
        crowdX: crowd.g.getCTM().e,
        rootY,
        torsoRotation: actor.joints.torso.__jointState.rotation,
        shoulderR: toStage(resolved.bones["upperArm.R"].start),
        shoulderL: toStage(resolved.bones["upperArm.L"].start),
        handR: toStage(resolved.bones["hand.R"].end),
        handL: toStage(resolved.bones["hand.L"].end),
        leftCrowdArm: Number(crowd.figures[0].__arms.left.line.getAttribute("x2")),
        ankleR: toStage(resolved.bones["shin.R"].end),
        ankleL: toStage(resolved.bones["shin.L"].end),
      };
    };
    return {
      before: sample(0.55),
      reaching: sample(1.05),
      pressed: sample(1.45),
      crouched: sample(1.80),
      held: sample(2.65),
      sceneError: window.__scene2d.sceneError,
    };
  });
  await browser.close();
  process.stdout.write(JSON.stringify(result));
})().catch((error) => { console.error(error); process.exit(1); });
"""
            playwright = ROOT / "animation" / "kit" / "node_modules" / "playwright"
            run = subprocess.run(
                [NODE, "-e", script, str(playwright), str(work / "index.html")],
                capture_output=True, text=True,
            )
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
            result = json.loads(run.stdout)
            self.assertIsNone(result["sceneError"], result["sceneError"])
            self.assertLess(result["pressed"]["crowdX"], result["before"]["crowdX"] - 140)
            self.assertLess(result["reaching"]["leftCrowdArm"], result["before"]["leftCrowdArm"] - 30,
                            "the nearest crowd member must reach toward the character")
            self.assertGreater(result["crouched"]["rootY"], result["held"]["rootY"] + 16,
                               "the recoil pulse must compress the body before it settles")
            self.assertGreater(result["crouched"]["rootY"], 1300)
            self.assertLess(result["held"]["torsoRotation"], -12.0)
            for side in ("R", "L"):
                self.assertLess(result["held"][f"hand{side}"]["y"],
                                result["held"][f"shoulder{side}"]["y"] - 24,
                                "the recoil must bring both hands up to guard the face")
            for foot in ("ankleR", "ankleL"):
                self.assertAlmostEqual(result["crouched"][foot]["x"],
                                       result["held"][foot]["x"], delta=5.0)
                self.assertAlmostEqual(result["crouched"][foot]["y"],
                                       result["held"][foot]["y"], delta=5.0)

    def test_internal_burden_follows_the_actor_during_a_grounded_crouch(self):
        spec = {
            "duration": 4.5,
            "actorRig": "third-party",
            "headline": "DOUBT ALREADY INSIDE",
            "plan": {
                "headline": "DOUBT ALREADY INSIDE",
                "actors": [{"id": "you", "x": 0.30}],
                "props": [{"id": "burden", "type": "boulder", "x": 0.40,
                           "y": 870, "scale": 0.62}],
                "steps": [
                    {"t": 0.15, "prop": "burden", "action": "show"},
                    {"t": 0.30, "actor": "you", "action": "kneel", "target": "burden"},
                ],
                "labels": [],
            },
        }
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp) / "work"
            anim.prepare(TEMPLATE, spec, 4.5, work)
            script = r"""
const path = require("path");
const {chromium} = require(process.argv[1]);
(async () => {
  const browser = await chromium.launch();
  const page = await browser.newPage({viewport: {width: 1080, height: 1920}});
  page.on("pageerror", (error) => console.error("PAGEERROR:", error.stack || error));
  page.on("console", (message) => {
    if (message.type() === "error") console.error("PAGECONSOLE:", message.text());
  });
  await page.goto("file://" + path.resolve(process.argv[2]));
  let ready = false;
  for (let attempt = 0; attempt < 80 && !ready; attempt++) {
    ready = await page.evaluate(() => Boolean(window.__sceneReady));
    if (!ready) await page.waitForTimeout(50);
  }
  if (!ready) throw new Error("internal-burden scene did not initialize");
  const result = await page.evaluate(() => {
    const actor = window.__scene2d.actors[0];
    const burden = window.__scene2d.props.find((prop) => prop.id === "burden");
    const tl = window.__timelines.main;
    const sample = (time) => {
      tl.progress(0, true);
      tl.time(time);
      return {
        actorY: Number(gsap.getProperty(actor.g, "y")),
        burdenY: burden.g.getCTM().f,
      };
    };
    return {
      before: sample(0.25),
      crouched: sample(0.95),
      settling: sample(1.30),
      recovered: sample(1.48),
      sceneError: window.__scene2d.sceneError,
    };
  });
  await browser.close();
  process.stdout.write(JSON.stringify(result));
})().catch((error) => { console.error(error); process.exit(1); });
"""
            playwright = ROOT / "animation" / "kit" / "node_modules" / "playwright"
            run = subprocess.run(
                [NODE, "-e", script, str(playwright), str(work / "index.html")],
                capture_output=True, text=True,
            )
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
            result = json.loads(run.stdout)
            self.assertIsNone(result["sceneError"], result["sceneError"])
            before = result["before"]
            crouched = result["crouched"]
            self.assertGreater(crouched["actorY"], before["actorY"] + 70,
                               "the crouch must lower the actor root")
            self.assertGreater(crouched["burdenY"], before["burdenY"] + 70,
                               f"the overhead burden must descend with the character: {result}")
            shoulderOffset = before["burdenY"] - before["actorY"]
            self.assertAlmostEqual(crouched["burdenY"] - crouched["actorY"],
                                   shoulderOffset, delta=3.0,
                                   msg="the burden must remain seated relative to the actor's shoulders")
            self.assertAlmostEqual(result["settling"]["burdenY"] - result["settling"]["actorY"],
                                   shoulderOffset, delta=3.0,
                                   msg="the burden must remain attached as the actor begins to rise")
            self.assertAlmostEqual(result["recovered"]["burdenY"] - result["recovered"]["actorY"],
                                   shoulderOffset, delta=3.0,
                                   msg="the burden must remain attached as the actor rises again")

    def test_pickup_and_lift_keep_dumbbell_on_the_solved_hand(self):
        spec = {
            "duration": 4.5,
            "actorRig": "third-party",
            "headline": "PICK UP THE WEIGHT",
            "plan": {
                "headline": "PICK UP THE WEIGHT",
                "actors": [{"id": "you", "x": 0.78}],
                "props": [{"id": "weight", "type": "dumbbell", "x": 0.82}],
                "steps": [
                    {"t": 0.4, "actor": "you", "action": "pick_up", "target": "weight"},
                    {"t": 2.6, "actor": "you", "action": "lift", "target": "weight"},
                ],
                "labels": [],
            },
        }
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp) / "work"
            anim.prepare(TEMPLATE, spec, 4.5, work)
            script = r"""
const path = require("path");
const {chromium} = require(process.argv[1]);
(async () => {
  const browser = await chromium.launch();
  const page = await browser.newPage({viewport: {width: 1080, height: 1920}});
  page.on("pageerror", (error) => console.error("PAGEERROR:", error.stack || error));
  page.on("console", (message) => {
    if (message.type() === "error") console.error("PAGECONSOLE:", message.text());
  });
  await page.goto("file://" + path.resolve(process.argv[2]));
  let ready = false;
  for (let attempt = 0; attempt < 80 && !ready; attempt++) {
    ready = await page.evaluate(() => Boolean(window.__sceneReady));
    if (!ready) await page.waitForTimeout(50);
  }
  if (!ready) throw new Error("pickup scene did not initialize");
  const result = await page.evaluate(() => {
    const actor = window.__scene2d.actors[0];
    const prop = window.__scene2d.props.find((item) => item.id === "weight");
    const tl = window.__timelines.main;
    const svg = document.getElementById("stage");
    const sample = (time) => {
      tl.progress(0, true);
      tl.time(time);
      const resolved = actor.renderer.skeleton.resolve(actor.pose);
      const sway = actor.joints.sway.__jointState;
      const rootX = Number(gsap.getProperty(actor.g, "x"));
      const rootY = Number(gsap.getProperty(actor.g, "y"));
      const scale = actor.scale;
      const toStage = (point) => ({
        x: rootX + sway.x * scale + point.x * scale,
        y: rootY + (sway.y - 206) * scale + point.y * scale,
      });
      const gripPoint = svg.createSVGPoint();
      gripPoint.x = 0;
      gripPoint.y = -44;
      const grip = gripPoint.matrixTransform(prop.g.getCTM());
      const hand = toStage(resolved.bones["hand.R"].start);
      return {
        rootY,
        hand,
        grip: {x: grip.x, y: grip.y},
        distance: Math.hypot(hand.x - grip.x, hand.y - grip.y),
      };
    };
    return {
      crouched: sample(0.85),
      carried: sample(2.0),
      lifted: sample(3.7),
    };
  });
  await browser.close();
  process.stdout.write(JSON.stringify(result));
})().catch((error) => { console.error(error); process.exit(1); });
"""
            playwright = ROOT / "animation" / "kit" / "node_modules" / "playwright"
            run = subprocess.run(
                [NODE, "-e", script, str(playwright), str(work / "index.html")],
                capture_output=True, text=True,
            )
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
            result = json.loads(run.stdout)
            self.assertGreater(result["crouched"]["rootY"], 1460,
                               "pickup must lower the body to floor level while keeping the feet planted")
            self.assertLess(result["carried"]["distance"], 15.0,
                            f"dumbbell must stay gripped after pickup: {result['carried']}")
            self.assertLess(result["lifted"]["distance"], 15.0,
                            f"dumbbell must follow the hand through the lift: {result['lifted']}")
            self.assertAlmostEqual(result["lifted"]["rootY"], 1250, delta=3.0)

    def test_weight_stays_in_hand_after_doorway_exit_and_gym_reentry(self):
        spec = {
            "duration": 5.0,
            "actorRig": "third-party",
            "headline": "LEAVE FOR THE GYM",
            "plan": {
                "headline": "LEAVE FOR THE GYM",
                "actors": [{"id": "you", "x": 0.24}],
                "props": [
                    {"id": "door", "type": "door", "x": 0.48},
                    {"id": "weight", "type": "dumbbell", "x": 0.82},
                ],
                "steps": [
                    {"t": 0.25, "actor": "you", "action": "walk", "target": "door", "x": 0.40},
                    {"t": 1.05, "prop": "door", "action": "open"},
                    {"t": 1.55, "actor": "you", "action": "exit", "target": "door", "x": 0.58},
                    {"t": 2.05, "actor": "you", "action": "enter", "x": 0.62},
                    {"t": 2.35, "actor": "you", "action": "walk", "target": "weight", "x": 0.78},
                    {"t": 2.95, "actor": "you", "action": "pick_up", "target": "weight"},
                    {"t": 3.60, "actor": "you", "action": "lift", "target": "weight"},
                ],
                "labels": [],
            },
        }
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp) / "work"
            anim.prepare(TEMPLATE, spec, 5.0, work)
            script = r"""
const path = require("path");
const {chromium} = require(process.argv[1]);
(async () => {
  const browser = await chromium.launch();
  const page = await browser.newPage({viewport: {width: 1080, height: 1920}});
  page.on("pageerror", (error) => console.error("PAGEERROR:", error.stack || error));
  page.on("console", (message) => {
    if (message.type() === "error") console.error("PAGECONSOLE:", message.text());
  });
  await page.goto("file://" + path.resolve(process.argv[2]));
  let ready = false;
  for (let attempt = 0; attempt < 80 && !ready; attempt++) {
    ready = await page.evaluate(() => Boolean(window.__sceneReady));
    if (!ready) await page.waitForTimeout(50);
  }
  if (!ready) throw new Error("doorway-to-gym scene did not initialize");
  const result = await page.evaluate(() => {
    const actor = window.__scene2d.actors[0];
    const prop = window.__scene2d.props.find((item) => item.id === "weight");
    const tl = window.__timelines.main;
    const svg = document.getElementById("stage");
    const sample = (time) => {
      tl.progress(0, true);
      tl.time(time);
      const resolved = actor.renderer.skeleton.resolve(actor.pose);
      const sway = actor.joints.sway.__jointState;
      const rootX = Number(gsap.getProperty(actor.g, "x"));
      const rootY = Number(gsap.getProperty(actor.g, "y"));
      const toStage = (point) => ({
        x: rootX + sway.x * actor.scale + point.x * actor.scale,
        y: rootY + (sway.y - 206) * actor.scale + point.y * actor.scale,
      });
      const gripPoint = svg.createSVGPoint();
      gripPoint.x = 0;
      gripPoint.y = -44;
      const grip = gripPoint.matrixTransform(prop.g.getCTM());
      const hand = toStage(resolved.bones["hand.R"].start);
      return {
        distance: Math.hypot(hand.x - grip.x, hand.y - grip.y),
        rootX,
        opacity: Number(gsap.getProperty(actor.g, "opacity")),
        propX: Number(gsap.getProperty(prop.g, "x")),
        propY: Number(gsap.getProperty(prop.g, "y")),
      };
    };
    return {carried: sample(3.45), lifted: sample(4.35)};
  });
  await browser.close();
  process.stdout.write(JSON.stringify(result));
})().catch((error) => { console.error(error); process.exit(1); });
"""
            playwright = ROOT / "animation" / "kit" / "node_modules" / "playwright"
            run = subprocess.run(
                [NODE, "-e", script, str(playwright), str(work / "index.html")],
                capture_output=True, text=True,
            )
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
            result = json.loads(run.stdout)
            self.assertGreater(result["carried"]["opacity"], 0.95, result["carried"])
            self.assertGreater(result["lifted"]["opacity"], 0.95, result["lifted"])
            self.assertLess(result["carried"]["distance"], 18.0,
                            f"weight must remain attached after the approach and pickup: {result['carried']}")
            self.assertLess(result["lifted"]["distance"], 18.0,
                            f"weight must remain attached through the lift after re-entry: {result['lifted']}")
            self.assertGreater(result["lifted"]["propY"], 0)
            self.assertGreater(result["lifted"]["rootX"], 650)



    def test_carried_dumbbell_stays_in_hand_while_free_arm_reaches_goal(self):
        spec = {
            "duration": 5.8,
            "actorRig": "third-party",
            "headline": "CARRY THE WEIGHT TO THE GOAL",
            "plan": {
                "headline": "CARRY THE WEIGHT TO THE GOAL",
                "actors": [{"id": "you", "x": 0.24}],
                "props": [
                    {"id": "weight", "type": "dumbbell", "x": 0.58},
                    {"id": "goal", "type": "goal", "x": 0.92},
                ],
                "steps": [
                    {"t": 0.25, "actor": "you", "action": "walk", "x": 0.45},
                    {"t": 1.15, "actor": "you", "action": "pick_up", "target": "weight"},
                    {"t": 2.00, "actor": "you", "action": "lift", "target": "weight"},
                    {"t": 2.85, "actor": "you", "action": "carry", "target": "weight"},
                    {"t": 3.55, "actor": "you", "action": "reach", "target": "goal"},
                    {"t": 4.35, "actor": "you", "action": "celebrate", "target": "goal"},
                ],
                "labels": [],
            },
        }
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp) / "work"
            anim.prepare(TEMPLATE, spec, 5.8, work)
            script = r"""
const path = require("path");
const {chromium} = require(process.argv[1]);
(async () => {
  const browser = await chromium.launch();
  const page = await browser.newPage({viewport: {width: 1080, height: 1920}});
  page.on("pageerror", (error) => console.error("PAGEERROR:", error.stack || error));
  page.on("console", (message) => {
    if (message.type() === "error") console.error("PAGECONSOLE:", message.text());
  });
  await page.goto("file://" + path.resolve(process.argv[2]));
  let ready = false;
  for (let attempt = 0; attempt < 80 && !ready; attempt++) {
    ready = await page.evaluate(() => Boolean(window.__sceneReady));
    if (!ready) await page.waitForTimeout(50);
  }
  if (!ready) throw new Error("carry-and-reach scene did not initialize");
  const result = await page.evaluate(() => {
    const actor = window.__scene2d.actors[0];
    const prop = window.__scene2d.props.find((item) => item.id === "weight");
    const tl = window.__timelines.main;
    const svg = document.getElementById("stage");
    const sample = (time) => {
      tl.progress(0, true);
      tl.time(time);
      const resolved = actor.renderer.skeleton.resolve(actor.pose);
      const sway = actor.joints.sway.__jointState;
      const rootX = Number(gsap.getProperty(actor.g, "x"));
      const rootY = Number(gsap.getProperty(actor.g, "y"));
      const toStage = (point) => ({
        x: rootX + sway.x * actor.scale + point.x * actor.scale,
        y: rootY + (sway.y - 206) * actor.scale + point.y * actor.scale,
      });
      const gripPoint = svg.createSVGPoint();
      gripPoint.x = 0;
      gripPoint.y = -44;
      const grip = gripPoint.matrixTransform(prop.g.getCTM());
      const handR = toStage(resolved.bones["hand.R"].start);
      const handL = toStage(resolved.bones["hand.L"].start);
      return {
        rootX,
        grip: {x: grip.x, y: grip.y},
        handR,
        handL,
        distance: Math.hypot(handR.x - grip.x, handR.y - grip.y),
      };
    };
    return {
      carried: sample(3.30),
      reaching: sample(4.00),
      celebrating: sample(5.10),
    };
  });
  await browser.close();
  process.stdout.write(JSON.stringify(result));
})().catch((error) => { console.error(error); process.exit(1); });
"""
            playwright = ROOT / "animation" / "kit" / "node_modules" / "playwright"
            run = subprocess.run(
                [NODE, "-e", script, str(playwright), str(work / "index.html")],
                capture_output=True, text=True,
            )
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
            result = json.loads(run.stdout)
            for phase in ("carried", "reaching", "celebrating"):
                self.assertLess(result[phase]["distance"], 12.0,
                                f"weight detached during {phase}: {result[phase]}")
                grip_dx = result[phase]["grip"]["x"] - result[phase]["rootX"]
                self.assertGreater(grip_dx, 35,
                                   f"held weight must stay beside the carrying hand: {result[phase]}")
                self.assertLess(grip_dx, 100,
                                f"carry hand must stay down at the hip, not up by the head: {result[phase]}")
                self.assertGreater(result[phase]["grip"]["y"], 850,
                                   f"carried weight should remain below shoulder height: {result[phase]}")
            self.assertGreater(result["reaching"]["handL"]["x"],
                               result["carried"]["handL"]["x"] + 20,
                               "the free hand must reach toward the goal while the other hand carries")
            self.assertLess(result["celebrating"]["handL"]["y"],
                            result["reaching"]["handL"]["y"] - 20,
                            "the free hand must celebrate without releasing the weight")

    def test_third_party_skeleton_is_driven_by_global_ik(self):
        sample = self._sample("point")
        self.assertIsNone(sample["sceneError"], sample["sceneError"])
        self.assertEqual(sample["rig"], "third-party")
        self.assertIn("StickFigure-Animation-Engine", sample["engineVersion"])
        self.assertGreaterEqual(sample["boneCount"], 18)
        rest = sample["before"]
        self.assertLess(rest["hipL"]["x"], rest["hipR"]["x"] - 20,
                        "the hips must be horizontally separated, not stacked vertically")
        self.assertAlmostEqual(rest["hipL"]["y"], rest["hipR"]["y"], delta=1.0)
        initial, held = sample["initial"], sample["held"]
        self.assertLess(math.hypot(held["ankleR"]["x"] - initial["ankleR"]["x"],
                                   held["ankleR"]["y"] - initial["ankleR"]["y"]), 4.5)
        self.assertLess(math.hypot(held["ankleL"]["x"] - initial["ankleL"]["x"],
                                   held["ankleL"]["y"] - initial["ankleL"]["y"]), 4.5)
        self.assertLess(held["kneeRelRY"], initial["kneeRelRY"] - 3.0)
        self.assertGreater(abs(held["pelvisX"]), 5.0)

    def test_third_party_arm_sockets_attach_at_the_shoulder_line(self):
        front = self._sample("point")["before"]
        profile = self._sample("walk")["moving"]
        for label, sample in (("front", front), ("profile", profile)):
            with self.subTest(mode=label):
                self.assertAlmostEqual(sample["shoulderR"]["y"], sample["chestEnd"]["y"], delta=5.0,
                                       msg="right arm must start at the chest endpoint")
                self.assertAlmostEqual(sample["shoulderL"]["y"], sample["chestEnd"]["y"], delta=5.0,
                                       msg="left arm must start at the chest endpoint")
                self.assertGreater(abs(sample["shoulderR"]["x"] - sample["shoulderL"]["x"]), 12.0,
                                   "both shoulders must stay on separate sides of the torso")

    def test_third_party_boulder_push_moves_the_obstacle(self):
        spec = {
            "duration": 4.5,
            "actorRig": "third-party",
            "headline": "PUSH THE HARD THING",
            "plan": {
                "headline": "PUSH THE HARD THING",
                "actors": [{"id": "you", "x": 0.28}],
                "props": [{"id": "rock", "type": "boulder", "x": 0.62}],
                "steps": [
                    {"t": 0.15, "prop": "rock", "action": "show"},
                    {"t": 0.30, "actor": "you", "action": "walk", "x": 0.38},
                    {"t": 1.45, "actor": "you", "action": "push", "target": "rock"},
                ],
                "labels": [],
            },
        }
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp) / "work"
            anim.prepare(TEMPLATE, spec, 4.5, work)
            script = r"""
const path = require("path");
const {chromium} = require(process.argv[1]);
(async () => {
  const browser = await chromium.launch();
  const page = await browser.newPage({viewport: {width: 1080, height: 1920}});
  page.on("pageerror", (error) => console.error("PAGEERROR:", error.stack || error));
  await page.goto("file://" + path.resolve(process.argv[2]));
  let ready = false;
  for (let attempt = 0; attempt < 80 && !ready; attempt++) {
    ready = await page.evaluate(() => Boolean(window.__sceneReady));
    if (!ready) await page.waitForTimeout(50);
  }
  if (!ready) throw new Error("boulder-push scene did not initialize");
  const result = await page.evaluate(() => {
    const actor = window.__scene2d.actors[0];
    const rock = window.__scene2d.props.find((prop) => prop.id === "rock");
    const tl = window.__timelines.main;
    const sample = (time) => {
      tl.progress(0, true);
      tl.time(time);
      const resolved = actor.renderer.skeleton.resolve(actor.pose);
      const sway = actor.joints.sway.__jointState;
      const rootX = Number(gsap.getProperty(actor.g, "x"));
      const toStage = (point) => ({
        x: rootX + sway.x * actor.scale + point.x * actor.scale,
        y: Number(gsap.getProperty(actor.g, "y")) +
           (sway.y - 206) * actor.scale + point.y * actor.scale,
      });
      return {
        rockX: rock.g.getCTM().e,
        handR: toStage(resolved.bones["hand.R"].end),
        handL: toStage(resolved.bones["hand.L"].end),
        sceneError: window.__scene2d.sceneError,
      };
    };
    return {
      before: sample(1.25),
      pushing: sample(2.40),
      settled: sample(3.40),
    };
  });
  await browser.close();
  process.stdout.write(JSON.stringify(result));
})().catch((error) => { console.error(error); process.exit(1); });
"""
            playwright = ROOT / "animation" / "kit" / "node_modules" / "playwright"
            run = subprocess.run(
                [NODE, "-e", script, str(playwright), str(work / "index.html")],
                capture_output=True, text=True,
            )
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
            result = json.loads(run.stdout)
            self.assertIsNone(result["before"]["sceneError"], result["before"]["sceneError"])
            self.assertGreater(result["settled"]["rockX"], result["before"]["rockX"] + 80,
                               "the boulder itself must translate when the actor pushes it")
            self.assertGreater(result["pushing"]["handR"]["x"], result["before"]["handR"]["x"] + 25,
                               "the actor's hands must move into the boulder contact position")
            self.assertGreater(result["pushing"]["handL"]["x"], result["before"]["handL"]["x"] + 25,
                               "both hands must participate in the push")
    def test_third_party_push_and_pull_keep_both_feet_planted(self):
        for action, actor_x, target_x in (("push", 0.3, 0.8), ("pull", 0.7, 0.18)):
            with self.subTest(action=action):
                sample = self._sample(action, actor_x, target_x)
                initial, held = sample["initial"], sample["held"]
                self.assertEqual(sample["rig"], "third-party")
                self.assertGreater(abs(held["rootX"] - initial["rootX"]), 15)
                foot_origin = held["interactionFootAnchors"]
                self.assertIsNotNone(foot_origin, "interaction must capture planted feet at contact")
                for side, foot in (("R", "ankleR"), ("L", "ankleL")):
                    self.assertLess(
                        math.hypot(held[foot]["x"] - foot_origin[side]["x"],
                                   held[foot]["y"] - foot_origin[side]["y"]),
                        5.0,
                        f"{action} moved {foot}: {foot_origin[side]} -> {held[foot]}",
                    )

    def test_turn_keeps_third_party_ik_side_channels_stable(self):
        sample = self._sample("turn")
        initial, held = sample["initial"], sample["held"]
        self.assertEqual(sample["rig"], "third-party")
        self.assertEqual(held["face"], -1)
        self.assertLess(held["head"], -10)
        for foot in ("ankleR", "ankleL"):
            self.assertLess(
                math.hypot(held[foot]["x"] - initial[foot]["x"],
                           held[foot]["y"] - initial[foot]["y"]),
                4.5,
            )

    def test_third_party_walk_keeps_both_knees_on_the_same_forward_axis(self):
        sample = self._sample("walk")
        self.assertIsNone(sample["sceneError"], sample["sceneError"])
        moving = sample["moving"]
        self.assertGreater(abs(moving["hipL"]["x"] - moving["hipR"]["x"]), 20.0,
                           "hips must retain separate left/right lanes")
        self.assertAlmostEqual(moving["hipL"]["y"], moving["hipR"]["y"], delta=4.0,
                               msg="both hips must stay on the same floor plane")
        self.assertGreater(moving["kneeR"]["x"] - moving["hipR"]["x"], 5.0,
                           "the right knee must bend in the forward direction")
        self.assertGreater(moving["kneeL"]["x"] - moving["hipL"]["x"], 5.0,
                           "the left knee must bend in the forward direction")
        self.assertGreater(abs(moving["ankleR"]["x"] - moving["ankleL"]["x"]), 12.0,
                           "near/far ankle contacts must remain subtly separated")
        self.assertGreater(moving["toeR"]["x"] - moving["ankleR"]["x"], 20.0,
                           "right toe must point forward in side profile")
        self.assertGreater(moving["toeL"]["x"] - moving["ankleL"]["x"], 20.0,
                           "left toe must point forward in side profile")

        settled = sample["settled"]
        self.assertAlmostEqual(settled["rootX"], 864, delta=2.0)
        expectedFootY = 1250
        for foot in ("ankleR", "ankleL"):
            self.assertAlmostEqual(settled[foot]["y"], expectedFootY, delta=4.0,
                                   msg="both feet must be flat on the ground after the final step")
        self.assertGreater(abs(settled["ankleR"]["x"] - settled["ankleL"]["x"]), 3)
        self.assertAlmostEqual(settled["thighR"], 0, delta=3.0)
        self.assertAlmostEqual(settled["thighL"], 0, delta=3.0)
        self.assertAlmostEqual(settled["armR"], -9, delta=3.0)
        self.assertAlmostEqual(settled["armL"], 9, delta=3.0)

    def test_third_party_jump_tucks_legs_and_lands_on_both_feet(self):
        sample = self._sample("jump")
        self.assertIsNone(sample["sceneError"], sample["sceneError"])
        self.assertEqual(sample["rig"], "third-party")
        before, initial, air, held = sample["before"], sample["initial"], sample["air"], sample["held"]
        self.assertLess(air["rootY"], before["rootY"] - 55,
                        "the character must visibly leave the ground")
        self.assertAlmostEqual(held["rootY"], before["rootY"], delta=2.0,
                               msg="the jump must return to the starting floor height")
        for foot in ("ankleR", "ankleL"):
            with self.subTest(foot=foot):
                self.assertLess(
                    math.hypot(held[foot]["x"] - initial[foot]["x"],
                               held[foot]["y"] - initial[foot]["y"]),
                    5.0,
                    "the character must land back on both original foot contacts",
                )
        for side in ("R", "L"):
            with self.subTest(knee=side):
                self.assertLess(
                    air[f"kneeRel{side}Y"], initial[f"kneeRel{side}Y"] - 8.0,
                    f"both airborne knees must tuck; side={side}",
                )
        for foot in ("ankleR", "ankleL"):
            self.assertLess(
                air[foot]["y"], initial[foot]["y"] - 55,
                f"both feet must visibly rise during the jump; side={foot}",
            )
        self.assertGreater(abs(air["hipL"]["x"] - air["hipR"]["x"]), 20.0,
                           msg="jump legs must retain separate left/right hip lanes")
        self.assertAlmostEqual(air["hipL"]["y"], air["hipR"]["y"], delta=1.0)
        # Both knees flex toward the same travel direction; opposing signs made
        # the legs split apart and the shoes overlap in the rendered jump.
        jump_pose = sample["jumpPose"]
        self.assertGreater(jump_pose["kneeR"]["x"] - jump_pose["hipR"]["x"], 30)
        self.assertGreater(jump_pose["kneeL"]["x"] - jump_pose["hipL"]["x"], 30)
        self.assertLess(jump_pose["ankleR"]["x"], jump_pose["kneeR"]["x"] - 25,
                        "right shin must fold back behind the knee")
        self.assertLess(jump_pose["ankleL"]["x"], jump_pose["kneeL"]["x"] - 25,
                        "left shin must fold back behind the knee")
        self.assertGreater(abs(jump_pose["ankleR"]["x"] - jump_pose["ankleL"]["x"]), 12,
                           "near and far tucked feet should remain individually readable")
        self.assertGreater(abs(jump_pose["ankleR"]["y"] - jump_pose["ankleL"]["y"]), 12,
                           "near and far legs should not collapse into the same line")
        self.assertGreater(jump_pose["toeR"]["x"] - jump_pose["ankleR"]["x"], 20)
        self.assertGreater(jump_pose["toeL"]["x"] - jump_pose["ankleL"]["x"], 20)
        self.assertLess(jump_pose["handR"]["y"], jump_pose["headCenter"]["y"] - 20)
        self.assertLess(jump_pose["handL"]["y"], jump_pose["headCenter"]["y"] - 20)
        hand_spread = abs(jump_pose["handR"]["x"] - jump_pose["handL"]["x"])
        self.assertGreater(hand_spread, 45,
                           "raised hands must stay separated instead of meeting over the head")

    def test_third_party_walk_moves_the_actor_and_articulates_both_legs(self):
        spec = {
            "duration": 4.5,
            "actorRig": "third-party",
            "headline": "THIRD-PARTY WALK",
            "plan": {
                "headline": "THIRD-PARTY WALK",
                "actors": [{"id": "you", "x": 0.3}],
                "props": [{"id": "door", "type": "door", "x": 0.8}],
                "steps": [{"t": 0.3, "actor": "you", "action": "walk", "x": 0.7}],
                "labels": [],
            },
        }
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp) / "work"
            anim.prepare(TEMPLATE, spec, 4.5, work)
            script = r"""
const path = require("path");
const {chromium} = require(process.argv[1]);
(async () => {
  const browser = await chromium.launch();
  const page = await browser.newPage({viewport: {width: 1080, height: 1920}});
  page.on("pageerror", (error) => console.error("PAGEERROR:", error.stack || error));
  page.on("console", (message) => {
    if (message.type() === "error") console.error("PAGECONSOLE:", message.text());
  });
  await page.goto("file://" + path.resolve(process.argv[2]));
  let sceneReady = false;
  for (let attempt = 0; attempt < 60 && !sceneReady; attempt++) {
    sceneReady = await page.evaluate(() => Boolean(window.__sceneReady));
    if (!sceneReady) await page.waitForTimeout(50);
  }
  if (!sceneReady) {
    const status = await page.evaluate(() => ({
      ready: Boolean(window.__sceneReady),
      hasGSAP: Boolean(window.gsap),
      sceneError: window.__scene2d?.sceneError || null,
    }));
    throw new Error("scene initialization did not complete: " + JSON.stringify(status));
  }
  const out = await page.evaluate(() => {
    const actor = window.__scene2d.actors[0], tl = window.__timelines.main;
    const sample = (time) => {
      tl.progress(0, true); tl.time(time);
      return {
        x: Number(gsap.getProperty(actor.g, "x")),
        thighR: actor.joints.thighR.__jointState.rotation,
        thighL: actor.joints.thighL.__jointState.rotation,
        kneeR: actor.joints.kneeWrapR.__jointState.y,
        kneeL: actor.joints.kneeWrapL.__jointState.y,
        ankleR: actor.joints.footWrapR.__jointState.y,
        ankleL: actor.joints.footWrapL.__jointState.y,
      };
    };
    return {rig: actor.rig, start: sample(0.35), moving: sample(0.85), end: sample(2.2)};
  });
  await browser.close(); process.stdout.write(JSON.stringify(out));
})().catch((error) => { console.error(error); process.exit(1); });
"""
            playwright = ROOT / "animation" / "kit" / "node_modules" / "playwright"
            run = subprocess.run(
                [NODE, "-e", script, str(playwright), str(work / "index.html")],
                capture_output=True, text=True,
            )
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
            sample = json.loads(run.stdout)
        self.assertEqual(sample["rig"], "third-party")
        self.assertGreater(abs(sample["end"]["x"] - sample["start"]["x"]), 250)
        self.assertGreater(abs(sample["moving"]["thighR"] - sample["moving"]["thighL"]), 3)
        self.assertGreater(sample["moving"]["kneeR"], 0)
        self.assertGreater(sample["moving"]["kneeL"], 0)



if __name__ == "__main__":
    unittest.main()
