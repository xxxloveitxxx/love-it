import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import animate_episode as ae  # noqa: E402
import anim_skills as anim  # noqa: E402

WORDS = json.loads((ROOT / "tests" / "fixtures" / "anim_nim_words.json").read_text())


class PlanTests(unittest.TestCase):
    def plan(self, spans=None, step=4.0, filler="minimalistic-graphics"):
        limit = ae.episode_duration(WORDS, None)
        return limit, ae.plan_episode(WORDS, spans or [], limit, step, filler)

    def test_plan_is_contiguous_and_covers_the_episode(self):
        limit, plan = self.plan()
        self.assertGreater(len(plan), 1)
        self.assertEqual(plan[0]["start"], 0.0)
        for a, b in zip(plan, plan[1:]):
            self.assertEqual(a["end"], b["start"], "gap or overlap between scenes")
        self.assertAlmostEqual(plan[-1]["end"], limit, places=2)

    def test_every_scene_has_a_renderable_skill_and_spec(self):
        _, plan = self.plan()
        for scene in plan:
            self.assertIn(scene["skill"], anim.BUILDERS)
            self.assertIsInstance(scene["spec"], dict)
            self.assertTrue(scene["spec"])

    def test_scene_count_matches_window_count(self):
        limit, plan = self.plan(step=4.0)
        import math
        self.assertEqual(len(plan), math.ceil(limit / 4.0 - 1e-9))

    def test_nim_span_is_used_when_it_overlaps(self):
        spans = [{"start": 4.0, "end": 8.0,
                  "payload": {"type": "model", "title": "Complex tasks",
                              "title_lines": ["Complex tasks", "feel attainable"], "kicker": "MINDSET"}}]
        _, plan = self.plan(spans=spans, step=4.0)
        hit = [s for s in plan if s["start"] == 4.0][0]
        self.assertEqual(hit["skill"], "kurzgesagt")
        self.assertEqual(hit["spec"]["tag"], "MINDSET")

    def test_max_seconds_bounds_the_plan(self):
        limit = ae.episode_duration(WORDS, None)
        bounded = ae.plan_episode(WORDS, [], min(limit, 8.0), 4.0, "minimalistic-graphics")
        self.assertLessEqual(bounded[-1]["end"], 8.0)
        self.assertEqual(len(bounded), 2)


class CaptionTests(unittest.TestCase):
    def test_write_captions_produces_dialogue(self):
        limit = ae.episode_duration(WORDS, None)
        with tempfile.TemporaryDirectory() as tmp:
            ass = ae.write_captions(WORDS, limit, Path(tmp))
            text = ass.read_text(encoding="utf-8")
        self.assertIn("[Events]", text)
        self.assertIn("Dialogue:", text)

    def test_caption_primary_color_can_be_overridden_for_white_scenes(self):
        limit = ae.episode_duration(WORDS, None)
        with tempfile.TemporaryDirectory() as tmp:
            ass = ae.write_captions(
                WORDS, limit, Path(tmp), primary_color="&H00000000")
            text = ass.read_text(encoding="utf-8")
        self.assertIn(",&H00000000,", text)


if __name__ == "__main__":
    unittest.main()
