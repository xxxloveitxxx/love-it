import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import explain_plan as ep  # noqa: E402


def sample_words():
    sections = [
        ("I saw a TED Talk years ago where a guy talked about how he learned how to play the guitar in 20 hours.", 5.55, 9.90),
        ("complex tasks or seemingly complex tasks felt much more attainable.", 13.75, 20.00),
        ("And that 20-hour mantra for me has just been like two days, two full days, two 10-hour days, fully focused.", 24.25, 29.05),
    ]
    words = []
    for sentence, start, end in sections:
        tokens = sentence.split()
        step = (end - start) / len(tokens)
        for index, token in enumerate(tokens):
            word_start = start + index * step
            words.append({
                "w": token,
                "s": round(word_start, 3),
                "e": round(min(end, word_start + step * 0.9), 3),
            })
    return words


class ExplainerFallbackTests(unittest.TestCase):
    def test_parses_spoken_and_compound_time_quantities(self):
        words = sample_words()
        quantities = [
            ep.quantity_at(words, index)
            for index in range(len(words))
        ]
        quantities = [q for q in quantities if q]
        self.assertTrue(any(q["value"] == 20 and q["unit"] == "h" for q in quantities))
        self.assertTrue(any(q["value"] == 10 and q["unit"] == "h" for q in quantities))
        self.assertTrue(any(q["value"] == 2 and q["unit"] == "d" for q in quantities))

    def test_fallback_builds_visuals_for_concrete_claims(self):
        words = sample_words()
        plan = ep.sanitize(ep.fallback_scenes(words), words)

        self.assertEqual(len(plan), 3)
        self.assertTrue(any(s["scene"]["type"] == "fill" for s in plan))
        self.assertEqual(sum(s["scene"]["type"] == "flow" for s in plan), 2)
        titles = " ".join(s["scene"]["title"].lower() for s in plan)
        self.assertIn("guitar", titles)
        self.assertIn("attainable", titles)
        self.assertIn("focused", titles)

        gauge = next(s["scene"] for s in plan if s["scene"]["type"] == "fill")
        mindset = next(s for s in plan if s["scene"]["title"].startswith("Complex"))
        routine = next(s for s in plan if s["scene"]["title"].startswith("Two days"))
        self.assertEqual(gauge["label"], "")
        self.assertEqual(mindset["scene"]["kicker"], "MINDSET SHIFT")
        self.assertGreaterEqual(
            mindset["end"] - mindset["scene"]["steps"][-1]["at"], 1.0
        )
        self.assertEqual(len(routine["scene"]["steps"]), 2)
        self.assertGreaterEqual(
            routine["end"] - routine["scene"]["steps"][-1]["at"], 1.0
        )


    def test_fallback_explains_inaction_vs_incompetence_with_a_distinct_scene(self):
        opening = "More potential is wasted through inaction than incompetence."
        tokens = opening.split()
        step = 4.2 / len(tokens)
        words = [
            {"w": token, "s": round(0.5 + i * step, 3),
             "e": round(0.5 + (i + 0.85) * step, 3)}
            for i, token in enumerate(tokens)
        ] + sample_words()
        words.sort(key=lambda item: item["s"])
        plan = ep.sanitize(ep.fallback_scenes(words), words)
        thesis = next(span["scene"] for span in plan
                      if "potential" in span["scene"].get("title", "").lower())
        self.assertEqual(thesis["type"], "flow")
        self.assertEqual(len(thesis["steps"]), 3)
        self.assertIn("inaction", thesis["steps"][1]["text"].lower())
        self.assertIn("incompetence", thesis["steps"][2]["text"].lower())

    def test_split_an_action_transcription_still_plans_the_inaction_scene(self):
        opening = "More potential is wasted through an action than incompetence."
        tokens = opening.split()
        step = 4.2 / len(tokens)
        opening_words = [
            {"w": token, "s": round(0.5 + i * step, 3),
             "e": round(0.5 + (i + 0.85) * step, 3)}
            for i, token in enumerate(tokens)
        ]
        words = opening_words + sample_words()
        words.sort(key=lambda item: item["s"])
        plan = ep.sanitize(ep.fallback_scenes(words), words)
        thesis = next(span["scene"] for span in plan
                      if "potential" in span["scene"].get("title", "").lower())
        self.assertEqual(thesis["type"], "flow")
        self.assertEqual(len(thesis["steps"]), 3)
        self.assertIn("an action", thesis["steps"][1]["text"].lower())
        self.assertIn("incompetence", thesis["steps"][2]["text"].lower())

    def test_scenes_are_timed_and_do_not_overlap(self):
        words = sample_words()
        plan = ep.sanitize(ep.fallback_scenes(words), words)
        self.assertTrue(plan)
        for span in plan:
            self.assertGreaterEqual(span["start"], 0.5)
            self.assertGreaterEqual(span["end"] - span["start"], ep.MIN_SPAN)
            self.assertLessEqual(span["end"] - span["start"], ep.MAX_SPAN)
        for left, right in zip(plan, plan[1:]):
            self.assertGreaterEqual(right["start"], left["end"] + 0.39)

    def test_plan_records_the_rendered_visual_profile(self):
        words = sample_words()
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "words.json"
            destination = Path(directory) / "explain.json"
            source.write_text(json.dumps(words), encoding="utf-8")
            with patch.dict(os.environ, {"EXPLAIN_MODE": "drawn"}):
                with patch.object(sys, "argv", ["explain_plan.py", str(source), str(destination)]):
                    with patch.object(ep, "KEY", ""), patch.object(ep, "LLM_ENABLED", False):
                        ep.main()
            plan = json.loads(destination.read_text(encoding="utf-8"))
            self.assertEqual(plan["visual_profile"]["recommended"], "drawn")
            self.assertEqual(plan["visual_profile"]["rendered"], "drawn")

    def test_explicit_map3d_mode_uses_threejs_scene_segments(self):
        words = sample_words()
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "words.json"
            destination = Path(directory) / "explain.json"
            source.write_text(json.dumps(words), encoding="utf-8")
            with patch.dict(os.environ, {"EXPLAIN_MODE": "map3d"}):
                with patch.object(sys, "argv", ["explain_plan.py", str(source), str(destination)]):
                    with patch.object(ep, "KEY", ""), patch.object(ep, "LLM_ENABLED", False):
                        ep.main()
            plan = json.loads(destination.read_text(encoding="utf-8"))
            self.assertEqual(plan["visual_profile"]["rendered"], "map3d")
            self.assertEqual(len(plan["spans"]), 3)
            self.assertTrue(all(span["scene"]["type"] == "map3d" for span in plan["spans"]))
            self.assertTrue(all(span["scene"]["treatment"] == "cinematic" for span in plan["spans"]))

    def test_explicit_noir3d_mode_uses_noir_treatment(self):
        words = sample_words()
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "words.json"
            destination = Path(directory) / "explain.json"
            source.write_text(json.dumps(words), encoding="utf-8")
            with patch.dict(os.environ, {"EXPLAIN_MODE": "noir3d"}):
                with patch.object(sys, "argv", ["explain_plan.py", str(source), str(destination)]):
                    with patch.object(ep, "KEY", ""), patch.object(ep, "LLM_ENABLED", False):
                        ep.main()
            plan = json.loads(destination.read_text(encoding="utf-8"))
            self.assertEqual(plan["visual_profile"]["rendered"], "noir3d")
            self.assertTrue(all(span["scene"]["type"] == "noir3d" for span in plan["spans"]))
            self.assertTrue(all(span["scene"]["treatment"] == "noir" for span in plan["spans"]))

    def test_cli_uses_fallback_when_no_llm_key_is_available(self):
        words = sample_words()
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "words.json"
            destination = Path(directory) / "explain.json"
            source.write_text(json.dumps(words), encoding="utf-8")
            with patch.object(sys, "argv", ["explain_plan.py", str(source), str(destination)]):
                with patch.object(ep, "KEY", ""), patch.object(ep, "LLM_ENABLED", False):
                    ep.main()
            plan = json.loads(destination.read_text(encoding="utf-8"))
            self.assertEqual(plan["planner"], "rules")
            self.assertEqual(len(plan["spans"]), 3)


if __name__ == "__main__":
    unittest.main()
