import argparse
import json
import re
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import gen_scene_specs as gen  # noqa: E402
import animate_short as short  # noqa: E402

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
                                      beat_seconds=4.5, no_llm=True, dry_run=True)
            self.assertEqual(short.run(args), 0)
            plan = json.loads((Path(tmp) / "w" / "short_plan.json").read_text())
        self.assertGreaterEqual(len(plan["beats"]), 1)
        self.assertEqual(plan["planner"], "rules")
        for beat in plan["beats"]:
            self.assertEqual(gen.validate(beat["spec"]), [])


if __name__ == "__main__":
    unittest.main()
