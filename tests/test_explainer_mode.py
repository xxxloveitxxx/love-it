import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from explainer_mode import choose_profile  # noqa: E402


class ExplainerModeTests(unittest.TestCase):
    def test_geographic_story_selects_map_profile(self):
        result = choose_profile(
            "auto",
            "The island's airport and port",
            "A shipping route crosses the coast and the strait.",
        )
        self.assertEqual(result["recommended"], "map3d")
        self.assertEqual(result["treatment"], "cinematic")

    def test_investigative_story_selects_noir_profile(self):
        result = choose_profile(
            "auto",
            "The hidden fraud",
            "An investigation follows the evidence behind a covert operation.",
        )
        self.assertEqual(result["recommended"], "noir3d")
        self.assertEqual(result["treatment"], "noir")

    def test_geographic_investigation_uses_map_with_noir_treatment(self):
        result = choose_profile(
            "auto",
            "Investigation into a shipping conspiracy",
            "Evidence reveals a covert route through an island port.",
        )
        self.assertEqual(result["recommended"], "map3d")
        self.assertEqual(result["treatment"], "noir")

    def test_abstract_learning_explanation_uses_3d_journey(self):
        result = choose_profile(
            "auto",
            "Learn a skill faster",
            "Focus on one habit and repeat a simple process every day.",
        )
        self.assertEqual(result["recommended"], "map3d")
        self.assertEqual(result["treatment"], "cinematic")


    def test_alex_skill_video_routes_to_3d_from_its_actual_transcript(self):
        result = choose_profile(
            "auto",
            "",
            "Most potential is wasted through inaction than incompetence. "
            "Learn guitar in 20 hours. Complex tasks feel attainable.",
        )
        self.assertEqual(result["recommended"], "map3d")
        self.assertIn("guitar", result["concept_signals"])
        self.assertIn("complex", result["concept_signals"])

    def test_explicit_override_wins(self):
        result = choose_profile("noir3d", "An abstract topic", "A simple process.")
        self.assertEqual(result["recommended"], "noir3d")
        self.assertEqual(result["reason"], "explicit user-selected profile")

    def test_invalid_mode_is_rejected(self):
        with self.assertRaises(ValueError):
            choose_profile("cinematic", "", "")


if __name__ == "__main__":
    unittest.main()
