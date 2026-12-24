import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from explainer_mode import choose_profile  # noqa: E402


class ThreeSmokeTimelineTests(unittest.TestCase):
    def test_smoke_timeline_covers_map_blueprint_and_noir(self):
        script = ROOT / "scripts" / "build_three_smoke_timeline.py"
        with tempfile.TemporaryDirectory() as directory:
            voice = Path(directory) / "silence.wav"
            out = Path(directory) / "timeline.json"
            voice.write_bytes(b"RIFF")
            subprocess.run(
                [sys.executable, str(script), "--voice", str(voice), "--out", str(out)],
                check=True,
            )
            timeline = json.loads(out.read_text(encoding="utf-8"))
        graphics = [segment["graphic"] for segment in timeline["segments"]]
        self.assertEqual(graphics, ["map3d", "map3d", "noir3d"])
        blueprint = timeline["segments"][1]["payload"]["visual_scene"]
        self.assertEqual(
            [item["kind"] for item in blueprint["objects"]],
            ["tornado", "trailer", "wind"],
        )
        self.assertEqual(blueprint["connections"][0]["relation"], "moves_to")
        self.assertEqual(
            [(item["target"], item["action"]) for item in blueprint["actions"]],
            [("tornado", "rotate"), ("trailer", "rise")],
        )
        self.assertEqual(timeline["canvas"]["fps"], 30)
        self.assertEqual(timeline["explainer_profile"]["rendered"], "map3d")

    def test_competence_topic_routes_to_explanatory_3d_journey(self):
        result = choose_profile(
            "auto",
            "How to Quickly Go From Average to Insanely Competent",
            "Learn faster by focusing on one skill, practising deliberately and repeating it.",
        )
        self.assertEqual(result["recommended"], "map3d")


if __name__ == "__main__":
    unittest.main()
