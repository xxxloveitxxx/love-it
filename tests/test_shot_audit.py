import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import shot_audit  # noqa: E402


class ShotAuditTests(unittest.TestCase):
    def test_builds_three_interior_samples_per_segment(self):
        timeline = {
            "segments": [
                {"id": "s1", "type": "graphic_takeover", "start": 2, "end": 7,
                 "payload": {"title": "A process"}},
                {"id": "s2", "type": "talking_head", "start": 7, "end": 12},
                {"id": "bad", "type": "talking_head", "start": 4, "end": 4},
            ]
        }
        specs = shot_audit.build_shot_specs(timeline)
        self.assertEqual(len(specs), 2)
        self.assertEqual(specs[0]["sample_times"], [3.0, 4.5, 6.0])
        self.assertEqual(specs[0]["title"], "A process")
        self.assertEqual(specs[1]["sample_times"], [8.0, 9.5, 11.0])

    def test_empty_or_malformed_timeline_is_safe(self):
        self.assertEqual(shot_audit.build_shot_specs({}), [])
        self.assertEqual(shot_audit.build_shot_specs({"segments": "bad"}), [])

    def test_creates_contact_sheet_and_review_manifest(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            video = root / "short.mp4"
            video.write_bytes(b"placeholder")
            outdir = root / "audit"
            specs = [{
                "index": 1, "id": "s1", "type": "talking_head",
                "start": 0, "end": 3, "title": "",
                "sample_times": [0.6, 1.5, 2.4],
            }]

            def fake_extract(_video, _time, destination, _ffmpeg):
                Image = __import__("PIL.Image", fromlist=["Image"])
                Image.new("RGB", (shot_audit.CELL_W, shot_audit.CELL_H), "white").save(destination)

            with mock.patch.object(shot_audit, "_extract", side_effect=fake_extract):
                result = shot_audit.create_contact_sheet(video, specs, outdir)

            self.assertTrue((outdir / "shot-audit.jpg").is_file())
            manifest = json.loads((outdir / "shot-audit.json").read_text())
            self.assertEqual(result["sample_count"], 3)
            self.assertEqual(manifest["status"], "ready_for_visual_review")
            self.assertEqual(manifest["shot_count"], 1)


if __name__ == "__main__":
    unittest.main()
