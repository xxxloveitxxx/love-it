import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import explain_plan as ep  # noqa: E402


class RepairRetryTests(unittest.TestCase):
    def run_main(self, replies):
        words = [
            {"w": token, "s": index * 0.5, "e": index * 0.5 + 0.4}
            for index, token in enumerate(
                "we just talked about things for a while today".split()
            )
        ]
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "words.json"
            destination = Path(tmp) / "explain.json"
            source.write_text("[]", encoding="utf-8")
            with (
                mock.patch.object(ep, "load_words", return_value=words),
                mock.patch.object(ep, "KEY", "test-key"),
                mock.patch.object(ep, "LLM_ENABLED", True),
                mock.patch.object(ep, "ask", side_effect=replies) as ask_mock,
                mock.patch.object(sys, "argv", ["explain_plan.py", str(source), str(destination)]),
            ):
                ep.main()
            return ask_mock, json.loads(destination.read_text(encoding="utf-8"))

    def test_rejected_plan_is_retried_once_with_validation_feedback(self):
        bad = [{"start": 1, "end": 5, "scene": {"type": "not-a-supported-scene"}}]
        ask_mock, plan = self.run_main([bad, bad])
        self.assertEqual(ask_mock.call_count, 2)
        self.assertIn("unsupported_scene_type", ask_mock.call_args.kwargs["feedback"])
        self.assertEqual(plan["spans"], [])
        self.assertEqual(plan["llm_status"], "rejected")

    def test_empty_plan_is_not_retried(self):
        ask_mock, plan = self.run_main([[]])
        self.assertEqual(ask_mock.call_count, 1)
        self.assertEqual(plan["spans"], [])

    def test_repair_retry_can_recover_a_valid_scene(self):
        bad = [{"start": 1, "end": 5, "scene": {"type": "not-a-supported-scene"}}]
        good = [{
            "start": 0.5, "end": 4.4,
            "scene": {
                "type": "flow",
                "title": "The spoken sequence",
                "kicker": "THE PROCESS",
                "steps": [
                    {"at": 1.0, "icon": "star", "text": "talked"},
                    {"at": 2.0, "icon": "clock", "text": "things"},
                ],
            },
        }]
        ask_mock, plan = self.run_main([bad, good])
        self.assertEqual(ask_mock.call_count, 2)
        self.assertEqual(plan["llm_status"], "success")
        self.assertEqual(len(plan["spans"]), 1)
        self.assertEqual(plan["spans"][0]["scene"]["type"], "flow")


if __name__ == "__main__":
    unittest.main()
