import io
import importlib.util
import json
from pathlib import Path
import unittest
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location(
    "pick_moment", ROOT / "scripts" / "pick_moment.py"
)
pick_moment = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(pick_moment)


def word(text, start, end):
    return {"w": text, "s": start, "e": end}


class PickMomentBoundaryTests(unittest.TestCase):
    def test_pause_alone_does_not_create_a_sentence_boundary(self):
        words = [
            word("This", 0.0, 0.2),
            word("is", 0.2, 0.35),
            word("one", 0.35, 0.55),
            word("thought", 0.55, 0.9),
            word("and", 2.2, 2.4),
            word("it", 2.4, 2.55),
            word("continues.", 2.55, 3.0),
        ]
        result = pick_moment.sentences(words)
        self.assertEqual(len(result), 1)
        self.assertIn("and it continues.", result[0]["text"])

    def test_new_sentence_starts_after_terminal_punctuation(self):
        words = [
            word("First", 0.0, 0.2),
            word("thought.", 0.2, 0.7),
            word("Second", 1.1, 1.3),
            word("thought.", 1.3, 1.8),
        ]
        result = pick_moment.sentences(words)
        self.assertEqual(len(result), 2)
        self.assertEqual(result[1]["start"], 1.1)

    def test_abbreviation_period_is_not_a_sentence_boundary(self):
        words = [
            word("Meet", 0.0, 0.2),
            word("Dr.", 0.2, 0.4),
            word("Smith", 0.4, 0.6),
            word("today.", 0.6, 0.9),
        ]
        result = pick_moment.sentences(words)
        self.assertEqual(len(result), 1)

    def test_shortlist_defaults_to_five(self):
        self.assertEqual(pick_moment.SHORTLIST, 5)


    def test_score_rewards_a_clear_payoff(self):
        words = [
            word("People", 0.0, 0.2), word("learn", 0.2, 0.4),
            word("faster.", 0.4, 0.7), word("That", 0.8, 0.9),
            word("means", 0.9, 1.1), word("you", 1.1, 1.2),
            word("can", 1.2, 1.35), word("start", 1.35, 1.6),
            word("today.", 1.6, 1.9),
        ]
        sents = pick_moment.sentences(words)
        result = pick_moment.score_window(sents, 0, 2, 1.9)
        self.assertIn("clear payoff", result["notes"])

    def test_score_penalizes_an_opening_that_needs_prior_context(self):
        words = [
            word("That", 0.0, 0.2), word("was", 0.2, 0.35),
            word("the", 0.35, 0.45), word("problem.", 0.45, 0.8),
            word("Now", 0.9, 1.1), word("we", 1.1, 1.2),
            word("can", 1.2, 1.35), word("fix", 1.35, 1.55),
            word("it.", 1.55, 1.8),
        ]
        sents = pick_moment.sentences(words)
        result = pick_moment.score_window(sents, 0, 2, 1.8)
        self.assertIn("needs earlier context", result["notes"])


class PickMomentTopicTests(unittest.TestCase):
    CANDIDATES = [{
        "start": 2.0, "end": 20.0, "duration": 18.0, "score": 1.0,
        "text": "Building a daily running routine makes training easier.",
    }]

    def pick(self, relevant):
        response = {
            "choices": [{"message": {"content": json.dumps({
                "index": 1, "title": "Build a running routine",
                "reason": "It discusses the requested topic.", "relevant": relevant,
            })}}],
        }
        with (
            patch.object(pick_moment, "KEY", "test-key"),
            patch.object(pick_moment, "URL", "https://example.test/v1"),
            patch.object(pick_moment, "MODEL", "test-model"),
            patch("urllib.request.urlopen", return_value=io.BytesIO(json.dumps(response).encode())) as request,
        ):
            result = pick_moment.ask_llm(self.CANDIDATES, 18, "running")
        payload = json.loads(request.call_args.args[0].data)
        return result, payload["messages"][1]["content"]

    def test_topic_prompt_requires_a_substantive_match(self):
        result, prompt = self.pick(True)
        self.assertIsNotNone(result)
        self.assertIn("requested subject is 'running'", prompt)
        self.assertIn("loose thematic connection", prompt)

    def test_topic_selection_rejects_a_nonmatching_candidate(self):
        result, _ = self.pick(False)
        self.assertIsNone(result)


if __name__ == "__main__":
    unittest.main()
