import importlib.util
from pathlib import Path
import unittest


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
        result = pick_moment.sentences(words, pause=0.4)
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


if __name__ == "__main__":
    unittest.main()
