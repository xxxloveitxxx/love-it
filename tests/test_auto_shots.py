import os
import sys
import unittest

os.environ.setdefault("SRC", "unused.mp4")
os.environ.setdefault("START", "0")
os.environ.setdefault("DUR", "10")
os.environ.setdefault("BOX_X", "0")
os.environ.setdefault("BOX_Y", "0")
os.environ.setdefault("BOX_W", "1920")
os.environ.setdefault("BOX_H", "1080")
os.environ.setdefault("CROP_W", "608")

try:
    import cv2
    import numpy
except ImportError:
    raise unittest.SkipTest("auto-shot tests require OpenCV and NumPy")

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))
import auto_shots


class AutoShotSpeakerSelectionTests(unittest.TestCase):
    def test_mouth_activity_beats_detector_confidence(self):
        quiet_high_confidence = (100, 100, 180, 180, 0.99, 1.0)
        active_lower_confidence = (900, 100, 170, 170, 0.65, 8.0)
        centre, subject, found = auto_shots.pick_subject(
            [quiet_high_confidence, active_lower_confidence], None
        )
        self.assertTrue(found)
        self.assertEqual(centre, 985)
        self.assertEqual(subject, 985)

    def test_active_speaker_change_can_move_crop_to_other_face(self):
        current = (100, 100, 180, 180, 0.99, 1.0)
        newly_active = (900, 100, 170, 170, 0.65, 9.0)
        centre, subject, found = auto_shots.pick_subject(
            [current, newly_active], 190
        )
        self.assertTrue(found)
        self.assertEqual(centre, 985)
        self.assertEqual(subject, 985)

    def test_mouth_motion_is_zero_without_previous_frame(self):
        import numpy as np
        frame = np.zeros((240, 320), dtype=np.uint8)
        self.assertEqual(
            auto_shots.mouth_motion(frame, None, (40, 30, 100, 100, 0.9), 1.0),
            0.0,
        )


if __name__ == "__main__":
    unittest.main()
