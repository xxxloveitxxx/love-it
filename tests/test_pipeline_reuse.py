import importlib.util
from pathlib import Path
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location(
    "pipeline_manifest", ROOT / "scripts" / "pipeline_manifest.py"
)
pipeline_manifest = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(pipeline_manifest)


class PipelineIdentityTests(unittest.TestCase):
    def test_fingerprint_uses_resolved_path_and_file_metadata(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "source-a.mp4"
            source.write_bytes(b"source A")
            first = pipeline_manifest.file_fingerprint(str(source))
            self.assertEqual(first["path"], str(source.resolve()))
            self.assertEqual(first["size"], len(b"source A"))

            source.write_bytes(b"different source B")
            second = pipeline_manifest.file_fingerprint(str(source))
            self.assertNotEqual(first, second)

    def test_transcript_hash_changes_when_words_change(self):
        with tempfile.TemporaryDirectory() as directory:
            words = Path(directory) / "captions.words.json"
            words.write_text('[{"w":"first"}]', encoding="utf-8")
            first = pipeline_manifest.sha256_file(str(words))
            words.write_text('[{"w":"second"}]', encoding="utf-8")
            second = pipeline_manifest.sha256_file(str(words))
            self.assertNotEqual(first, second)

    def test_missing_input_has_no_fingerprint(self):
        self.assertIsNone(pipeline_manifest.file_fingerprint("/missing/source.mp4"))
        self.assertIsNone(pipeline_manifest.sha256_file("/missing/words.json"))


if __name__ == "__main__":
    unittest.main()
