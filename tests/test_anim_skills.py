import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import anim_skills as anim  # noqa: E402


def scene(kind, **payload):
    data = {"type": kind}
    data.update(payload)
    return {"start": 0.0, "end": 4.0, "payload": data}


class MappingTests(unittest.TestCase):
    def test_map_with_route_facts_uses_map_route(self):
        s = scene("map3d", title="A route", destination="Gym", minutes=9, distance=2.8)
        self.assertEqual(anim.choose_skill(s), "map-route")
        spec = anim.build_spec("map-route", s["payload"])
        self.assertEqual(spec["destination"], "Gym")
        self.assertEqual(spec["minutes"], 9)
        self.assertEqual(spec["distance"], 2.8)

    def test_map_without_route_facts_falls_back_to_a_fast_style(self):
        s = scene("map3d", title="A route across the sea", title_lines=["A route", "across the sea"])
        self.assertEqual(anim.choose_skill(s), "kurzgesagt")
        self.assertIsNone(anim.build_map_route(s["payload"]))

    def test_noir_defaults_to_a_fast_style(self):
        s = scene("noir3d", title="The leaked evidence",
                  title_lines=["The leaked", "evidence"], kicker="INVESTIGATION",
                  steps=[{"text": "server logs"}, {"text": "document trail"}])
        self.assertEqual(anim.choose_skill(s), "minimalistic-graphics")

    def test_noir_can_be_overridden_to_vox(self):
        s = scene("noir3d", title="The leaked evidence",
                  title_lines=["The leaked", "evidence"], kicker="INVESTIGATION",
                  steps=[{"text": "server logs"}, {"text": "document trail"}])
        old = os.environ.get("ANIM_NOIR_SKILL")
        os.environ["ANIM_NOIR_SKILL"] = "vox"
        try:
            self.assertEqual(anim.choose_skill(s), "vox")
        finally:
            if old is None:
                os.environ.pop("ANIM_NOIR_SKILL", None)
            else:
                os.environ["ANIM_NOIR_SKILL"] = old
        spec = anim.build_vox(s["payload"])
        self.assertTrue(any(spec["highlight"] in line for line in spec["title"]))
        # No fabricated geography/altitude leaks through from the skill defaults.
        self.assertEqual(spec["label"], "")
        self.assertEqual(spec["from"], "server logs")
        self.assertTrue(spec["to"].startswith("document"))

    def test_model_uses_kurzgesagt(self):
        s = scene("model", title="Complex tasks", title_lines=["Complex tasks", "feel attainable"])
        self.assertEqual(anim.choose_skill(s), "kurzgesagt")

    def test_flow_uses_minimalistic_with_step_count(self):
        s = scene("flow", title="The routine",
                  steps=[{"text": "one"}, {"text": "two"}, {"text": "three"}])
        self.assertEqual(anim.choose_skill(s), "minimalistic-graphics")
        spec = anim.build_spec("minimalistic-graphics", s["payload"])
        self.assertEqual(spec["steps"], 3)
        self.assertEqual(spec["lines"], ["one", "three"])

    def test_bars_with_values_use_graph(self):
        s = scene("bars", title="Hours", unit="h",
                  items=[{"text": "a", "value": 10}, {"text": "b", "value": 20}])
        self.assertEqual(anim.choose_skill(s), "graph")
        spec = anim.build_spec("graph", s["payload"])
        self.assertEqual(spec["values"], [10.0, 20.0])
        self.assertEqual(spec["suffix"], "h")

    def test_fill_without_grounded_value_never_fabricates_a_graph(self):
        # hide_value means the number is not spoken, so the sanitizer left the
        # value at a placeholder; we must not chart it.
        s = scene("fill", title="Progress", hide_value=True, to=100.0)
        self.assertIsNone(anim._graph_values(s["payload"]))
        self.assertEqual(anim.choose_skill(s), "kurzgesagt")


class PlanSceneTests(unittest.TestCase):
    def test_unknown_type_with_a_title_falls_back_to_kurzgesagt(self):
        planned = anim.plan_scene(0, scene("mystery", title="Something worth saying"))
        self.assertEqual(planned["skill"], "kurzgesagt")
        self.assertTrue(planned["spec"]["lines"])

    def test_scene_without_title_is_skipped(self):
        planned = anim.plan_scene(0, scene("mystery"))
        self.assertIsNone(planned["skill"])
        self.assertIsNone(planned["spec"])


class LoaderTests(unittest.TestCase):
    def test_load_timeline_keeps_only_graphic_takeovers(self):
        timeline = {
            "segments": [
                {"type": "talking_head", "start": 0, "end": 2},
                {"type": "graphic_takeover", "graphic": "map3d", "start": 2, "end": 6,
                 "payload": {"type": "map3d"}},
            ]
        }
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "timeline.json"
            path.write_text(json.dumps(timeline), encoding="utf-8")
            scenes = anim.load_timeline(path)
        self.assertEqual(len(scenes), 1)
        self.assertEqual(scenes[0]["graphic"], "map3d")

    def test_load_explain_reads_span_scenes(self):
        plan = {"spans": [{"start": 1.0, "end": 5.0, "scene": {"type": "flow", "title": "x"}}]}
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "explain.json"
            path.write_text(json.dumps(plan), encoding="utf-8")
            scenes = anim.load_explain(path)
        self.assertEqual(scenes[0]["start"], 1.0)
        self.assertEqual(scenes[0]["payload"]["type"], "flow")


class DryRunTests(unittest.TestCase):
    def test_render_skill_dry_run_writes_spec_without_a_browser(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "seg_000_kurzgesagt.mp4"
            rendered = anim.render_skill("kurzgesagt", {"lines": ["a"], "tag": "T"}, out, dry_run=True)
            spec = json.loads(Path(rendered["spec"]).read_text(encoding="utf-8"))
        self.assertEqual(spec["out"], str(out.resolve()))
        self.assertTrue(Path(spec["out"]).is_absolute())
        self.assertIsNone(rendered["mp4"])

    def test_render_skill_resolves_a_relative_output_path(self):
        # build.py resolves a relative `out` against the spec dir, which would
        # nest the mp4 twice; the adapter must pin an absolute path.
        with tempfile.TemporaryDirectory() as tmp:
            cwd = os.getcwd()
            os.chdir(tmp)
            try:
                out = Path("anim_scenes") / "seg_000_graph.mp4"
                rendered = anim.render_skill("graph", {"values": [1, 2]}, out, dry_run=True)
                spec = json.loads(Path(rendered["spec"]).read_text(encoding="utf-8"))
            finally:
                os.chdir(cwd)
        self.assertTrue(Path(spec["out"]).is_absolute())
        self.assertTrue(spec["out"].endswith("anim_scenes/seg_000_graph.mp4"))


if __name__ == "__main__":
    unittest.main()
