import json
import shutil
import subprocess
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
NODE = shutil.which("node")
MODULE = ROOT / "animation" / "scratch" / "interaction-physics.js"


@unittest.skipUnless(NODE, "Node.js is required for interaction-physics tests")
class InteractionPhysicsTests(unittest.TestCase):
    def run_js(self, source):
        result = subprocess.run(
            [NODE, "-e", source], cwd=ROOT, capture_output=True, text=True, check=True
        )
        return json.loads(result.stdout)

    def test_two_bone_ik_reaches_target_and_clamps_unreachable_targets(self):
        result = self.run_js(f"""
const physics = require({json.dumps(str(MODULE))});
const reachable = physics.solveTwoBoneIK({{x:0,y:0}}, {{x:90,y:70}}, 88, 76, 1);
const unreachable = physics.solveTwoBoneIK({{x:0,y:0}}, {{x:500,y:0}}, 88, 76, 1);
console.log(JSON.stringify({{
  reachError: reachable.reachError, isReachable: reachable.reachable,
  maxReach: unreachable.solvedDistance, overextended: unreachable.reachError > 300 && !unreachable.reachable
}}));
""")
        self.assertTrue(result["isReachable"])
        self.assertLess(result["reachError"], 1e-6)
        self.assertTrue(result["overextended"])
        self.assertLessEqual(result["maxReach"], 164)

    def test_contact_geometry_and_object_response_are_size_independent(self):
        result = self.run_js(f"""
const p = require({json.dumps(str(MODULE))});
const bounds = {{left:100,right:300,top:200,bottom:400,width:200,height:200,centerX:200,centerY:300}};
const contact = p.contactPoint(bounds, 20, 0.4);
const far = p.distanceToRect({{x:20,y:300}}, bounds);
const near = p.distanceToRect({{x:105,y:300}}, bounds);
const small = p.responseForBounds({{width:40,height:30}});
const large = p.responseForBounds({{width:300,height:280}});
console.log(JSON.stringify({{contact,far,near,small,large}}));
""")
        self.assertEqual(result["contact"]["x"], 100)
        self.assertEqual(result["contact"]["y"], 280)
        self.assertGreater(result["far"], result["near"])
        self.assertGreater(result["small"]["travel"], result["large"]["travel"])

    def test_runtime_failure_is_classified_as_renderer_not_scene_plan(self):
        result = self.run_js(f"""
const p = require({json.dumps(str(MODULE))});
const failed = p.evaluateInteraction("push", {{
 targetId:"weight", objectTravelPx:0, contactRatio:0.7, actorTravelPx:30
}});
const slipping = p.evaluateInteraction("push", {{
 targetId:"weight", objectTravelPx:40, contactRatio:0.7, actorTravelPx:30, footDriftPx:30
}});
const missing = p.evaluateInteraction("push", {{
 targetId:null, objectTravelPx:0, contactRatio:0, actorTravelPx:0
}});
console.log(JSON.stringify({{failed,slipping,missing}}));
""")
        self.assertFalse(result["failed"]["ok"])
        self.assertEqual(result["failed"]["failureLayer"], "renderer")
        self.assertFalse(result["slipping"]["ok"])
        self.assertEqual(result["slipping"]["failureLayer"], "renderer")
        self.assertIn("feet slid", result["slipping"]["reason"])
        self.assertEqual(result["missing"]["failureLayer"], "scene_plan")

    def test_renderer_uses_shared_physics_and_records_interactions(self):
        template = (ROOT / "animation" / "scratch" / "scene2d.html").read_text(encoding="utf-8")
        self.assertIn('src="interaction-physics.js"', template)
        self.assertIn("schedulePhysicalContact", template)
        self.assertIn("registerInteractionTelemetry", template)
        self.assertIn("InteractionPhysics.solveTwoBoneIK", template)


if __name__ == "__main__":
    unittest.main()
