import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import explain_plan as ep  # noqa: E402


def sample_words():
    sections = [
        ("I saw a TED Talk years ago where a guy talked about how he learned how to play the guitar in 20 hours.", 5.55, 9.90),
        ("complex tasks or seemingly complex tasks felt much more attainable.", 13.75, 20.00),
        ("And that 20-hour mantra for me has just been like two days, two full days, two 10-hour days, fully focused.", 24.25, 29.05),
    ]
    words = []
    for sentence, start, end in sections:
        tokens = sentence.split()
        step = (end - start) / len(tokens)
        for index, token in enumerate(tokens):
            word_start = start + index * step
            words.append({
                "w": token,
                "s": round(word_start, 3),
                "e": round(min(end, word_start + step * 0.9), 3),
            })
    return words


class ExplainerFallbackTests(unittest.TestCase):
    def test_parses_spoken_and_compound_time_quantities(self):
        words = sample_words()
        quantities = [
            ep.quantity_at(words, index)
            for index in range(len(words))
        ]
        quantities = [q for q in quantities if q]
        self.assertTrue(any(q["value"] == 20 and q["unit"] == "h" for q in quantities))
        self.assertTrue(any(q["value"] == 10 and q["unit"] == "h" for q in quantities))
        self.assertTrue(any(q["value"] == 2 and q["unit"] == "d" for q in quantities))

    def test_fallback_builds_visuals_for_concrete_claims(self):
        words = sample_words()
        plan = ep.sanitize(ep.fallback_scenes(words), words)

        self.assertEqual(len(plan), 3)
        self.assertTrue(any(s["scene"]["type"] == "fill" for s in plan))
        self.assertEqual(sum(s["scene"]["type"] == "flow" for s in plan), 2)
        titles = " ".join(s["scene"]["title"].lower() for s in plan)
        self.assertIn("guitar", titles)
        self.assertIn("attainable", titles)
        self.assertIn("focused", titles)

        gauge = next(s["scene"] for s in plan if s["scene"]["type"] == "fill")
        mindset = next(s for s in plan if s["scene"]["title"].startswith("Complex"))
        routine = next(s for s in plan if s["scene"]["title"].startswith("Two days"))
        self.assertEqual(gauge["label"], "")
        self.assertEqual(mindset["scene"]["kicker"], "MINDSET SHIFT")
        self.assertGreaterEqual(
            mindset["end"] - mindset["scene"]["steps"][-1]["at"], 1.0
        )
        self.assertEqual(len(routine["scene"]["steps"]), 2)
        self.assertGreaterEqual(
            routine["end"] - routine["scene"]["steps"][-1]["at"], 1.0
        )


    def test_fallback_explains_inaction_vs_incompetence_with_a_distinct_scene(self):
        opening = "More potential is wasted through inaction than incompetence."
        tokens = opening.split()
        step = 4.2 / len(tokens)
        words = [
            {"w": token, "s": round(0.5 + i * step, 3),
             "e": round(0.5 + (i + 0.85) * step, 3)}
            for i, token in enumerate(tokens)
        ] + sample_words()
        words.sort(key=lambda item: item["s"])
        plan = ep.sanitize(ep.fallback_scenes(words), words)
        thesis = next(span["scene"] for span in plan
                      if "potential" in span["scene"].get("title", "").lower())
        self.assertEqual(thesis["type"], "flow")
        self.assertEqual(len(thesis["steps"]), 3)
        self.assertIn("inaction", thesis["steps"][1]["text"].lower())
        self.assertIn("incompetence", thesis["steps"][2]["text"].lower())

    def test_split_an_action_transcription_still_plans_the_inaction_scene(self):
        opening = "More potential is wasted through an action than incompetence."
        tokens = opening.split()
        step = 4.2 / len(tokens)
        opening_words = [
            {"w": token, "s": round(0.5 + i * step, 3),
             "e": round(0.5 + (i + 0.85) * step, 3)}
            for i, token in enumerate(tokens)
        ]
        words = opening_words + sample_words()
        words.sort(key=lambda item: item["s"])
        plan = ep.sanitize(ep.fallback_scenes(words), words)
        thesis = next(span["scene"] for span in plan
                      if "potential" in span["scene"].get("title", "").lower())
        self.assertEqual(thesis["type"], "flow")
        self.assertEqual(len(thesis["steps"]), 3)
        self.assertIn("an action", thesis["steps"][1]["text"].lower())
        self.assertIn("incompetence", thesis["steps"][2]["text"].lower())

    def test_model_blueprint_is_grounded_and_sanitized(self):
        words = [
            {"w": token, "s": 5.0 + index * 0.6, "e": 5.2 + index * 0.6}
            for index, token in enumerate(
                "The quantum particle emits a signal that activates the detector".split()
            )
        ]
        raw = {
            "start": 5.0, "end": 9.0,
            "scene": {
                "type": "model",
                "title": "A particle activates the detector",
                "kicker": "THE SIGNAL",
                "visual_scene": {
                    "objects": [
                        {"id": "particle", "kind": "sphere", "label": "particle",
                         "side": "left", "at": 5.2},
                        {"id": "detector", "kind": "custom", "label": "detector",
                         "side": "right", "at": 6.5, "parts": [
                             {"shape": "box", "position": [0, 0, 0],
                              "scale": [1.0, 1.2, 0.3], "color": "blue"},
                             {"shape": "torus", "position": [0, 0.5, 0.2],
                              "scale": [0.7, 0.7, 0.2], "color": "amber"},
                         ]},
                    ],
                    "connections": [
                        {"from": "particle", "to": "detector", "relation": "feeds",
                         "evidence": "particle activates detector"},
                        {"from": "missing", "to": "detector", "relation": "blocks",
                         "evidence": "particle activates detector"},
                    ],
                    "actions": [
                        {"at": 6.5, "target": "detector", "action": "activate",
                         "evidence": "activates the detector"},
                        {"at": 7.0, "target": "missing", "action": "grow",
                         "evidence": "grows the particle"},
                        {"at": 7.1, "target": "particle", "action": "teleport",
                         "evidence": "teleports the particle"},
                    ],
                },
                "steps": [
                    {"at": 5.2, "icon": "star", "text": "quantum particle"},
                    {"at": 6.5, "icon": "phone", "text": "signal detector"},
                ],
            },
        }
        plan = ep.sanitize([raw], words)
        self.assertEqual(len(plan), 1)
        scene = plan[0]["scene"]
        self.assertEqual(scene["type"], "model")
        self.assertEqual([obj["id"] for obj in scene["visual_scene"]["objects"]],
                         ["particle", "detector"])
        self.assertEqual(len(scene["visual_scene"]["connections"]), 1)
        self.assertEqual(len(scene["visual_scene"]["actions"]), 1)
        self.assertEqual(scene["visual_scene"]["actions"][0]["action"], "activate")

    def test_clock_blueprint_is_grounded_and_sanitized(self):
        words = [
            {"w": token, "s": 1.0 + index * 0.45, "e": 1.2 + index * 0.45}
            for index, token in enumerate(
                "A guy spent a decade delaying the first 20 hours".split()
            )
        ]
        raw = [{
            "start": 1.0, "end": 5.5,
            "scene": {
                "type": "model",
                "title": "The first 20 hours",
                "kicker": "THE DELAY",
                "visual_scene": {
                    "objects": [
                        {"id": "decade", "kind": "clock", "label": "decade",
                         "side": "left", "at": 2.0},
                        {"id": "hours", "kind": "clock", "label": "first 20 hours",
                         "side": "right", "at": 3.5},
                    ],
                    "connections": [{
                        "from": "decade", "to": "hours", "relation": "blocks",
                        "evidence": "decade delaying the first 20 hours",
                    }],
                    "actions": [{
                        "at": 3.5, "target": "hours", "action": "block",
                        "evidence": "delaying the first 20 hours",
                    }],
                },
                "steps": [
                    {"at": 2.0, "icon": "clock", "text": "decade"},
                    {"at": 3.5, "icon": "clock", "text": "first 20 hours"},
                ],
            },
        }]
        plan = ep.sanitize(raw, words)
        self.assertIn("clock", ep.MODEL_KINDS)
        self.assertEqual(len(plan), 1)
        self.assertEqual(
            [obj["kind"] for obj in plan[0]["scene"]["visual_scene"]["objects"]],
            ["clock", "clock"],
        )
        self.assertEqual(len(plan[0]["scene"]["visual_scene"]["connections"]), 1)
        self.assertEqual(len(plan[0]["scene"]["visual_scene"]["actions"]), 1)

    def test_person_label_is_normalized_to_spoken_noun(self):
        words = [
            {"w": token, "s": 1.0 + index * 0.8, "e": 1.2 + index * 0.8}
            for index, token in enumerate("A guy learns guitar in twenty hours".split())
        ]
        raw = [{
            "start": 1.0, "end": 5.0,
            "scene": {
                "type": "model", "title": "A guy learns guitar",
                "kicker": "THE CLAIM",
                "visual_scene": {
                    "objects": [
                        {"id": "person", "kind": "person", "label": "person",
                         "side": "left", "at": 1.0},
                        {"id": "guitar", "kind": "guitar", "label": "guitar",
                         "side": "right", "at": 2.0},
                    ],
                    "connections": [{
                        "from": "person", "to": "guitar", "relation": "supports",
                        "evidence": "guy learns guitar",
                    }],
                    "actions": [{"at": 2.0, "target": "guitar", "action": "activate",
                                 "evidence": "learns guitar"}],
                },
            },
        }]
        plan = ep.sanitize(raw, words)
        self.assertEqual(len(plan), 1)
        self.assertEqual(plan[0]["scene"]["visual_scene"]["objects"][0]["label"], "guy")

    def test_late_model_object_reveals_are_spaced_instead_of_rejecting_scene(self):
        words = [
            {"w": token, "s": 10.0 + index * 2.8, "e": 10.2 + index * 2.8}
            for index, token in enumerate("guitar clock website twenty hours".split())
        ]
        raw = [{
            "start": 10.0, "end": 25.0,
            "scene": {
                "type": "model", "title": "Learning in twenty hours",
                "kicker": "THE RESULT",
                "visual_scene": {
                    "objects": [
                        {"id": "guitar", "kind": "guitar", "label": "guitar",
                         "side": "left", "at": 10.0},
                        {"id": "clock", "kind": "clock", "label": "twenty hours",
                         "side": "center", "at": 24.5},
                        {"id": "website", "kind": "custom", "label": "website",
                         "side": "right", "at": 25.0, "parts": [
                             {"shape": "box", "position": [0, 0, 0],
                              "scale": [0.6, 0.4, 0.1], "color": "blue"},
                             {"shape": "box", "position": [0, 0.3, 0],
                              "scale": [0.6, 0.4, 0.1], "color": "blue"},
                         ]},
                    ],
                    "connections": [{
                        "from": "clock", "to": "guitar", "relation": "feeds",
                        "evidence": "twenty hours guitar",
                    }],
                    "actions": [{"at": 25.0, "target": "website", "action": "activate",
                                 "evidence": "website"}],
                },
            },
        }]
        plan = ep.sanitize(raw, words)
        self.assertEqual(len(plan), 1)
        objects = plan[0]["scene"]["visual_scene"]["objects"]
        self.assertEqual(len(objects), 3)
        self.assertTrue(all(a["at"] < b["at"] for a, b in zip(objects, objects[1:])))

    def test_short_overlapping_model_beats_merge_into_one_visual_scene(self):
        words = [
            {"w": token, "s": 0.5 + index * 0.8, "e": 0.7 + index * 0.8}
            for index, token in enumerate("guy competent twenty hours people decade delaying".split())
        ]
        def model(start, end, title, label, second_label, second_id):
            return {
                "start": start, "end": end,
                "scene": {
                    "type": "model", "title": title, "kicker": "THE IDEA",
                    "visual_scene": {
                        "objects": [
                            {"id": "person", "kind": "person", "label": "guy",
                             "side": "left", "at": start},
                            {"id": second_id, "kind": "clock", "label": second_label,
                             "side": "right", "at": start + 1.0},
                        ],
                        "connections": [{
                            "from": "person", "to": second_id, "relation": "blocks",
                            "evidence": f"guy {second_label}",
                        }],
                        "actions": [{"at": start + 1.0, "target": second_id,
                                     "action": "block", "evidence": second_label}],
                    },
                },
            }
        raw = [
            model(0.5, 4.8, "Competence in twenty hours", "guy", "twenty hours", "hours"),
            model(2.5, 5.3, "A decade of delay", "guy", "decade", "decade"),
        ]
        plan = ep.sanitize(raw, words)
        self.assertEqual(len(plan), 1)
        self.assertGreaterEqual(len(plan[0]["scene"]["visual_scene"]["objects"]), 3)
        self.assertTrue(plan[0]["scene"]["title"].startswith("Competence"))

    def test_model_scene_promotes_unclassified_topic_to_3d(self):
        words = [
            {"w": token, "s": 2.0 + index * 0.65, "e": 2.3 + index * 0.65}
            for index, token in enumerate(
                "The quantum particle emits a signal that activates the detector".split()
            )
        ]
        raw = [{
            "start": 2.0, "end": 6.8,
            "scene": {
                "type": "model", "title": "A particle activates the detector",
                "kicker": "THE SIGNAL",
                "visual_scene": {
                    "objects": [
                        {"id": "particle", "kind": "sphere", "label": "particle",
                         "side": "left", "at": 2.2},
                        {"id": "detector", "kind": "custom", "label": "detector",
                         "side": "right", "at": 4.0, "parts": [
                             {"shape": "box", "position": [0, 0, 0],
                              "scale": [1, 1, 0.3], "color": "blue"},
                             {"shape": "torus", "position": [0, 0.5, 0],
                              "scale": [0.7, 0.7, 0.2], "color": "amber"},
                         ]},
                    ],
                    "connections": [{"from": "particle", "to": "detector", "relation": "feeds",
                                    "evidence": "particle activates detector"}],
                    "actions": [{"at": 4.0, "target": "detector", "action": "activate",
                                 "evidence": "activates the detector"}],
                },
                "steps": [
                    {"at": 2.2, "icon": "star", "text": "quantum particle"},
                    {"at": 4.0, "icon": "star", "text": "signal detector"},
                ],
            },
        }]
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "words.json"
            destination = Path(directory) / "explain.json"
            source.write_text(json.dumps(words), encoding="utf-8")
            raw_output = Path(directory) / "explain.raw.json"
            with patch.dict(os.environ, {
                "EXPLAIN_MODE": "auto",
                "EXPLAIN_VIDEO": "",
                "EXPLAIN_RAW_OUT": str(raw_output),
            }):
                with patch.object(sys, "argv", ["explain_plan.py", str(source), str(destination)]):
                    with patch.object(ep, "KEY", "test-key"), patch.object(ep, "LLM_ENABLED", True):
                        with patch.object(ep, "ask", return_value=raw):
                            ep.main()
            plan = json.loads(destination.read_text(encoding="utf-8"))
            raw_capture = json.loads(raw_output.read_text(encoding="utf-8"))
            self.assertEqual(raw_capture["status"], "success")
            self.assertEqual(raw_capture["api_status"], "success")
            self.assertEqual(raw_capture["spans"], raw)
            self.assertEqual(raw_capture["returned_scene_count"], 1)
            self.assertEqual(raw_capture["accepted_scene_count"], 1)
            self.assertEqual(raw_capture["diagnostics"][0]["status"], "accepted")
            self.assertEqual(plan["llm_returned_scene_count"], 1)
            self.assertEqual(plan["llm_accepted_scene_count"], 1)
        self.assertEqual(plan["planner"], "llm")
        self.assertIn(plan["llm_input_mode"], {"transcript_only", "transcript_and_frames"})
        self.assertEqual(plan["visual_profile"]["recommended"], "map3d")
        self.assertEqual(plan["visual_profile"]["rendered"], "map3d")
        self.assertTrue(plan["spans"][0]["scene"].get("visual_scene"))

    def test_single_grounded_object_with_spoken_action_is_salvaged(self):
        words = [
            {"w": "The", "s": 1.0, "e": 1.2},
            {"w": "screen", "s": 1.3, "e": 1.6},
            {"w": "pulses", "s": 2.0, "e": 2.3},
            {"w": "brightly", "s": 2.4, "e": 2.8},
            {"w": "throughout", "s": 5.1, "e": 5.5},
            {"w": "the", "s": 5.6, "e": 5.7},
            {"w": "night", "s": 5.8, "e": 6.1},
        ]
        raw = [{
            "start": 1.0, "end": 5.0,
            "scene": {
                "type": "model", "title": "The screen pulses",
                "kicker": "STATE CHANGE",
                "visual_scene": {
                    "objects": [{
                        "id": "screen", "kind": "phone", "label": "screen",
                        "side": "center", "at": 1.2,
                    }],
                    "actions": [{
                        "at": 2.0, "target": "screen", "action": "pulse",
                        "evidence": "screen pulses",
                    }],
                },
            },
        }]
        plan = ep.sanitize(raw, words)
        self.assertEqual(len(plan), 1)
        visual = plan[0]["scene"]["visual_scene"]
        self.assertEqual(len(visual["objects"]), 1)
        self.assertEqual(visual["actions"][0]["action"], "pulse")

    def test_rejected_scene_reports_specific_grounding_reason(self):
        words = [
            {"w": token, "s": 1.0 + index * 0.45, "e": 1.2 + index * 0.45}
            for index, token in enumerate("bright light reaches the room".split())
        ]
        raw = [{
            "start": 1.0, "end": 5.0,
            "scene": {
                "type": "model", "title": "Light in the room",
                "kicker": "THE IDEA",
                "visual_scene": {
                    "objects": [{
                        "id": "light", "kind": "sun", "label": "light",
                        "side": "center", "at": 1.1,
                    }],
                    "connections": [], "actions": [],
                },
            },
        }]
        diagnostics = []
        plan = ep.sanitize(raw, words, diagnostics=diagnostics)
        self.assertEqual(plan, [])
        self.assertEqual(diagnostics[0]["status"], "rejected")
        self.assertIn("no_grounded_relationship_or_state_change",
                      diagnostics[0]["reasons"])


    def test_model_vehicle_scene_reconstructs_evidence_from_transcript_words(self):
        words = [
            {"w": "tornado", "s": 28.20, "e": 28.48},
            {"w": "in", "s": 28.48, "e": 28.70},
            {"w": "Dallas,", "s": 28.70, "e": 29.00},
            {"w": "you", "s": 30.50, "e": 30.56},
            {"w": "had", "s": 30.56, "e": 30.72},
            {"w": "semi-truck", "s": 30.72, "e": 31.28},
            {"w": "trailers", "s": 31.28, "e": 31.56},
            {"w": "flying", "s": 31.56, "e": 31.82},
            {"w": "in", "s": 31.82, "e": 32.06},
            {"w": "the", "s": 32.06, "e": 32.16},
            {"w": "air.", "s": 32.16, "e": 32.32},
            {"w": "That's", "s": 33.18, "e": 33.46},
            {"w": "hard", "s": 33.46, "e": 33.72},
            {"w": "to", "s": 33.72, "e": 33.92},
            {"w": "describe.", "s": 33.92, "e": 34.50},
        ]
        raw = [{
            "start": 24.9, "end": 31.8,
            "scene": {
                "type": "model", "title": "Trailer flies in the air",
                "kicker": "THE CLAIM",
                "visual_scene": {
                    "objects": [
                        {"id": "trailer", "kind": "box", "label": "semi-truck trailer",
                         "side": "left", "at": 26.0},
                        {"id": "air", "kind": "sphere", "label": "air",
                         "side": "right", "at": 27.3},
                    ],
                    "connections": [{
                        "from": "trailer", "to": "air", "relation": "moves_to",
                        "evidence": "flew up in the air",
                    }],
                    "actions": [{
                        "at": 31.9, "target": "trailer", "action": "move_forward",
                        "evidence": "flew up in the air",
                    }],
                },
                "steps": [
                    {"at": 26.0, "icon": "truck", "text": "semi-truck trailer"},
                    {"at": 31.9, "icon": "arrow", "text": "flew up in the air"},
                ],
            },
        }]
        plan = ep.sanitize(raw, words)
        self.assertEqual(len(plan), 1)
        span = plan[0]
        visual = span["scene"]["visual_scene"]
        by_id = {item["id"]: item for item in visual["objects"]}
        self.assertEqual(by_id["trailer"]["kind"], "trailer")
        self.assertEqual(by_id["air"]["kind"], "wind")
        self.assertAlmostEqual(by_id["trailer"]["at"], 30.72, places=2)
        self.assertAlmostEqual(by_id["air"]["at"], 32.16, places=2)
        self.assertGreaterEqual(span["end"], 33.2)
        self.assertIn("semi-truck trailers flying in the air",
                      visual["connections"][0]["evidence"].lower())
        self.assertIn("semi-truck trailers flying in the air",
                      visual["actions"][0]["evidence"].lower())
        self.assertAlmostEqual(visual["actions"][0]["at"], 31.56, places=2)

    def test_generic_vehicle_motion_fallback_builds_tornado_trailer_air_scene(self):
        words = [
            {"w": "the", "s": 27.90, "e": 28.05},
            {"w": "tornado", "s": 28.20, "e": 28.48},
            {"w": "in", "s": 28.48, "e": 28.70},
            {"w": "Dallas", "s": 28.70, "e": 29.00},
            {"w": "you", "s": 30.50, "e": 30.56},
            {"w": "had", "s": 30.56, "e": 30.72},
            {"w": "semi-truck", "s": 30.72, "e": 31.28},
            {"w": "trailers", "s": 31.28, "e": 31.56},
            {"w": "flying", "s": 31.56, "e": 31.82},
            {"w": "in", "s": 31.82, "e": 32.06},
            {"w": "the", "s": 32.06, "e": 32.16},
            {"w": "air", "s": 32.16, "e": 32.32},
            {"w": "that's", "s": 33.18, "e": 33.46},
            {"w": "hard", "s": 33.46, "e": 33.72},
            {"w": "to", "s": 33.72, "e": 33.92},
            {"w": "describe", "s": 33.92, "e": 34.50},
        ]
        raw = ep.fallback_scenes(words)
        self.assertEqual(len(raw), 1)
        plan = ep.sanitize(raw, words)
        self.assertEqual(len(plan), 1)
        visual = plan[0]["scene"]["visual_scene"]
        by_id = {item["id"]: item for item in visual["objects"]}
        self.assertEqual({item["kind"] for item in visual["objects"]},
                         {"tornado", "trailer", "wind"})
        self.assertTrue(visual["connections"])
        self.assertTrue(visual["actions"])
        moving_object = by_id[visual["actions"][0]["target"]]
        self.assertEqual(moving_object["kind"], "trailer")
        self.assertEqual(visual["actions"][0]["action"], "rise")

    def test_generic_fallback_builds_a_sleep_light_melatonin_3d_explanation(self):
        transcript = (
            "A lot of bright light early in the day helps. But bright light after "
            "9 30 p.m. can quash your melatonin and make it difficult to sleep."
        )
        tokens = transcript.split()
        words = []
        cursor = 1.0
        for token in tokens:
            duration = max(0.16, min(0.32, len(token) * 0.018))
            words.append({"w": token, "s": round(cursor, 3),
                          "e": round(cursor + duration, 3)})
            cursor += duration + 0.08
        raw = ep.fallback_scenes(words)
        self.assertTrue(raw)
        self.assertEqual(raw[0]["scene"]["type"], "model")
        plan = ep.sanitize(raw, words)
        self.assertEqual(len(plan), 1)
        visual = plan[0]["scene"]["visual_scene"]
        self.assertEqual(
            {item["kind"] for item in visual["objects"]},
            {"sun", "molecule", "bed"},
        )
        self.assertTrue(visual["connections"])
        self.assertTrue(visual["actions"])
        self.assertIn("light", plan[0]["scene"]["title"].lower())

    def test_video_frame_sampler_embeds_small_frames(self):
        fake = type("Result", (), {"returncode": 0, "stdout": b"\\xff\\xd8sample-jpeg", "stderr": b""})()
        with patch.object(ep.os.path, "isfile", return_value=True):
            with patch.object(ep.subprocess, "run", return_value=fake) as run:
                with patch.object(ep, "VIDEO_FRAMES", 2):
                    frames = ep.extract_video_frames("source.mp4", 10.0, 3.0)
        self.assertEqual(len(frames), 2)
        self.assertEqual(frames[0][0], 1.6)
        self.assertEqual(frames[1][0], 5.0)
        self.assertEqual(len(run.call_args_list), 2)
        self.assertIn("4.600", run.call_args_list[0].args[0])

    def test_default_provider_is_nvidia_nim_nemotron_super_vl(self):
        self.assertEqual(ep.URL, "https://integrate.api.nvidia.com/v1")
        self.assertEqual(ep.MODEL, "nvidia/nemotron-3.5-super-vl-120b-a12b")

    def test_llm_request_includes_sampled_frames_as_image_inputs(self):
        class FakeResponse:
            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def read(self):
                return json.dumps({
                    "choices": [{"message": {"content": json.dumps({"spans": []})}}]
                }).encode("utf-8")

        frame = "ZmFrZS1qcGVn"
        with patch.object(ep, "extract_video_frames", return_value=[(3.0, frame)]):
            with patch.object(ep.urllib.request, "urlopen", return_value=FakeResponse()) as request:
                result = ep.ask(sample_words(), "source.mp4", 12.0)

        self.assertEqual(result, [])
        request_body = json.loads(request.call_args.args[0].data.decode("utf-8"))
        self.assertEqual(request_body["model"], ep.MODEL)
        self.assertEqual(request_body["max_tokens"], 8192)
        self.assertEqual(request_body["temperature"], 0.6)
        self.assertEqual(request_body["top_p"], 0.95)
        self.assertFalse(request_body["stream"])
        self.assertEqual(request_body["chat_template_kwargs"], {"enable_thinking": False})
        self.assertEqual(request_body["response_format"], {"type": "json_object"})
        content = request_body["messages"][1]["content"]
        image_parts = [part for part in content if part.get("type") == "image_url"]
        self.assertEqual(len(image_parts), 1)
        self.assertEqual(
            image_parts[0]["image_url"]["url"],
            "data:image/jpeg;base64," + frame,
        )
        self.assertEqual(image_parts[0]["image_url"]["detail"], "low")
        self.assertIn("sampled frames", content[0]["text"].lower())

    def test_transcript_only_request_sends_no_video_frames(self):
        class FakeResponse:
            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def read(self):
                return json.dumps({
                    "choices": [{"message": {"content": json.dumps({"spans": []})}}]
                }).encode("utf-8")

        with patch.object(ep, "VIDEO_FRAMES", 0):
            with patch.object(ep.urllib.request, "urlopen", return_value=FakeResponse()) as request:
                result = ep.ask(sample_words(), "source.mp4", 12.0)

        self.assertEqual(result, [])
        request_body = json.loads(request.call_args.args[0].data.decode("utf-8"))
        content = request_body["messages"][1]["content"]
        self.assertEqual(len(content), 1)
        self.assertEqual(content[0]["type"], "text")
        self.assertNotIn("sampled frames", content[0]["text"].lower())
        self.assertFalse(any(part.get("type") == "image_url" for part in content))

    def test_visual_planner_prompt_requires_explanatory_objects_and_actions(self):
        text = ep.prompt(sample_words(), ep.spoken(sample_words())[2], 2).lower()
        self.assertIn("2-4 related objects", text)
        self.assertIn("never use a generic step staircase", text)
        self.assertIn("sampled frames", text)
        self.assertIn("visual_scene", text)
        self.assertIn("character-led action is required", text)
        self.assertIn("animated stickman", text)
        self.assertIn("physically interacts", text)
        self.assertIn("keep the character visible", text)
        self.assertIn("short-practice versus long-delay comparison", text)
        self.assertIn("retreat or hesitate during the delay", text)
        self.assertIn("return and resume the task", text)

    def test_scenes_are_timed_and_do_not_overlap(self):
        words = sample_words()
        plan = ep.sanitize(ep.fallback_scenes(words), words)
        self.assertTrue(plan)
        for span in plan:
            self.assertGreaterEqual(span["start"], 0.5)
            self.assertGreaterEqual(span["end"] - span["start"], ep.MIN_SPAN)
            self.assertLessEqual(span["end"] - span["start"], ep.MAX_SPAN)
        for left, right in zip(plan, plan[1:]):
            self.assertGreaterEqual(right["start"], left["end"] + 0.39)

    def test_overlapping_llm_scenes_are_split_instead_of_silently_dropped(self):
        words = [
            {"w": token, "s": 0.5 + index * 0.55, "e": 0.75 + index * 0.55}
            for index, token in enumerate(
                "people spend a decade delaying the first twenty hours and lose potential".split()
            )
        ]
        raw = [
            {
                "start": 0.5, "end": 5.0,
                "scene": {
                    "type": "flow", "title": "The claim", "kicker": "THE CLAIM",
                    "steps": [
                        {"at": 0.7, "text": "people", "icon": "person"},
                        {"at": 1.8, "text": "decade", "icon": "clock"},
                    ],
                },
            },
            {
                "start": 2.5, "end": 7.5,
                "scene": {
                    "type": "flow", "title": "The delay", "kicker": "THE PROBLEM",
                    "steps": [
                        {"at": 3.0, "text": "delaying", "icon": "clock"},
                        {"at": 4.0, "text": "hours", "icon": "clock"},
                    ],
                },
            },
        ]
        plan = ep.sanitize(raw, words)
        self.assertEqual(len(plan), 2)
        self.assertLessEqual(plan[0]["end"], plan[1]["start"] - 0.39)
        for span in plan:
            self.assertGreaterEqual(span["end"] - span["start"], 2.5)
            for step in span["scene"]["steps"]:
                self.assertGreaterEqual(step["at"], span["start"])
                self.assertLess(step["at"], span["end"])

    def test_plan_records_the_rendered_visual_profile(self):
        words = sample_words()
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "words.json"
            destination = Path(directory) / "explain.json"
            source.write_text(json.dumps(words), encoding="utf-8")
            with patch.dict(os.environ, {"EXPLAIN_MODE": "drawn"}):
                with patch.object(sys, "argv", ["explain_plan.py", str(source), str(destination)]):
                    with patch.object(ep, "KEY", ""), patch.object(ep, "LLM_ENABLED", False):
                        ep.main()
            plan = json.loads(destination.read_text(encoding="utf-8"))
            self.assertEqual(plan["visual_profile"]["recommended"], "drawn")
            self.assertEqual(plan["visual_profile"]["rendered"], "drawn")
            self.assertEqual(plan["llm_status"], "disabled")
            self.assertEqual(plan["llm_provider"], "nvidia_nim")

    def test_explicit_map3d_mode_uses_threejs_scene_segments(self):
        words = sample_words()
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "words.json"
            destination = Path(directory) / "explain.json"
            source.write_text(json.dumps(words), encoding="utf-8")
            with patch.dict(os.environ, {"EXPLAIN_MODE": "map3d"}):
                with patch.object(sys, "argv", ["explain_plan.py", str(source), str(destination)]):
                    with patch.object(ep, "KEY", ""), patch.object(ep, "LLM_ENABLED", False):
                        ep.main()
            plan = json.loads(destination.read_text(encoding="utf-8"))
            self.assertEqual(plan["visual_profile"]["rendered"], "map3d")
            self.assertEqual(len(plan["spans"]), 3)
            self.assertTrue(all(span["scene"]["type"] == "map3d" for span in plan["spans"]))
            self.assertTrue(all(span["scene"]["treatment"] == "cinematic" for span in plan["spans"]))

    def test_explicit_noir3d_mode_uses_noir_treatment(self):
        words = sample_words()
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "words.json"
            destination = Path(directory) / "explain.json"
            source.write_text(json.dumps(words), encoding="utf-8")
            with patch.dict(os.environ, {"EXPLAIN_MODE": "noir3d"}):
                with patch.object(sys, "argv", ["explain_plan.py", str(source), str(destination)]):
                    with patch.object(ep, "KEY", ""), patch.object(ep, "LLM_ENABLED", False):
                        ep.main()
            plan = json.loads(destination.read_text(encoding="utf-8"))
            self.assertEqual(plan["visual_profile"]["rendered"], "noir3d")
            self.assertTrue(all(span["scene"]["type"] == "noir3d" for span in plan["spans"]))
            self.assertTrue(all(span["scene"]["treatment"] == "noir" for span in plan["spans"]))

    def test_cli_uses_fallback_when_no_llm_key_is_available(self):
        words = sample_words()
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "words.json"
            destination = Path(directory) / "explain.json"
            source.write_text(json.dumps(words), encoding="utf-8")
            with patch.object(sys, "argv", ["explain_plan.py", str(source), str(destination)]):
                with patch.object(ep, "KEY", ""), patch.object(ep, "LLM_ENABLED", False):
                    ep.main()
            plan = json.loads(destination.read_text(encoding="utf-8"))
            self.assertEqual(plan["planner"], "rules")
            self.assertEqual(len(plan["spans"]), 3)


    def test_model_scene_reveals_subjects_early_and_holds_them_on_screen(self):
        words = [
            {"w": token, "s": 1.0 + index * 0.45, "e": 1.2 + index * 0.45}
            for index, token in enumerate(
                "The particle emits a signal that activates the detector".split()
            )
        ]
        words.extend([
            {"w": "later", "s": 5.6, "e": 5.8},
            {"w": "today", "s": 5.9, "e": 6.1},
        ])
        raw = [{
            "start": 1.0, "end": 5.5,
            "scene": {
                "type": "model",
                "title": "A particle activates the detector",
                "kicker": "THE SIGNAL",
                "visual_scene": {
                    "objects": [
                        {"id": "particle", "kind": "sphere", "label": "particle",
                         "side": "left", "at": 2.8},
                        {"id": "detector", "kind": "custom", "label": "detector",
                         "side": "right", "at": 5.3, "parts": [
                             {"shape": "box", "position": [0, 0, 0],
                              "scale": [1.0, 1.2, 0.3], "color": "blue"},
                             {"shape": "torus", "position": [0, 0.5, 0.2],
                              "scale": [0.7, 0.7, 0.2], "color": "amber"},
                         ]},
                    ],
                    "connections": [{
                        "from": "particle", "to": "detector", "relation": "feeds",
                        "evidence": "particle activates detector",
                    }],
                    "actions": [{
                        "at": 5.3, "target": "detector", "action": "activate",
                        "evidence": "activates the detector",
                    }],
                },
                "steps": [
                    {"at": 2.8, "icon": "star", "text": "particle"},
                    {"at": 5.3, "icon": "star", "text": "detector"},
                ],
            },
        }]
        plan = ep.sanitize(raw, words)
        self.assertEqual(len(plan), 1)
        scene = plan[0]["scene"]
        objects = scene["visual_scene"]["objects"]
        self.assertEqual([obj["at"] for obj in objects], [1.55, 4.35])
        self.assertEqual([step["at"] for step in scene["steps"]], [1.55, 4.35])
        self.assertGreaterEqual(plan[0]["end"] - objects[-1]["at"], 1.15)
        self.assertGreaterEqual(
            scene["visual_scene"]["actions"][0]["at"], objects[-1]["at"]
        )


class CriticalSceneSupplementTests(unittest.TestCase):
    def test_llm_plan_gets_missing_complex_to_attainable_scene(self):
        words = sample_words()
        raw = [
            {"start": 1.0, "end": 4.0, "scene": {
                "type": "flow", "title": "The spoken sequence", "kicker": "THE IDEA",
                "steps": [
                    {"at": 1.0, "text": "TED Talk", "icon": "star"},
                    {"at": 2.0, "text": "guitar", "icon": "star"},
                ],
            }},
            {"start": 8.0, "end": 11.0, "scene": {
                "type": "flow", "title": "Learning guitar", "kicker": "THE EXAMPLE",
                "steps": [
                    {"at": 8.1, "text": "guy", "icon": "person"},
                    {"at": 9.0, "text": "guitar", "icon": "star"},
                ],
            }},
            {"start": 24.0, "end": 28.5, "scene": {
                "type": "flow", "title": "Two days, fully focused", "kicker": "THE ROUTINE",
                "steps": [
                    {"at": 24.4, "text": "two days", "icon": "calendar"},
                    {"at": 27.6, "text": "focused", "icon": "clock"},
                ],
            }},
        ]
        accepted = ep.sanitize(raw, words)
        self.assertEqual(len(accepted), 3)
        supplemented, labels = ep.supplement_critical_visual_claims(accepted, raw, words)
        self.assertEqual(labels, ["MINDSET SHIFT"])
        self.assertEqual(len(supplemented), 4)
        mindset = next(item for item in supplemented if item["scene"]["kicker"] == "MINDSET SHIFT")
        self.assertIn("complex", mindset["scene"]["title"].lower())
        self.assertIn("attainable", mindset["scene"]["title"].lower())
        self.assertLess(mindset["end"], 24.0)

    def test_guitar_example_is_added_only_when_a_spoken_play_verb_exists(self):
        words = sample_words()
        guitar_scene = ep.guitar_play_supplement(words)
        self.assertIsNotNone(guitar_scene)
        self.assertEqual(guitar_scene["scene"]["visual_scene"]["objects"][0]["kind"], "guitar")
        action = guitar_scene["scene"]["visual_scene"]["actions"][0]
        self.assertEqual(action["action"], "play")
        self.assertIn("play", action["evidence"].lower())
        self.assertIn("guitar", action["evidence"].lower())
        self.assertEqual(len(ep.sanitize([guitar_scene], words)), 1)

    def test_missing_guitar_and_mindset_beats_are_supplemented_together(self):
        words = sample_words()
        raw = [{
            "start": 24.0, "end": 28.5, "scene": {
                "type": "flow", "title": "Two days, fully focused", "kicker": "THE ROUTINE",
                "steps": [
                    {"at": 24.4, "text": "two days", "icon": "calendar"},
                    {"at": 27.6, "text": "focused", "icon": "clock"},
                ],
            },
        }]
        accepted = ep.sanitize(raw, words)
        self.assertEqual(len(accepted), 1)
        supplemented, labels = ep.supplement_critical_visual_claims(accepted, raw, words)
        self.assertEqual(labels, ["MINDSET SHIFT", "GUITAR EXAMPLE"])
        self.assertEqual(len(supplemented), 3)

    def test_does_not_duplicate_an_existing_mindset_scene(self):
        words = sample_words()
        raw = [{
            "start": 16.5, "end": 23.5, "scene": {
                "type": "flow", "title": "Complex tasks feel attainable",
                "kicker": "MINDSET SHIFT",
                "steps": [
                    {"at": 17.0, "text": "complex tasks", "icon": "brain"},
                    {"at": 21.0, "text": "more attainable", "icon": "bolt"},
                ],
            },
        }]
        accepted = ep.sanitize(raw, words)
        supplemented, labels = ep.supplement_critical_visual_claims(accepted, raw, words)
        self.assertEqual(labels, ["GUITAR EXAMPLE"])
        self.assertEqual(len(supplemented), len(accepted) + 1)


    def test_rebuilds_missing_delay_guitar_and_mindset_actions_from_timed_speech(self):
        words = []

        def add_phrase(phrase, start, step):
            for index, token in enumerate(phrase.split()):
                at = start + index * step
                words.append({"w": token, "s": round(at, 3), "e": round(at + step * 0.88, 3)})

        add_phrase("you can get competent at nearly anything in 20 hours", 0.5, 0.22)
        add_phrase("the problem is most people spend a decade delaying the first 20 hours", 3.0, 0.22)
        add_phrase("the guy talked about how he learned how to play the guitar in 20 hours", 9.2, 0.25)
        add_phrase("I learned to play the guitar", 15.3, 0.22)
        add_phrase("but all of a sudden", 16.1, 0.20)
        add_phrase("complex tasks or seemingly complex tasks felt much more attainable", 16.9, 0.65)

        raw = [
            {
                "start": 0.5, "end": 7.0,
                "scene": {
                    "type": "model", "title": "Competent in 20 hours", "kicker": "THE CLAIM",
                    "visual_scene": {
                        "objects": [
                            {"id": "guy", "kind": "person", "label": "guy", "side": "left", "at": 0.7},
                            {"id": "clock", "kind": "clock", "label": "20 hours", "side": "right", "at": 1.4},
                        ],
                        "connections": [],
                        "actions": [{"at": 1.4, "target": "clock", "action": "pulse",
                                     "evidence": "20 hours"}],
                    },
                },
            },
            {
                "start": 2.7, "end": 7.4,
                "scene": {
                    "type": "model", "title": "Decade of delay", "kicker": "THE PROBLEM",
                    "visual_scene": {
                        "objects": [
                            {"id": "person", "kind": "person", "label": "people", "side": "left", "at": 3.2},
                            {"id": "decade", "kind": "clock", "label": "decade", "side": "right", "at": 4.1},
                        ],
                        "connections": [],
                        "actions": [{"at": 4.1, "target": "decade", "action": "pulse",
                                     "evidence": "decade"}],
                    },
                    "steps": [
                        {"at": 3.2, "text": "people", "icon": "person"},
                        {"at": 4.1, "text": "first hours", "icon": "clock"},
                    ],
                },
            },
            {
                "start": 12.0, "end": 24.0,
                "scene": {
                    "type": "model", "title": "Complex tasks become attainable",
                    "kicker": "THE TRANSFORMATION",
                    "visual_scene": {
                        "objects": [
                            {"id": "guitar", "kind": "guitar", "label": "guitar", "side": "left", "at": 12.0},
                            {"id": "website", "kind": "laptop", "label": "website", "side": "right", "at": 22.0},
                        ],
                        "connections": [],
                        "actions": [{"at": 20.0, "target": "website", "action": "activate",
                                     "evidence": "attainable website"}],
                    },
                },
            },
        ]
        accepted = ep.sanitize(raw, words)
        self.assertTrue(accepted)
        # Simulate the prior planner's bad evidence re-anchor: it pushed this
        # transformation to the later website mention instead of the spoken claim.
        for item in accepted:
            if "attainable" in item["scene"]["title"].lower():
                item["start"], item["end"] = 22.38, 28.38
        rebuilt, labels = ep.supplement_critical_visual_claims(accepted, raw, words)

        self.assertEqual(labels, ["TIME COMPARISON", "MINDSET SHIFT", "GUITAR EXAMPLE"])
        self.assertEqual(len(rebuilt), 3)
        titles = [item["scene"]["title"].lower() for item in rebuilt]
        self.assertTrue(any("competent in 20 hours vs a decade" in title for title in titles))
        self.assertIn("competent in 20 hours vs a decade", titles)
        self.assertIn("play the guitar", titles)
        guitar_scene = next(
            item for item in rebuilt
            if item["scene"]["title"] == "Play the guitar"
        )
        guitar_visual = guitar_scene["scene"]["visual_scene"]
        guitar_action = guitar_visual["actions"][0]
        guitar_time = next(
            float(word["s"]) for word in words
            if word["w"].lower().rstrip(".,;:!?") == "play"
            and float(guitar_scene["start"]) <= float(word["s"]) <= float(guitar_scene["end"])
        )
        self.assertEqual(guitar_action["action"], "play")
        self.assertLessEqual(guitar_scene["start"], guitar_time)
        self.assertGreaterEqual(guitar_scene["end"], guitar_time + 0.8)
        mindset = next(item for item in rebuilt if "attainable" in item["scene"]["title"].lower())
        complex_at = next(word["s"] for word in words if word["w"].lower() == "complex")
        attainable_at = next(word["e"] for word in words if word["w"].lower().rstrip(".") == "attainable")
        self.assertLessEqual(mindset["start"], complex_at + 0.8)
        self.assertGreaterEqual(mindset["end"], attainable_at - 0.2)
        self.assertTrue(all(right["start"] >= left["end"] + 0.39
                            for left, right in zip(rebuilt, rebuilt[1:])))

    def test_guitar_action_includes_a_later_repeated_play_through(self):
        words = []

        def add_phrase(phrase, start, step=0.25):
            for index, token in enumerate(phrase.split()):
                at = start + index * step
                words.append({"w": token, "s": round(at, 3), "e": round(at + step * 0.85, 3)})

        add_phrase("the guy learned to play the guitar in 20 hours", 5.0)
        add_phrase("then I learned to play the guitar again", 10.0)
        scene = ep.guitar_play_supplement(words)
        self.assertIsNotNone(scene)
        second_guitar_end = next(word["e"] for word in reversed(words)
                                 if word["w"].lower().rstrip(".,!?") == "guitar")
        self.assertGreaterEqual(scene["end"], second_guitar_end)


class IndependentActionSplitTests(unittest.TestCase):
    def test_splits_distant_guitar_and_website_actions_into_separate_scenes(self):
        words = []
        def add_phrase(phrase, start, step=0.38):
            for index, token in enumerate(phrase.split()):
                at = start + index * step
                words.append({"w": token, "s": round(at, 3), "e": round(at + step * 0.85, 3)})

        add_phrase("guy talked about how he learned how to play the guitar in 20 hours", 10.0)
        add_phrase("in 20 hours I can have a website", 27.0)
        raw = [{
            "start": 10.0, "end": 20.0,
            "scene": {
                "type": "model", "title": "Guitar to website", "kicker": "THE MECHANISM",
                "visual_scene": {
                    "objects": [
                        {"id": "guitar", "kind": "guitar", "label": "guitar", "side": "left", "at": 10.8},
                        {"id": "website", "kind": "laptop", "label": "website", "side": "right", "at": 31.0},
                    ],
                    "connections": [],
                    "actions": [
                        {"at": 12.0, "target": "guitar", "action": "play",
                         "evidence": "learned how to play the guitar"},
                        {"at": 31.0, "target": "website", "action": "build",
                         "evidence": "in 20 hours I can have a website"},
                    ],
                },
            },
        }]
        split, extra_count = ep.split_independent_action_spans(raw, words)
        self.assertEqual(extra_count, 1)
        self.assertEqual(len(split), 2)
        self.assertEqual([item["scene"]["visual_scene"]["objects"][0]["kind"] for item in split],
                         ["guitar", "laptop"])
        self.assertEqual([item["scene"]["visual_scene"]["actions"][0]["action"] for item in split],
                         ["play", "build"])
        self.assertLess(split[0]["end"], split[1]["start"])
        accepted = ep.sanitize(split, words)
        self.assertEqual(len(accepted), 2)
        self.assertLess(accepted[0]["end"], accepted[1]["start"])

    def test_keeps_nearby_actions_in_a_single_storyboard(self):
        words = []
        for index, token in enumerate("person moves forward and then rises".split()):
            at = 5.0 + index * 0.35
            words.append({"w": token, "s": round(at, 3), "e": round(at + 0.28, 3)})
        raw = [{
            "start": 4.5, "end": 9.5,
            "scene": {
                "type": "model", "title": "A person moves and rises",
                "visual_scene": {
                    "objects": [{"id": "person", "kind": "person", "label": "person",
                                 "side": "center", "at": 5.0}],
                    "connections": [],
                    "actions": [
                        {"at": 5.5, "target": "person", "action": "move_forward",
                         "evidence": "person moves forward"},
                        {"at": 6.2, "target": "person", "action": "rise",
                         "evidence": "then rises"},
                    ],
                },
                "steps": [
                    {"at": 5.0, "text": "person", "icon": "person"},
                    {"at": 6.0, "text": "rises", "icon": "arrow"},
                ],
            },
        }]
        split, extra_count = ep.split_independent_action_spans(raw, words)
        self.assertEqual(extra_count, 0)
        self.assertEqual(len(split), 1)


class SemanticActionTests(unittest.TestCase):
    def test_specialized_actions_anchor_to_the_spoken_verb(self):
        cases = {
            "play": ["The", "guy", "learned", "to", "play", "guitar"],
            "build": ["I", "can", "build", "a", "website"],
            "type": ["I", "am", "typing", "a", "page"],
            "strum": ["he", "is", "strumming", "the", "guitar"],
            "fall": ["the", "object", "fell", "down"],
        }
        expected = {"play": 4, "build": 2, "type": 2, "strum": 2, "fall": 2}
        for action, tokens in cases.items():
            with self.subTest(action=action):
                words = [
                    {"w": token, "s": float(index), "e": float(index) + 0.4}
                    for index, token in enumerate(tokens)
                ]
                self.assertEqual(
                    ep.action_word_index(words, action, 0, len(words) - 1),
                    expected[action],
                )

    def test_storyboard_prompt_requires_subject_specific_interaction(self):
        text = ep.prompt(sample_words(), "0.0:learned 1.0:play 2.0:guitar").lower()
        self.assertIn("not the generic action 'activate'", text)
        self.assertIn("for instruments use play/practice/strum", text)
        self.assertIn("for software or a website use type/build/assemble/create", text)


if __name__ == "__main__":
    unittest.main()
