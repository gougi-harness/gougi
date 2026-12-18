# SPDX-License-Identifier: Apache-2.0
"""Plan v2 tests (stage 1): validator codes, deterministic expansion,
the repair loop, all on pure functions and stubbed planner callables.
"""
import unittest
import tests  # noqa: F401  (shared fixture)

from gougi.core import plan_v2, plan_validate
from gougi.core.plan_validate import PlanError

SEATS = ["seat-b", "seat-c", "seat-a", "seat-d"]
INSTRUCTION = "冬の夜明けっぽい曲を作ってください。ピアノ中心で。"
IDENTITY = {"slug": "music-20261208-8f21", "sha256": "ab" * 32}
CATALOG = plan_v2.load_catalog()

GOOD_FILL = {
    "template": "music_production",
    "brief": {"title": "冬の夜明け", "deliverable": "デモ一式",
              "constraints": ["ピアノ中心"],
              "source_quote": "冬の夜明けっぽい曲を作ってください"},
    "fill": {"compose": {"seat": "seat-b"},
             "lyrics": {"seat": "seat-c", "include": True},
             "arrange": {"seat": "seat-a", "note": "控えめに"},
             "sound_design": {"include": False},
             "mix": {"seat": "seat-d"},
             "integrate": {"seat": "seat-a"}},
    "announce": "作曲から進めます。",
}


def codes(errors):
    return [e.code for e in errors]


class ValidateFillTest(unittest.TestCase):
    def validate(self, fill, instruction=INSTRUCTION):
        return plan_validate.validate_fill(fill, CATALOG, SEATS,
                                           instruction)

    def test_good_fill_passes(self):
        self.assertEqual([], self.validate(GOOD_FILL))

    def test_non_dict_is_e_json(self):
        self.assertEqual(["E_JSON"], codes(self.validate(None)))

    def test_unknown_template(self):
        fill = dict(GOOD_FILL, template="nope")
        self.assertEqual(["E_TEMPLATE_UNKNOWN"], codes(self.validate(fill)))

    def test_unknown_seat_and_slot(self):
        import copy
        fill = copy.deepcopy(GOOD_FILL)
        fill["fill"]["mix"] = {"seat": "kimi2"}
        fill["fill"]["bogus"] = {"seat": "seat-b"}
        self.assertEqual(["E_SEAT_UNKNOWN", "E_SLOT_UNKNOWN"],
                         codes(self.validate(fill)))

    def test_missing_required_slot(self):
        import copy
        fill = copy.deepcopy(GOOD_FILL)
        del fill["fill"]["compose"]
        self.assertIn("E_SLOT_MISSING", codes(self.validate(fill)))

    def test_include_false_on_required(self):
        import copy
        fill = copy.deepcopy(GOOD_FILL)
        fill["fill"]["compose"] = {"seat": "seat-b", "include": False}
        self.assertIn("E_INCLUDE_REQUIRED", codes(self.validate(fill)))

    def test_quote_mismatch(self):
        import copy
        fill = copy.deepcopy(GOOD_FILL)
        fill["brief"]["source_quote"] = "夏の曲を作ってください"
        self.assertIn("E_QUOTE_MISMATCH", codes(self.validate(fill)))

    def test_quote_normalization_allows_punctuation_drift(self):
        import copy
        fill = copy.deepcopy(GOOD_FILL)
        fill["brief"]["source_quote"] = "冬の夜明けっぽい曲を作ってください。"
        self.assertEqual([], self.validate(fill))

    def test_empty_constraints_are_fine(self):
        import copy
        fill = copy.deepcopy(GOOD_FILL)
        fill["brief"]["constraints"] = []
        self.assertEqual([], self.validate(fill))

    def test_note_too_long(self):
        import copy
        fill = copy.deepcopy(GOOD_FILL)
        fill["fill"]["arrange"] = {"seat": "seat-a", "note": "x" * 201}
        self.assertIn("E_NOTE_TOO_LONG", codes(self.validate(fill)))


class ExpandTest(unittest.TestCase):
    def expand(self, fill=GOOD_FILL):
        return plan_v2.expand_template(
            CATALOG["music_production"], fill, IDENTITY["slug"],
            brief_sha256=IDENTITY["sha256"], plan_ref="c_8f21#1",
            case_id="c_8f21")

    def test_design_example_expands_and_validates(self):
        plan = self.expand()
        self.assertEqual([], plan_validate.validate_plan_v2(
            plan, SEATS, identity=IDENTITY))
        by_id = {n["id"]: n for n in plan["nodes"]}
        self.assertNotIn("sound_design", by_id)  # include:false dropped
        self.assertEqual("seat-a", plan["integrator"] and
                         by_id["integrate"]["seat"])
        finals = {(i["artifact"], i["mode"])
                  for i in by_id["integrate"]["inputs"]}
        self.assertEqual({("arrangement", "blocking"),
                          ("lyrics", "optional"),
                          ("mix_notes", "blocking")}, finals)
        self.assertIn("（補足: 控えめに）", by_id["arrange"]["scope"])
        paths = {a["id"]: a["path"] for a in plan["artifacts"]}
        self.assertEqual(
            "work/music-20261208-8f21/compose/base_song.md",
            paths["base_song"])

    def test_blocking_input_to_dropped_slot_is_an_expand_error(self):
        template = {
            "id": "t", "version": 1,
            "slots": {
                "a": {"optional": True, "participation": "optional",
                      "task": "A", "scope": "", "inputs": [],
                      "outputs": {"x": {"file": "x.md", "kind": "doc",
                                        "final": True}}},
                "b": {"optional": False, "participation": "required",
                      "task": "B", "scope": "",
                      "inputs": [["x", "blocking"]],
                      "outputs": {"y": {"file": "y.md", "kind": "doc",
                                        "final": True}}},
                "integrate": {"optional": False,
                              "participation": "required",
                              "role": "integrator", "task": "統合",
                              "scope": "", "inputs": "$finals",
                              "outputs": {"d": {"file": "d.md",
                                                "kind": "deliverable"}}},
            }}
        fill = {"template": "t", "brief": {}, "announce": "x",
                "fill": {"a": {"include": False},
                         "b": {"seat": "seat-b"},
                         "integrate": {"seat": "seat-b"}}}
        with self.assertRaises(plan_v2.ExpandError) as caught:
            plan_v2.expand_template(template, fill, "case-20260101-0001")
        self.assertEqual("E_INPUT_UNKNOWN", caught.exception.error.code)
        self.assertFalse(caught.exception.error.repairable)


class ValidatePlanTest(unittest.TestCase):
    def plan(self):
        return plan_v2.expand_template(
            CATALOG["music_production"], GOOD_FILL, IDENTITY["slug"],
            brief_sha256=IDENTITY["sha256"], plan_ref="c_8f21#1",
            case_id="c_8f21")

    def test_cycle_detected(self):
        plan = self.plan()
        for node in plan["nodes"]:
            if node["id"] == "compose":
                node["inputs"] = [{"artifact": "mix_notes",
                                   "mode": "optional"}]
        self.assertIn("E_CYCLE", codes(plan_validate.validate_plan_v2(
            plan, SEATS, identity=IDENTITY)))

    def test_path_collision_detected(self):
        plan = self.plan()
        plan["artifacts"][1]["path"] = plan["artifacts"][0]["path"]
        self.assertIn("E_PATH_COLLISION",
                      codes(plan_validate.validate_plan_v2(
                          plan, SEATS, identity=IDENTITY)))

    def test_identity_mismatch_detected(self):
        plan = self.plan()
        other = {"slug": "music-20261208-9999", "sha256": "cd" * 32}
        self.assertIn("E_CASE_IDENTITY",
                      codes(plan_validate.validate_plan_v2(
                          plan, SEATS, identity=other)))

    def test_dead_output_detected(self):
        plan = self.plan()
        plan["artifacts"].append({
            "id": "orphan", "path": "work/%s/compose/orphan.md"
            % IDENTITY["slug"], "owner": "compose", "kind": "doc",
            "final": False})
        for node in plan["nodes"]:
            if node["id"] == "compose":
                node["outputs"].append("orphan")
        self.assertIn("E_DEAD_OUTPUT",
                      codes(plan_validate.validate_plan_v2(
                          plan, SEATS, identity=IDENTITY)))


class RepairLoopTest(unittest.TestCase):
    def ctx(self):
        return {"instruction": INSTRUCTION, "seats": SEATS,
                "identity": IDENTITY, "plan_ref": "c_8f21#1",
                "case_id": "c_8f21", "fallback_seat": "seat-b"}

    def test_first_pass_success(self):
        plan, log, fallback = plan_v2.plan_with_repair(
            self.ctx(), lambda ctx: GOOD_FILL,
            lambda ctx, fill, errors: self.fail("no repair expected"))
        self.assertFalse(fallback)
        self.assertEqual([], log)
        self.assertEqual("music_production", plan["template"]["id"])

    def test_repair_then_pass(self):
        import copy
        bad = copy.deepcopy(GOOD_FILL)
        bad["fill"]["mix"] = {"seat": "kimi2"}
        calls = []

        def repair(ctx, fill, errors):
            calls.append(errors)
            fixed = copy.deepcopy(fill)
            fixed["fill"]["mix"] = {"seat": "seat-d"}
            return fixed

        plan, log, fallback = plan_v2.plan_with_repair(
            self.ctx(), lambda ctx: bad, repair)
        self.assertFalse(fallback)
        self.assertEqual(1, len(log))
        self.assertEqual("E_SEAT_UNKNOWN", log[0]["errors"][0]["code"])
        self.assertEqual(1, len(calls))

    def test_unfixable_fill_falls_back_to_solo(self):
        plan, log, fallback = plan_v2.plan_with_repair(
            self.ctx(), lambda ctx: None,
            lambda ctx, fill, errors: None)
        self.assertTrue(fallback)
        self.assertEqual("solo", plan["template"]["id"])
        self.assertEqual("plan/v2", plan["schema"])
        self.assertEqual([], plan_validate.validate_plan_v2(
            plan, SEATS, identity=IDENTITY))


if __name__ == "__main__":
    unittest.main()
