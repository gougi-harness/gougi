# SPDX-License-Identifier: Apache-2.0
"""Invariant checker tests (plan v2 stage 3, design section 6):
a clean v2 flow reports nothing, hand-planted breaches are each
detected, and the 2026-12-08 incident fixture replays the failure
shapes with the counts measured from the production ledger."""
import json
import tests  # noqa: F401  (shared fixture)
import unittest
from pathlib import Path

from gougi.core import dataflow, invariants, orchestrate, plan_v2, triage
from gougi.core.store import now_iso
from tests.test_dataflow import StoreGateBase, _chain_plan

FIXTURES = Path(__file__).parent / "fixtures" / "incident_20261208"


def _codes(violations):
    return [v.code for v in violations]


class CleanFlowTest(StoreGateBase):
    def _run_chain_to_integration(self):
        plan = _chain_plan()
        self.add_case()
        orch = self.orch()
        orch["schema"] = 2
        with self.store.transaction() as cur:
            orchestrate._kv_set(
                cur, orchestrate._kv_key("case-1", "orch"), orch)
            orchestrate._kv_set(
                cur, orchestrate._kv_key("case-1", "plan"), plan)
            dataflow.insert_nodes(cur, "case-1", plan)
            orchestrate._release_ready_v2(
                cur, self.store, "case-1", plan, orch)
        # a and s run first; finish both, then b, then c.
        for node, path in (("a", "auto/seat-b/work/s/a/x.md"),
                           ("s", "auto/seat-a/work/s/s/w.md"),
                           ("b", "auto/seat-c/work/s/b/y.md"),
                           ("c", "auto/seat-b/work/s/c/z.md")):
            states = self.node_states()
            dispatch_id = states[node][2]
            self.assertIsNotNone(dispatch_id, node)
            self.set_dispatch_status(dispatch_id, "SUCCEEDED")
            self.add_registry_row(dispatch_id, path)
            orchestrate._advance_work(self.store, "case-1", None)
        states = self.node_states()
        self.assertEqual("DONE", states["c"][0])

    def test_clean_case_has_no_violations(self):
        self._run_chain_to_integration()
        with self.store.transaction() as cur:
            violations = invariants.check_case(cur, "case-1")
        self.assertEqual([], violations)


class PlantedBreachTest(StoreGateBase):
    def _start(self):
        plan = _chain_plan()
        self.add_case()
        orch = self.orch()
        orch["schema"] = 2
        with self.store.transaction() as cur:
            orchestrate._kv_set(
                cur, orchestrate._kv_key("case-1", "orch"), orch)
            orchestrate._kv_set(
                cur, orchestrate._kv_key("case-1", "plan"), plan)
            dataflow.insert_nodes(cur, "case-1", plan)
            created = orchestrate._release_ready_v2(
                cur, self.store, "case-1", plan, orch)
        return plan, created

    def _check(self):
        with self.store.transaction() as cur:
            return invariants.check_case(cur, "case-1")

    def test_i1_from_recorded_foreign_output(self):
        self._start()
        with self.store.transaction() as cur:
            cur.execute(
                "INSERT INTO audit_events (case_id, plan_rev, node_id, "
                "dispatch_id, attempt, kind, severity, path, created_at) "
                "VALUES ('case-1', 1, 'b', NULL, 1, 'foreign_output', "
                "'high', 'work/s/a/x.md', ?)", (now_iso(),))
        self.assertIn("I1", _codes(self._check()))

    def test_i5_from_tampered_instruction(self):
        self._start()
        states = self.node_states()
        dispatch_id = states["a"][2]
        with self.store.transaction() as cur:
            ref = cur.execute(
                "SELECT input_ref FROM dispatches WHERE id=?",
                (dispatch_id,)).fetchone()[0]
            snap = json.loads(ref)
            snap["instruction"] = "header removed"
            cur.execute(
                "UPDATE dispatches SET input_ref=? WHERE id=?",
                (json.dumps(snap, ensure_ascii=False), dispatch_id))
        violations = [v for v in self._check() if v.code == "I5"]
        self.assertEqual(1, len(violations))
        self.assertEqual("a", violations[0].node_id)

    def test_i6_and_i9_from_forged_done_state(self):
        self._start()
        with self.store.transaction() as cur:
            cur.execute(
                "UPDATE plan_nodes SET status='DONE' WHERE case_id=? "
                "AND node_id='a'", ("case-1",))
        codes = _codes(self._check())
        self.assertIn("I6", codes)   # DONE without any commit
        self.assertIn("I9", codes)   # cache disagrees with rederive

    def test_i7_from_stray_dispatch(self):
        self._start()
        with self.store.transaction() as cur:
            cur.execute(
                "INSERT INTO dispatches (id, case_id, source_turn_id, "
                "target_user_id, input_ref, status, created_at, "
                "updated_at) VALUES ('stray-1', 'case-1', 'post-1', "
                "'uid-fake-seat-b', ?, 'SUCCEEDED', ?, ?)",
                (json.dumps({"resident": "seat-b",
                             "instruction": "unexplained"}),
                 now_iso(), now_iso()))
        self.assertIn("I7", _codes(self._check()))
