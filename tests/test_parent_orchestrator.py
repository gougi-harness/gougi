# SPDX-License-Identifier: Apache-2.0
"""Muse-parent orchestrator tests: plan validation, dependency
release, verification repair, checkpoint and final approval."""
import json
import tests  # noqa: F401  (shared fixture)
import os
import tempfile
import unittest
from pathlib import Path

from gougi.core import parent_orchestrator as po
from gougi.core.store import Store


class ParentOrchestratorTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.store = Store(str(Path(tmp.name) / "test.db"))
        self.addCleanup(self.store._conn.close)

    def create(self, **extra):
        payload = {
            "title": "test case",
            "instruction": "build the thing",
            "channel_id": "ch-test",
            "required_seats": ["seat-b", "seat-a"],
            "integrator_seat": "seat-b",
            "nodes": [
                {"id": "research", "seat": "seat-b", "task": "research"},
                {"id": "build", "seat": "seat-a", "task": "build",
                 "depends_on": ["research"]},
            ],
        }
        payload.update(extra)
        return po.create_case(self.store, payload, origin="test")

    def dispatch_rows(self, case_id):
        return self.store.fetchall(
            "SELECT id,target_user_id,status,input_ref FROM dispatches "
            "WHERE case_id=? ORDER BY rowid", (case_id,))

    def finish_dispatch(self, dispatch_id, text="done", status="SUCCEEDED"):
        with self.store.transaction() as cur:
            cur.execute(
                "UPDATE dispatches SET status=?,result=? WHERE id=?",
                (status, json.dumps({"text": text,
                                     "model_used": "test-model"}),
                 dispatch_id))

    def test_plan_rejects_dropped_required_seat_and_cycle(self):
        with self.assertRaises(ValueError):
            po.validate_plan(
                [{"id": "a", "seat": "seat-b", "task": "x"}],
                required_seats=["seat-b", "seat-a"])
        with self.assertRaises(ValueError):
            po.validate_plan([
                {"id": "a", "seat": "seat-b", "task": "x",
                 "depends_on": ["b"]},
                {"id": "b", "seat": "seat-b", "task": "y",
                 "depends_on": ["a"]},
            ])

    def test_dependency_release_and_final_checkpoint(self):
        case = self.create()
        cid = case["case_id"]
        self.assertTrue(po.advance_case(self.store, cid))
        rows = self.dispatch_rows(cid)
        self.assertEqual(1, len(rows))
        self.assertEqual("seat-b", json.loads(rows[0][3])["resident"])
        snapshot = json.loads(rows[0][3])
        self.assertTrue(snapshot["internal"])
        self.assertEqual("max", snapshot["effort_tier"])
        self.finish_dispatch(rows[0][0], "research done")
        self.assertTrue(po.advance_case(self.store, cid))
        rows = self.dispatch_rows(cid)
        self.assertEqual(2, len(rows))
        self.assertEqual("seat-a", json.loads(rows[1][3])["resident"])
        self.finish_dispatch(rows[1][0], "build done")
        self.assertTrue(po.advance_case(self.store, cid))
        rows = self.dispatch_rows(cid)
        self.assertEqual(3, len(rows))  # integrator node
        self.finish_dispatch(rows[2][0], "integrated")
        self.assertTrue(po.advance_case(self.store, cid))
        record = po.load_record(self.store, cid)
        self.assertEqual("WAITING_FINAL", record["status"])
        self.assertEqual("FINAL_REVIEW", record["checkpoint"]["kind"])
        out = po.apply_action(self.store, cid,
                              {"action": "approve_final"}, actor="test")
        self.assertEqual("DONE", out["status"])
        self.assertEqual("DONE", out["case_status"])
        self.assertEqual("CLOSED", out["phase"])

    def test_missing_required_file_repairs_then_checkpoints(self):
        case = po.create_case(self.store, {
            "title": "file case",
            "instruction": "make a file",
            "channel_id": "ch-test",
            "max_repairs": 0,
            "nodes": [{
                "id": "make", "seat": "seat-b", "task": "make it",
                "required_files": ["orch-test-missing-20261217.md"],
            }],
        }, origin="test")
        cid = case["case_id"]
        self.assertTrue(po.advance_case(self.store, cid))
        rows = self.dispatch_rows(cid)
        self.finish_dispatch(rows[0][0], "claimed done")
        self.assertTrue(po.advance_case(self.store, cid))
        record = po.load_record(self.store, cid)
        self.assertEqual("WAITING_PARENT", record["status"])
        self.assertEqual("NODE_FAILED", record["checkpoint"]["kind"])
        out = po.apply_action(self.store, cid, {
            "action": "repair_node", "node_id": "make",
            "reason": "actually write the file",
        }, actor="test")
        self.assertEqual("RUNNING", out["status"])
        self.assertIsNone(out["checkpoint"])

    def test_waiting_plan_checkpoint_and_submit(self):
        case = po.create_case(self.store, {
            "title": "waiting",
            "instruction": "heavy thing",
            "channel_id": "ch-test",
            "required_seats": ["seat-c"],
        }, origin="test")
        cid = case["case_id"]
        self.assertEqual("WAITING_PLAN", case["status"])
        self.assertFalse(po.advance_case(self.store, cid))
        out = po.submit_plan(self.store, cid, {"nodes": [
            {"id": "only", "seat": "seat-c", "task": "do it"},
        ]}, actor="test")
        self.assertEqual("RUNNING", out["status"])
        self.assertTrue(po.advance_case(self.store, cid))
        self.assertEqual(1, len(self.dispatch_rows(cid)))

    def test_idempotent_create(self):
        payload = {
            "title": "same",
            "instruction": "same thing",
            "channel_id": "ch-test",
            "idempotency_key": "test-key-1",
        }
        first = po.create_case(self.store, dict(payload), origin="test")
        second = po.create_case(self.store, dict(payload), origin="test")
        self.assertEqual(first["case_id"], second["case_id"])


if __name__ == "__main__":
    unittest.main()
