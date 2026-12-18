# SPDX-License-Identifier: Apache-2.0
"""Operator decisions (Console 承認/差し戻し, 2026-12-08).

retry recreates a FAILED/DEAD dispatch and re-points its
orchestration role; accept records the dispatch in the case's
accepted set, and orchestration then advances past the failure.
"""
import json
import tests  # noqa: F401  (shared fixture)
import tempfile
import unittest
from pathlib import Path

from gougi.core import settings as config
from gougi.core import decisions, orchestrate
from gougi.core.store import Store, now_iso

from tests.test_orchestrate import _fake_trial_dir


class DecisionsTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self._orig_dir = config.TRIAL_DIR
        config.TRIAL_DIR = _fake_trial_dir(self.tmp.name)
        self.addCleanup(setattr, config, "TRIAL_DIR", self._orig_dir)
        self.store = Store(str(Path(self.tmp.name) / "d.db"))
        self.addCleanup(self.store._conn.close)
        with self.store.transaction() as cur:
            cur.execute(
                "INSERT INTO cases (id, root_id, owner_user_id, status, "
                "phase, created_at, updated_at) VALUES (?,?,?,?,?,?,?)",
                ("case-1", "case-1", "human-user", "BLOCKED", "WORK",
                 now_iso(), now_iso()))

    def _kv(self, key, value):
        with self.store.transaction() as cur:
            orchestrate._kv_set(cur, "case-1:" + key if False else
                                orchestrate._kv_key("case-1", key), value)

    def _dispatch(self, dispatch_id, resident, status):
        snap = json.dumps({
            "resident": resident, "instruction": "do the thing",
            "thread_root_id": "post-1", "until_post_id": "post-1",
            "channel_id": "ch-fake-main"})
        with self.store.transaction() as cur:
            cur.execute(
                "INSERT INTO dispatches (id, case_id, source_turn_id, "
                "target_user_id, input_ref, status, created_at, "
                "updated_at) VALUES (?,?,?,?,?,?,?,?)",
                (dispatch_id, "case-1", "post-1", "uid-fake-" + resident,
                 snap, status, now_iso(), now_iso()))

    def _orch(self, **kw):
        base = {"post_id": "post-1", "channel_id": "ch-fake-main",
                "instruction": "議題", "mode": "work", "valve": True,
                "retries": 0}
        base.update(kw)
        self._kv("orch", base)

    def test_retry_work_dispatch_repoints_the_work_list(self):
        self._orch()
        self._kv("plan", {"assignments": [
            {"seat": "seat-d", "task": "UI", "scope": "画面", "required": False}],
            "integrator": "seat-b"})
        self._kv("work", ["disp-dead"])
        self._dispatch("disp-dead", "seat-d", "DEAD")
        new_id = decisions.retry_dispatch(self.store, "disp-dead")
        self.assertIsNotNone(new_id)
        work = orchestrate._kv_get(
            self.store, orchestrate._kv_key("case-1", "work"))
        self.assertEqual([new_id], work)
        status = self.store.scalar(
            "SELECT status FROM cases WHERE id='case-1'")
        self.assertEqual("OPEN", status[0])  # BLOCKED reopened

    def test_retry_ignores_a_live_dispatch(self):
        self._dispatch("disp-live", "seat-d", "RUNNING")
        self.assertIsNone(decisions.retry_dispatch(self.store, "disp-live"))

    def test_accept_finalize_closes_the_case(self):
        self._orch()
        with self.store.transaction() as cur:
            cur.execute(
                "UPDATE cases SET phase='FINALIZE' WHERE id='case-1'")
        self._kv("finalize", "disp-fin")
        self._dispatch("disp-fin", "valve", "DEAD")
        self.assertTrue(decisions.accept_dispatch(self.store, "disp-fin"))
        self.assertIn("disp-fin", decisions.accepted_ids(self.store, "case-1"))
        self.assertTrue(orchestrate._advance_finalize(
            self.store, "case-1", None))
        row = self.store.scalar(
            "SELECT status, phase FROM cases WHERE id='case-1'")
        self.assertEqual(("DONE", "CLOSED"), tuple(row))

    def test_accepted_finalize_survives_the_stagnation_sweep(self):
        # Regression (2026-12-10, the bell case): accept reopens the
        # case, but every dispatch is terminal and hours old, so the
        # advance loop's stagnation check re-blocked it (no_progress)
        # before _advance_finalize could consume the acceptance --
        # the approval never took effect. advance() must consume a
        # pending acceptance before judging stagnation.
        self._orch()
        with self.store.transaction() as cur:
            cur.execute(
                "UPDATE cases SET phase='FINALIZE' WHERE id='case-1'")
        self._kv("finalize", "disp-fin")
        self._dispatch("disp-fin", "valve", "DEAD")
        old = "2026-12-10T00:00:00Z"  # hours before any test "now"
        with self.store.transaction() as cur:
            cur.execute(
                "UPDATE dispatches SET created_at=?, updated_at=? "
                "WHERE id='disp-fin'", (old, old))
            cur.execute(
                "UPDATE cases SET created_at=?, updated_at=? "
                "WHERE id='case-1'", (old, old))
        # The case really is stagnant by the clock (that part is
        # correct); the bug was the sweep winning over the approval.
        self.assertTrue(orchestrate._is_stagnant(self.store, "case-1"))
        self.assertTrue(decisions.accept_dispatch(self.store, "disp-fin"))
        self.assertTrue(orchestrate._has_pending_acceptance(
            self.store, "case-1"))
        orchestrate.advance(self.store, None)
        row = self.store.scalar(
            "SELECT status, phase FROM cases WHERE id='case-1'")
        self.assertEqual(("DONE", "CLOSED"), tuple(row))

    def test_accepted_required_work_failure_does_not_block(self):
        self._orch(valve=False)
        self._kv("plan", {"assignments": [
            {"seat": "seat-d", "task": "UI", "scope": "画面", "required": True}],
            "integrator": "seat-d"})
        self._kv("work", ["disp-dead"])
        self._dispatch("disp-dead", "seat-d", "DEAD")
        self.assertTrue(decisions.accept_dispatch(self.store, "disp-dead"))
        # Advance must not block on the accepted required failure; it
        # proceeds to open the delivery turn for the integrator.
        self.assertTrue(orchestrate._advance_work(self.store, "case-1", None))
        delivery = orchestrate._kv_get(
            self.store, orchestrate._kv_key("case-1", "delivery"))
        self.assertIsNotNone(delivery)


    def test_command_verbs_resolve_a_dispatch_prefix(self):
        from gougi.core import control
        self._dispatch("disp-deadbeef", "seat-d", "DEAD")
        with self.store.transaction() as cur:
            verb, detail, action = control._execute_command(
                cur, message="/harness retry disp-deadbeef")
            self.assertEqual("retry", verb)
            self.assertEqual(("decision_retry", "disp-deadbeef"), action)
            verb, detail, action = control._execute_command(
                cur, message="/harness accept disp-deadbeef")
            self.assertEqual(("decision_accept", "disp-deadbeef"), action)
            verb, detail, action = control._execute_command(
                cur, message="/harness retry nope")
            self.assertIsNone(action)


if __name__ == "__main__":
    unittest.main()
