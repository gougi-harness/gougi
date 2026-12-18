# SPDX-License-Identifier: Apache-2.0
"""Stage 2 (design section 5): output checks + scope audit."""
import json
import tests  # noqa: F401  (shared fixture)
import os
import unittest
from datetime import datetime, timedelta, timezone

from gougi.core import audit, dataflow, orchestrate
from gougi.core.store import now_iso
from tests.test_dataflow import StoreGateBase, _chain_plan


def _ts(offset_seconds):
    moment = datetime.now(timezone.utc) + timedelta(
        seconds=offset_seconds)
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


class AuditBase(StoreGateBase):
    def _start(self):
        if getattr(self, "_started", False):
            return self._plan, []
        self._started = True
        plan = _chain_plan()
        self._plan = plan
        # _chain_plan's paths already live under work/s/; make the
        # case slug agree so scope prefixes line up.
        plan["case"] = {"slug": "s", "brief_sha256": "ff" * 32}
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

    def _pin(self, dispatch_id, start_off, end_off):
        with self.store.transaction() as cur:
            cur.execute(
                "UPDATE dispatches SET created_at=?, updated_at=? "
                "WHERE id=?",
                (_ts(start_off), _ts(end_off), dispatch_id))

    def _row_at(self, dispatch_id, name, created_off=-120, **kw):
        self.add_registry_row(dispatch_id, name, **kw)
        with self.store.transaction() as cur:
            cur.execute(
                "UPDATE registry SET created_at=? WHERE id=?",
                (_ts(created_off), "reg-%s" % name))

    def _finish_a(self, extra_rows=()):
        """Run node a to completion with the given extra registry
        rows attributed to its dispatch, timestamps pinned so the
        concurrency windows are deterministic."""
        self._start()
        states = self.node_states()
        a_dispatch = states["a"][2]
        s_dispatch = states["s"][2]
        self.set_dispatch_status(a_dispatch, "SUCCEEDED")
        self._pin(a_dispatch, -600, -60)
        self._pin(s_dispatch, -900, -800)
        self._row_at(a_dispatch, "auto/seat-b/work/s/a/x.md")
        for name, kw in extra_rows:
            self._row_at(a_dispatch, name, **kw)
        orchestrate._advance_work(self.store, "case-1", None)
        return a_dispatch

    def _events(self, node_id="a"):
        return self.store.fetchall(
            "SELECT kind, severity, path FROM audit_events WHERE "
            "case_id='case-1' AND node_id=? ORDER BY kind, path",
            (node_id,))


class AuditTableTest(StoreGateBase):
    def test_audit_events_table_exists(self):
        names = {r[0] for r in self.store.fetchall(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        self.assertIn("audit_events", names)


class ScanScopeTest(AuditBase):
    def test_foreign_output_is_high_but_record_only_by_default(self):
        self._finish_a(extra_rows=[
            ("work/s/b/y.md", {"provenance": "published"})])
        self.assertEqual("DONE", self.node_states()["a"][0])
        self.assertEqual(
            [("foreign_output", "high", "work/s/b/y.md")],
            self._events())

    def test_undeclared_in_own_directory_is_medium(self):
        self._finish_a(extra_rows=[
            ("auto/seat-b/work/s/a/stray.md", {})])
        self.assertEqual(
            [("undeclared", "medium", "work/s/a/stray.md")],
            self._events())

    def test_outside_case_is_medium(self):
        self._finish_a(extra_rows=[
            ("auto/seat-b/elsewhere/z.md", {})])
        self.assertEqual(
            [("outside_case", "medium", "elsewhere/z.md")],
            self._events())

    def test_scratch_is_exempt(self):
        self._finish_a(extra_rows=[
            ("auto/seat-b/work/s/a/_scratch/tmp.md", {})])
        self.assertEqual([], self._events())

    def test_ambiguous_when_a_sibling_window_covers_the_file(self):
        self._start()
        states = self.node_states()
        a_dispatch, s_dispatch = states["a"][2], states["s"][2]
        self.set_dispatch_status(a_dispatch, "SUCCEEDED")
        self._pin(a_dispatch, -600, -60)
        # s's window overlaps a's and covers the row's timestamp.
        self._pin(s_dispatch, -300, 300)
        self._row_at(a_dispatch, "auto/seat-b/work/s/a/x.md")
        self._row_at(a_dispatch, "auto/seat-b/elsewhere/z.md")
        orchestrate._advance_work(self.store, "case-1", None)
        self.assertEqual(
            [("ambiguous", "info", "elsewhere/z.md")], self._events())


class InputModifiedTest(AuditBase):
    def _run_b(self, input_sha):
        plan, _created = self._start()
        states = self.node_states()
        self.set_dispatch_status(states["a"][2], "SUCCEEDED")
        self.add_registry_row(states["a"][2], "auto/seat-b/work/s/a/x.md")
        self.set_dispatch_status(states["s"][2], "SUCCEEDED")
        self.add_registry_row(
            states["s"][2], "auto/seat-a/work/s/s/w.md")
        orchestrate._advance_work(self.store, "case-1", None)
        states = self.node_states()
        self.assertEqual("RUNNING", states["b"][0])
        b_dispatch = states["b"][2]
        self.set_dispatch_status(b_dispatch, "SUCCEEDED")
        self.add_registry_row(
            b_dispatch, "auto/seat-c/work/s/b/y.md")
        self.add_registry_row(
            b_dispatch, "work/s/a/x.md", sha=input_sha,
            provenance="published")
        orchestrate._advance_work(self.store, "case-1", None)
        return b_dispatch

    def test_input_modified_is_high(self):
        self._run_b("cd" * 32)
        self.assertEqual(
            [("input_modified", "high", "work/s/a/x.md")],
            self._events("b"))

    def test_input_unchanged_is_not_a_violation(self):
        self._run_b("ab" * 32)
        self.assertEqual([], self._events("b"))


class ClaimAndFormatTest(AuditBase):
    def test_claim_mismatch_is_low_and_judgement_uses_registry(self):
        self._start()
        states = self.node_states()
        a_dispatch = states["a"][2]
        with self.store.transaction() as cur:
            cur.execute(
                "UPDATE dispatches SET result=? WHERE id=?",
                (json.dumps({"text": 'done {"outputs": '
                              '{"x": "work/s/a/other.md"}}'}),
                 a_dispatch))
        self._finish_a()
        self.assertEqual("DONE", self.node_states()["a"][0])
        self.assertEqual(
            [("claim_mismatch", "low", "work/s/a/other.md")],
            self._events())

    def test_extension_mismatch_counts_as_missing(self):
        plan = _chain_plan()
        plan["case"] = {"slug": "s", "brief_sha256": "ff" * 32}
        plan["artifacts"][0]["kind"] = "audio"  # x.md is not audio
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
        states = self.node_states()
        self.set_dispatch_status(states["a"][2], "SUCCEEDED")
        self.add_registry_row(states["a"][2], "auto/seat-b/work/s/a/x.md")
        orchestrate._advance_work(self.store, "case-1", None)
        # Not DONE: the format failure routes through the retry path.
        self.assertEqual(("RUNNING", 2), self.node_states()["a"][:2])


class EnforceHighTest(AuditBase):
    def setUp(self):
        super().setUp()
        self._prev = os.environ.get("GOUGI_AUDIT_ENFORCE")
        os.environ["GOUGI_AUDIT_ENFORCE"] = "high"
        self.addCleanup(self._restore)

    def _restore(self):
        if self._prev is None:
            os.environ.pop("GOUGI_AUDIT_ENFORCE", None)
        else:
            os.environ["GOUGI_AUDIT_ENFORCE"] = self._prev

    def test_high_violation_retries_with_notice_then_completes(self):
        self._finish_a(extra_rows=[
            ("work/s/b/y.md", {"provenance": "published"})])
        states = self.node_states()
        # Attempt 2 released with the violation in the instruction.
        self.assertEqual(("RUNNING", 2), states["a"][:2])
        input_ref = self.store.scalar(
            "SELECT input_ref FROM dispatches WHERE id=?",
            (states["a"][2],))[0]
        self.assertIn("監査違反", input_ref)
        # Clean second attempt: DONE.
        self.set_dispatch_status(states["a"][2], "SUCCEEDED")
        self.add_registry_row(
            states["a"][2], "work/s/a/x.md", sha="ef" * 32,
            provenance="published")
        orchestrate._advance_work(self.store, "case-1", None)
        self.assertEqual("DONE", self.node_states()["a"][0])


class StaleInputTest(AuditBase):
    def test_stale_input_recorded_for_running_downstream(self):
        plan, _created = self._start()
        with self.store.transaction() as cur:
            cur.execute(
                "UPDATE plan_nodes SET status='RUNNING', "
                "input_snapshot=? WHERE case_id='case-1' AND "
                "node_id='b'",
                (json.dumps([{"artifact": "x", "attempt": 1,
                              "sha256": "ab" * 32,
                              "path": "work/s/a/x.md"}]),))
            commit = dataflow.Commit(
                artifact_id="x", sha256="cd" * 32,
                path="work/s/a/x.md", stored_path="store/cd/x",
                registry_id="reg-x2")
            recorded = audit.check_stale_inputs(
                cur, "case-1", plan, "a", [commit], 2)
        self.assertEqual(["b"], recorded)
        rows = self.store.fetchall(
            "SELECT kind, severity, node_id FROM audit_events WHERE "
            "case_id='case-1'")
        self.assertEqual([("stale_input", "medium", "b")], rows)


class PathOwnerDbTest(AuditBase):
    def test_path_owner_db(self):
        plan, _created = self._start()
        states = self.node_states()
        with self.store.transaction() as cur:
            self.assertEqual(
                ("b", states["b"][2] if states["b"][2] else None),
                dataflow.path_owner_db(cur, "case-1", "work/s/b/y.md"))
            self.assertIsNone(
                dataflow.path_owner_db(cur, "case-1", "nope/x.md"))


if __name__ == "__main__":
    unittest.main()
