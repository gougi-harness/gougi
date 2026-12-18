# SPDX-License-Identifier: Apache-2.0
"""Dataflow gate tests (plan v2 stage 1, design section 3).

Pure-function tests for the ready/commit judgements, a seeded
property test for topological release order, store-level gate tests
on a hand-built plan, and one end-to-end v2 flow (divide -> work ->
delivery) on the stubbed triage boundary.
"""
import copy
import tests  # noqa: F401  (shared fixture)
import json
import os
import random
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from gougi import core as harness
from gougi.core import settings as config
from gougi.core import dataflow, orchestrate
from gougi.core.store import Store, now_iso


def _fake_trial_dir(tmp):
    trial = Path(tmp) / "trial"
    trial.mkdir()
    bots = {seat: "uid-fake-%s" % seat
            for seat in ("seat-b", "seat-a", "seat-c", "seat-e", "seat-d",
                         "seat-f", "seat-j", "seat-g", "seat-h", "seat-l",
                         "valve", "seat-k", "lite", "harness")}
    (trial / "ids.json").write_text(json.dumps({
        "team_id": "team-fake",
        "bot_user": "uid-fake-seat-b",
        "bot2_user": "uid-fake-seat-m",
        "bots": bots,
        "channels": {"main": "ch-fake-main"}}))
    for name in (".token", ".token2", ".admintok"):
        (trial / name).write_text("fake-token-not-a-real-secret\n")
    return str(trial)


def _chain_plan():
    """a -> b -> c(integrator), plus optional side node s feeding c."""
    return {
        "schema": "plan/v2", "plan_ref": "case-1#1", "plan_rev": 1,
        "case": {"slug": "doc-20261208-abcd", "brief_sha256": "ff" * 32},
        "template": {"id": "doc_writing", "version": 1},
        "brief": {"title": "t", "deliverable": "d", "constraints": [],
                  "source_quote": "q"},
        "artifacts": [
            {"id": "x", "owner": "a", "path": "work/s/a/x.md",
             "kind": "doc", "final": False},
            {"id": "y", "owner": "b", "path": "work/s/b/y.md",
             "kind": "doc", "final": True},
            {"id": "w", "owner": "s", "path": "work/s/s/w.md",
             "kind": "doc", "final": False},
            {"id": "z", "owner": "c", "path": "work/s/c/z.md",
             "kind": "deliverable", "final": False},
        ],
        "nodes": [
            {"id": "a", "seat": "seat-b", "participation": "required",
             "task": "A", "scope": "", "inputs": [], "outputs": ["x"]},
            {"id": "b", "seat": "seat-c", "participation": "required",
             "task": "B", "scope": "",
             "inputs": [{"artifact": "x", "mode": "blocking"}],
             "outputs": ["y"]},
            {"id": "s", "seat": "seat-a", "participation": "optional",
             "task": "S", "scope": "", "inputs": [], "outputs": ["w"]},
            {"id": "c", "seat": "seat-b", "participation": "required",
             "task": "C", "scope": "", "role": "integrator",
             "inputs": [{"artifact": "y", "mode": "blocking"},
                        {"artifact": "w", "mode": "optional"}],
             "outputs": ["z"]},
        ],
        "integrator": "c", "announce": "",
    }


class PureGateTest(unittest.TestCase):
    def test_dispatch_family_collects_descendants_by_level(self):
        cursor = Mock()
        cursor.execute.return_value.fetchone.return_value = (
            "SUCCEEDED", "2026-12-08T05:01:00Z")
        with patch.object(dataflow, "_dispatch_children", side_effect=[
                [("child", "SUCCEEDED")],
                [("grandchild", "FAILED")],
                []]) as children:
            result = dataflow.dispatch_family(cursor, "case-1", "root")

        self.assertEqual(("SUCCEEDED", "2026-12-08T05:01:00Z",
                          ["root", "child", "grandchild"]), result)
        self.assertEqual(3, children.call_count)

    def test_ready_chain_and_optional(self):
        plan = _chain_plan()
        states = {n["id"]: "PENDING" for n in plan["nodes"]}
        self.assertEqual(["a", "s"], dataflow.ready_nodes(plan, states, {}))
        states["a"] = "DONE"
        ready = dataflow.ready_nodes(plan, states, {"x": {}})
        self.assertEqual(["b", "s"], ready)
        # c waits for y (blocking); w is optional and never blocks.
        states["b"] = "DONE"
        self.assertEqual(["s", "c"],
                         dataflow.ready_nodes(plan, states, {"x": {}, "y": {}}))

    def test_blocked_by_upstream(self):
        plan = _chain_plan()
        states = {"a": "FAILED", "b": "PENDING", "s": "FAILED",
                  "c": "PENDING"}
        self.assertEqual({"b": "a"}, dataflow.blocked_by_upstream(
            plan, states))

    def test_judge_commit_variants(self):
        plan = _chain_plan()
        artifact = plan["artifacts"][0]
        row = {"id": "r1", "name": "auto/seat-b/work/s/a/x.md",
               "sha256": "ab" * 32, "dispatch_id": "D1",
               "size_bytes": 10, "stored_path": "store/ab/x",
               "created_at": "2026-12-08T05:00:00Z",
               "provenance": "auto"}
        ended = "2026-12-08T05:01:00Z"
        got = dataflow.judge_commit(artifact, ["D1"], ended, [row])
        self.assertIsInstance(got, dataflow.Commit)
        self.assertEqual("r1", got.registry_id)
        self.assertEqual("wrong_owner", dataflow.judge_commit(
            artifact, ["D2"], ended, [row]).reason)
        self.assertEqual("not_found", dataflow.judge_commit(
            artifact, ["D1"], ended, []).reason)
        empty = dict(row, size_bytes=0)
        self.assertEqual("empty", dataflow.judge_commit(
            artifact, ["D1"], ended, [empty]).reason)
        late = dict(row, created_at="2026-12-08T06:00:00Z")
        self.assertEqual("not_found", dataflow.judge_commit(
            artifact, ["D1"], ended, [late]).reason)

    def test_ordinals_never_collide_with_valves(self):
        used = {dataflow.node_ordinal(seq, attempt)
                for seq in range(16) for attempt in range(1, 16)}
        self.assertEqual(16 * 15, len(used))
        self.assertFalse(used & {89, 90, 91, 92, 93})
        self.assertLess(max(used), 900)

    def test_render_instruction_shape(self):
        plan = _chain_plan()
        node = plan["nodes"][1]
        snapshot = [{
            "artifact": "x", "mode": "blocking", "path": "work/s/a/x.md",
            "sha256": "ab" * 32, "stored_path": "store/ab/x",
            "attempt": 1, "committed_at": "2026-12-08T05:00:00Z",
            "owner_node": "a"}]
        text = dataflow.render_instruction(plan, node, snapshot, 1)
        self.assertIn("【案件】doc-20261208-abcd", text)
        self.assertIn("work/s/b/y.md", text)
        self.assertIn('"outputs"', text)
        self.assertIn("【相談】", text)


class TopologicalPropertyTest(unittest.TestCase):
    def test_random_dags_release_in_topological_order(self):
        rng = random.Random(20261208)
        for trial in range(50):
            count = rng.randint(2, 9)
            nodes, artifacts = [], []
            for idx in range(count):
                node_id = "n%d" % idx
                inputs = []
                for prev in range(idx):
                    if rng.random() < 0.35:
                        inputs.append({
                            "artifact": "a%d" % prev,
                            "mode": rng.choice(["blocking", "optional"])})
                nodes.append({
                    "id": node_id, "seat": "seat-b",
                    "participation": "required", "task": node_id,
                    "scope": "", "inputs": inputs,
                    "outputs": ["a%d" % idx]})
                artifacts.append({
                    "id": "a%d" % idx, "owner": node_id,
                    "path": "work/s/%s/f.md" % node_id, "kind": "doc",
                    "final": False})
            plan = {"nodes": nodes, "artifacts": artifacts}
            states = {n["id"]: "PENDING" for n in nodes}
            commits = {}
            started = []
            while True:
                ready = dataflow.ready_nodes(plan, states, commits)
                if not ready:
                    break
                for node_id in ready:
                    node = next(n for n in nodes if n["id"] == node_id)
                    for item in node["inputs"]:
                        if item["mode"] == "blocking":
                            self.assertIn(item["artifact"], commits)
                    states[node_id] = "DONE"
                    started.append(node_id)
                    for aid in node["outputs"]:
                        commits[aid] = {}
            self.assertEqual(count, len(started), "trial %d" % trial)


class StoreGateBase(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self._orig_dir = config.TRIAL_DIR
        config.TRIAL_DIR = _fake_trial_dir(tmp.name)
        config._token_cache.clear()
        self.addCleanup(config._token_cache.clear)
        self.addCleanup(setattr, config, "TRIAL_DIR", self._orig_dir)
        self.db_path = str(Path(tmp.name) / "dataflow.db")
        self.store = Store(self.db_path)
        self.addCleanup(self.store._conn.close)
        self._env = os.environ.get("GOUGI_PLAN_V2")
        self.addCleanup(self._restore_env)
        # Poke wording generation calls the Lite shim; tests use
        # the template fallback.
        self._poke_env = os.environ.get("GOUGI_POKE_GENERATE")
        os.environ["GOUGI_POKE_GENERATE"] = "0"
        self.addCleanup(self._restore_poke_env)

    def _restore_poke_env(self):
        if self._poke_env is None:
            os.environ.pop("GOUGI_POKE_GENERATE", None)
        else:
            os.environ["GOUGI_POKE_GENERATE"] = self._poke_env

    def _restore_env(self):
        if self._env is None:
            os.environ.pop("GOUGI_PLAN_V2", None)
        else:
            os.environ["GOUGI_PLAN_V2"] = self._env

    def add_case(self, case_id="case-1", instruction="検証レポートを作って"):
        with self.store.transaction() as cur:
            cur.execute(
                "INSERT INTO cases (id, root_id, owner_user_id, status, "
                "phase, created_at, updated_at) VALUES (?,?,?,?,?,?,?)",
                (case_id, case_id, "human-user", "OPEN", "WORK",
                 now_iso(), now_iso()))
            cur.execute(
                "INSERT INTO idempotency (key,value) VALUES (?,?)",
                ("orch:" + case_id, json.dumps({
                    "mode": "work", "retries": 0, "post_id": "post-1",
                    "channel_id": "ch-fake-main",
                    "instruction": instruction}, ensure_ascii=False)))

    def orch(self, case_id="case-1"):
        row = self.store.scalar(
            "SELECT value FROM idempotency WHERE key=?",
            ("orch:" + case_id,))
        return json.loads(row[0]) if row else {}

    def node_states(self, case_id="case-1"):
        with self.store.transaction() as cur:
            rows = dataflow.load_states(cur, case_id, 1)
        return {nid: (r["status"], r["attempt"], r["dispatch_id"])
                for nid, r in rows.items()}

    def set_dispatch_status(self, dispatch_id, status):
        with self.store.transaction() as cur:
            cur.execute(
                "UPDATE dispatches SET status=?, updated_at=? WHERE id=?",
                (status, now_iso(), dispatch_id))

    def add_registry_row(self, dispatch_id, name, sha="ab" * 32,
                         size=10, provenance="auto"):
        with self.store.transaction() as cur:
            cur.execute(
                "INSERT INTO registry (id, name, sha256, kind, seat, "
                "dispatch_id, job_id, spec_hash, provenance, size_bytes, "
                "stored_path, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                ("reg-%s" % name, name, sha, "doc", "seat-b", dispatch_id,
                 None, None, provenance, size, "store/ab/x", now_iso()))

    def dispatch_count(self, case_id="case-1"):
        return self.store.scalar(
            "SELECT COUNT(*) FROM dispatches WHERE case_id=?",
            (case_id,))[0]


class MigrationTest(StoreGateBase):
    def test_plan_tables_exist(self):
        names = {r[0] for r in self.store.fetchall(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        self.assertIn("plan_nodes", names)
        self.assertIn("artifact_commits", names)


class GateFlowTest(StoreGateBase):
    """Hand-built chain plan driven through release/advance directly."""

    def _start(self, release=True, plan=None):
        plan = plan or _chain_plan()
        self.add_case()
        orch = self.orch()
        orch["schema"] = 2
        with self.store.transaction() as cur:
            orchestrate._kv_set(
                cur, orchestrate._kv_key("case-1", "orch"), orch)
            orchestrate._kv_set(
                cur, orchestrate._kv_key("case-1", "plan"), plan)
            dataflow.insert_nodes(cur, "case-1", plan)
            created = (orchestrate._release_ready_v2(
                cur, self.store, "case-1", plan, orch) if release else [])
        return plan, created

    def test_chain_gates_and_commits(self):
        plan, created = self._start()
        states = self.node_states()
        # Only the two source nodes start; b and c are gated.
        self.assertEqual(2, len(created))
        self.assertEqual("RUNNING", states["a"][0])
        self.assertEqual("RUNNING", states["s"][0])
        self.assertEqual("PENDING", states["b"][0])
        self.assertEqual("PENDING", states["c"][0])
        # a finishes with its file swept: commit lands, b releases.
        self.set_dispatch_status(states["a"][2], "SUCCEEDED")
        self.add_registry_row(states["a"][2], "auto/seat-b/work/s/a/x.md")
        orchestrate._advance_work(self.store, "case-1", None)
        states = self.node_states()
        self.assertEqual("DONE", states["a"][0])
        self.assertEqual("RUNNING", states["b"][0])
        with self.store.transaction() as cur:
            commits = dataflow.load_live_commits(cur, "case-1", 1)
        self.assertIn("x", commits)
        # Idempotent: another advance creates nothing new.
        before = self.dispatch_count()
        orchestrate._advance_work(self.store, "case-1", None)
        self.assertEqual(before, self.dispatch_count())

    def test_output_missing_retries_then_blocks_and_resumes(self):
        plan, created = self._start()
        states = self.node_states()
        # s (optional) finishes fine; a succeeds but produces nothing.
        self.set_dispatch_status(states["s"][2], "SUCCEEDED")
        self.add_registry_row(states["s"][2], "auto/seat-a/work/s/s/w.md")
        self.set_dispatch_status(states["a"][2], "SUCCEEDED")
        orchestrate._advance_work(self.store, "case-1", None)
        states = self.node_states()
        self.assertEqual("DONE", states["s"][0])
        self.assertEqual(("RUNNING", 2), states["a"][:2])  # retry attempt 2
        # Attempt 2 also produces nothing. With every idle seat busy
        # elsewhere and the integrator being a's own seat, no
        # takeover is possible: BLOCKED, b blocked upstream, and the
        # case blocks for an operator decision.
        with self.store.transaction() as cur:
            for i, seat in enumerate(
                    ("seat-e", "seat-d", "seat-f", "seat-j", "seat-g",
                     "seat-h")):
                cur.execute(
                    "INSERT INTO plan_nodes (case_id, plan_rev, "
                    "node_id, seq, seat, participation, status, "
                    "attempt, updated_at) VALUES ('case-busy', 1, "
                    "?, ?, ?, 'required', 'RUNNING', 1, ?)",
                    ("n%d" % i, i, seat, now_iso()))
        self.set_dispatch_status(states["a"][2], "SUCCEEDED")
        orchestrate._advance_work(self.store, "case-1", None)
        states = self.node_states()
        self.assertEqual("BLOCKED", states["a"][0])
        self.assertEqual("BLOCKED", states["b"][0])
        case_status = self.store.scalar(
            "SELECT status FROM cases WHERE id=?", ("case-1",))[0]
        self.assertEqual("BLOCKED", case_status)
        # Operator resume: a returns to PENDING, the case reopens, and
        # the next advance restarts a (attempt 3) without touching s.
        with self.store.transaction() as cur:
            orchestrate._kv_set(
                cur, orchestrate._kv_key("case-1", "plan"), plan)
        ok, _detail = dataflow.resume_node(self.store, "case-1", "a")
        self.assertTrue(ok)
        self.assertEqual("OPEN", self.store.scalar(
            "SELECT status FROM cases WHERE id=?", ("case-1",))[0])
        orchestrate._advance_work(self.store, "case-1", None)
        states = self.node_states()
        self.assertEqual(("RUNNING", 3), states["a"][:2])
        self.assertEqual("PENDING", states["b"][0])

    def test_output_missing_pokes_from_lite(self):
        # Backstage Lite (not the integrator seat, node c/seat-b)
        # gets the short poke turn for the seat whose output is
        # missing (user direction 2026-12-12); the retry
        # instruction notes Lite poked and the integrator waits.
        plan = _chain_plan()
        plan["nodes"][0]["seat"] = "seat-c"
        plan, created = self._start(plan=plan)
        states = self.node_states()
        self.set_dispatch_status(states["s"][2], "SUCCEEDED")
        self.add_registry_row(states["s"][2],
                              "auto/seat-a/work/s/s/w.md")
        self.set_dispatch_status(states["a"][2], "SUCCEEDED")
        orchestrate._advance_work(self.store, "case-1", None)
        rows = self.store.fetchall(
            "SELECT input_ref FROM dispatches "
            "WHERE input_ref LIKE '%裏方としての一言%'")
        self.assertEqual(1, len(rows))
        self.assertIn("成果物（x）がありません", rows[0][0])
        snap = json.loads(rows[0][0])
        self.assertEqual("lite", snap["resident"])
        self.assertEqual("handover", snap["lane"])
        self.assertTrue(snap["poke"])
        self.assertNotIn("internal", snap)
        # No seat spends a turn on the poke.
        self.assertEqual(0, self.store.scalar(
            "SELECT COUNT(*) FROM dispatches "
            "WHERE input_ref LIKE '%統合役としての一言%'")[0])
        # Retry dispatch for a carries the poke note.
        states = self.node_states()
        self.assertEqual(("RUNNING", 2), states["a"][:2])
        instr = self.store.scalar(
            "SELECT input_ref FROM dispatches WHERE id=?",
            (states["a"][2],))[0]
        self.assertIn("【催促】", instr)
        self.assertIn("裏方の Lite が部屋で催促しています", instr)
        self.assertIn("まず短く応答してから", instr)

    def test_idle_seat_takes_over_exhausted_node(self):
        # Node a (seat-c) produces nothing twice; an idle seat not
        # carrying a plan node (seat-e, first in registry order
        # after seat-b/seat-a/seat-c) takes over instead of the
        # integrator (node c, seat-b) or blocking the case.
        plan = _chain_plan()
        plan["nodes"][0]["seat"] = "seat-c"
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
        for _ in range(2):
            states = self.node_states()
            self.set_dispatch_status(states["a"][2], "SUCCEEDED")
            orchestrate._advance_work(self.store, "case-1", None)
        states = self.node_states()
        # Reassigned to seat-e and already re-released (attempt 3).
        self.assertEqual(("RUNNING", 3), states["a"][:2])
        self.assertEqual("seat-e", self.store.scalar(
            "SELECT seat FROM plan_nodes WHERE case_id=? "
            "AND node_id='a'", ("case-1",))[0])
        self.assertEqual("OPEN", self.store.scalar(
            "SELECT status FROM cases WHERE id=?", ("case-1",))[0])
        rows = self.store.fetchall(
            "SELECT input_ref FROM dispatches "
            "WHERE input_ref LIKE '%自分で作ることにしました%'")
        self.assertEqual(1, len(rows))
        snap = json.loads(rows[0][0])
        self.assertEqual("seat-e", snap["resident"])
        self.assertTrue(snap["poke"])
        instr = self.store.scalar(
            "SELECT input_ref FROM dispatches WHERE id=?",
            (states["a"][2],))[0]
        self.assertIn("引き継ぎ", instr)
        # The takeover attempt produces the artifact: node DONE.
        self.set_dispatch_status(states["a"][2], "SUCCEEDED")
        self.add_registry_row(states["a"][2], "auto/seat-e/work/s/a/x.md")
        orchestrate._advance_work(self.store, "case-1", None)
        self.assertEqual("DONE", self.node_states()["a"][0])

    def test_takeover_seat_skips_busy_and_cooling(self):
        import sqlite3
        cur = sqlite3.connect(":memory:").cursor()
        cur.execute("CREATE TABLE plan_nodes (seat TEXT, status TEXT)")
        cur.execute("CREATE TABLE lane_runtime (lane_name TEXT, "
                    "cooldown_until TEXT)")
        plan = _chain_plan()
        plan["nodes"][0]["seat"] = "seat-c"
        integrator = plan["nodes"][3]
        # seat-e busy elsewhere, seat-d cooling: next idle is seat-f.
        cur.execute("INSERT INTO plan_nodes VALUES ('seat-e',"
                    "'RUNNING')")
        cur.execute("INSERT INTO lane_runtime VALUES ('seat-d',"
                    "'2999-01-01T00:00:00Z')")
        self.assertEqual(
            "seat-f", orchestrate._takeover_seat(
                cur, plan, plan["nodes"][0], integrator))
        # Everyone else busy: fall back to the integrator.
        for seat in ("seat-f", "seat-j", "seat-g", "seat-h"):
            cur.execute("INSERT INTO plan_nodes VALUES (?, 'RUNNING')",
                        (seat,))
        self.assertEqual(
            "seat-b", orchestrate._takeover_seat(
                cur, plan, plan["nodes"][0], integrator))

    def test_finalize_settles_late_nodes(self):
        # A node still running when the case reaches FINALIZE is
        # settled there: plan_nodes must not stay RUNNING after
        # its dispatch SUCCEEDED.
        plan, created = self._start()
        states = self.node_states()
        self.set_dispatch_status(states["a"][2], "SUCCEEDED")
        self.add_registry_row(states["a"][2], "auto/seat-b/work/s/a/x.md")
        with self.store.transaction() as cur:
            cur.execute("UPDATE cases SET phase='FINALIZE' "
                        "WHERE id='case-1'")
        orchestrate._advance_case(self.store, "case-1", "FINALIZE",
                                  None)
        self.assertEqual("DONE", self.node_states()["a"][0])

    def test_upstream_failure_blocks_downstream(self):
        plan, created = self._start()
        states = self.node_states()
        self.set_dispatch_status(states["a"][2], "FAILED")
        self.set_dispatch_status(states["s"][2], "SUCCEEDED")
        self.add_registry_row(states["s"][2], "auto/seat-a/work/s/s/w.md")
        orchestrate._advance_work(self.store, "case-1", None)
        states = self.node_states()
        self.assertEqual("FAILED", states["a"][0])
        self.assertEqual("BLOCKED", states["b"][0])
        self.assertEqual("upstream:a", self.store.scalar(
            "SELECT reason FROM plan_nodes WHERE case_id=? AND "
            "node_id='b'", ("case-1",))[0])

    def test_skip_optional_node(self):
        plan, created = self._start(release=False)
        ok, detail = dataflow.skip_node(self.store, "case-1", "s")
        self.assertTrue(ok, detail)
        self.assertEqual("SKIPPED", self.node_states()["s"][0])
        ok, detail = dataflow.skip_node(self.store, "case-1", "a")
        self.assertFalse(ok)  # required nodes cannot be skipped

    def test_rederive_matches_recorded_states(self):
        plan, created = self._start()
        states = self.node_states()
        self.set_dispatch_status(states["a"][2], "SUCCEEDED")
        self.add_registry_row(states["a"][2], "auto/seat-b/work/s/a/x.md")
        orchestrate._advance_work(self.store, "case-1", None)
        with self.store.transaction() as cur:
            derived = dataflow.rederive(cur, "case-1", plan)
            recorded = {nid: r["status"] for nid, r in
                        dataflow.load_states(cur, "case-1", 1).items()}
        self.assertEqual(recorded, derived)


DOC_FILL = {
    "template": "doc_writing",
    "brief": {"title": "検証レポート", "deliverable": "レポート本文",
              "constraints": [],
              "source_quote": "検証レポートを作ってください"},
    "fill": {"draft": {"seat": "seat-b", "include": True},
             "integrate": {"seat": "seat-a", "include": True},
             "research": {"include": False},
             "review": {"include": False}},
    "announce": "レポートを作成します",
}


class V2FlowTest(StoreGateBase):
    """End to end: flag on, Lite fill -> gated work -> delivery."""

    def setUp(self):
        super().setUp()
        os.environ["GOUGI_PLAN_V2"] = "on"
        self.fill_calls = []
        module = types.ModuleType("gougi.core.triage")

        def request_fill(ctx):
            self.fill_calls.append(ctx)
            return copy.deepcopy(DOC_FILL)

        def request_repair(ctx, fill, errors):
            raise AssertionError("no repair expected on a clean fill")

        module.request_fill = request_fill
        module.request_repair = request_repair
        module.SEAT_PROFILES = {}
        self._prev_module = sys.modules.get("gougi.core.triage")
        self._prev_attr = getattr(harness, "triage", None)
        sys.modules["gougi.core.triage"] = module
        harness.triage = module
        self.addCleanup(self._restore_triage)

    def _restore_triage(self):
        if self._prev_module is None:
            sys.modules.pop("gougi.core.triage", None)
        else:
            sys.modules["gougi.core.triage"] = self._prev_module
        if self._prev_attr is None:
            if hasattr(harness, "triage"):
                delattr(harness, "triage")
        else:
            harness.triage = self._prev_attr

    def test_divide_work_delivery(self):
        self.add_case(instruction="検証レポートを作ってください")
        orch = self.orch()
        self.assertTrue(
            orchestrate._divide_and_fanout(self.store, "case-1", orch))
        self.assertEqual(2, self.orch().get("schema"))
        plan = orchestrate._kv_get(
            self.store, orchestrate._kv_key("case-1", "plan"))
        self.assertEqual("doc_writing", plan["template"]["id"])
        states = self.node_states()
        self.assertEqual({"draft", "integrate"}, set(states))
        self.assertEqual("RUNNING", states["draft"][0])
        self.assertEqual("PENDING", states["integrate"][0])
        artifacts = {a["id"]: a["path"] for a in plan["artifacts"]}
        # Draft completes: manuscript commits, integrate releases.
        self.set_dispatch_status(states["draft"][2], "SUCCEEDED")
        self.add_registry_row(
            states["draft"][2], "auto/seat-b/" + artifacts["manuscript"])
        orchestrate._advance_work(self.store, "case-1", None)
        states = self.node_states()
        self.assertEqual("DONE", states["draft"][0])
        self.assertEqual("RUNNING", states["integrate"][0])
        # Integrate completes: the case exits to a delivery dispatch.
        self.set_dispatch_status(states["integrate"][2], "SUCCEEDED")
        self.add_registry_row(
            states["integrate"][2],
            "auto/seat-a/" + artifacts["deliverable"])
        orchestrate._advance_work(self.store, "case-1", None)
        self.assertEqual("DONE", self.node_states()["integrate"][0])
        delivery = orchestrate._kv_get(
            self.store, orchestrate._kv_key("case-1", "delivery"))
        self.assertTrue(delivery)


SOLO_FILL = {
    "template": "solo",
    "brief": {"title": "検証レポート", "deliverable": "依頼全体への成果物",
              "constraints": [],
              "source_quote": "検証レポートを作ってください"},
    "fill": {"solo": {"seat": "seat-b"}},
    "announce": "担当します",
}


class V2CanaryGateTest(StoreGateBase):
    """Flag on + canary gate: v2 drives only real template plans.

    A solo outcome (chosen, or the repair loop's fallback) declines
    before anything is posted or committed, leaving the case for
    v1's division. The template-plan accept path is V2FlowTest.
    """

    def setUp(self):
        super().setUp()
        os.environ["GOUGI_PLAN_V2"] = "on"
        self.fill = None
        module = types.ModuleType("gougi.core.triage")

        def request_fill(ctx):
            return copy.deepcopy(self.fill)

        def request_repair(ctx, fill, errors):
            return None

        module.request_fill = request_fill
        module.request_repair = request_repair
        module.SEAT_PROFILES = {}
        self._prev_module = sys.modules.get("gougi.core.triage")
        self._prev_attr = getattr(harness, "triage", None)
        sys.modules["gougi.core.triage"] = module
        harness.triage = module
        self.addCleanup(self._restore_triage)

    def _restore_triage(self):
        if self._prev_module is None:
            sys.modules.pop("gougi.core.triage", None)
        else:
            sys.modules["gougi.core.triage"] = self._prev_module
        if self._prev_attr is None:
            if hasattr(harness, "triage"):
                delattr(harness, "triage")
        else:
            harness.triage = self._prev_attr

    def test_solo_fill_declines_and_leaves_the_case_untouched(self):
        self.fill = SOLO_FILL
        self.add_case(instruction="検証レポートを作ってください")
        orch = self.orch()
        self.assertFalse(
            orchestrate._divide_and_fanout_v2(self.store, "case-1", orch))
        self.assertNotEqual(2, self.orch().get("schema"))
        self.assertIsNone(orchestrate._kv_get(
            self.store, orchestrate._kv_key("case-1", "plan")))
        self.assertEqual({}, self.node_states())

    def test_unusable_fill_falls_back_and_declines(self):
        self.fill = None  # repair loop exhausts -> solo fallback plan
        self.add_case(instruction="検証レポートを作ってください")
        orch = self.orch()
        self.assertFalse(
            orchestrate._divide_and_fanout_v2(self.store, "case-1", orch))
        self.assertNotEqual(2, self.orch().get("schema"))
        self.assertEqual({}, self.node_states())
