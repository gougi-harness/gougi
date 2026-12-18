# SPDX-License-Identifier: Apache-2.0
"""Orchestrate tests: kickoff triage modes and the PLAN -> DRAFT -> WORK ->
FINALIZE -> CLOSED phase machine, on a stubbed store (contract 2026-12-07).

triage is Seat-f's file, landed in parallel against the same contract, so these
tests stub the gougi.core.triage module boundary and pin orchestrate's side of
the interface only: classify drives kickoff, plan/validate_plan drive the
PLAN phase, and a plan of None exercises the serial fallback.
"""
import json
import tests  # noqa: F401  (shared fixture)
import os
import shutil
import sys
import tempfile
import types
import unittest
from pathlib import Path

from gougi import core as harness
from gougi.core import settings as config
from gougi.core import orchestrate
from gougi.core.store import Store, now_iso


def _fake_trial_dir(tmp):
    trial = Path(tmp) / "trial"
    trial.mkdir()
    bots = {seat: "uid-fake-%s" % seat
            for seat in ("seat-b", "seat-a", "seat-c", "seat-e", "seat-d",
                         "seat-f", "seat-j", "seat-g", "seat-h", "seat-l",
                         "valve", "seat-k")}
    (trial / "ids.json").write_text(json.dumps({
        "team_id": "team-fake",
        "bot_user": "uid-fake-seat-b",
        "bot2_user": "uid-fake-seat-m",
        "bots": bots,
        "channels": {"main": "ch-fake-main"}}))
    for name in (".token", ".token2", ".admintok"):
        (trial / name).write_text("fake-token-not-a-real-secret\n")
    return str(trial)


TWO_SEAT_PLAN = {
    "assignments": [
        {"seat": "seat-b", "task": "調査して設計をまとめる",
         "scope": "設計テキスト", "required": True},
        {"seat": "seat-a", "task": "実装する",
         "scope": "コード一式", "required": False},
    ],
    "integrator": "seat-b",
}

ASSIGNABLE_SEATS = ["seat-b", "seat-a", "seat-c", "seat-e", "seat-d",
                    "seat-f", "seat-j", "seat-g", "seat-h", "seat-l"]


class StubTriage:
    """Scriptable stand-in for gougi.core.triage (contract signatures only)."""

    def __init__(self):
        self.classify_mode = "work"
        self.plan_answer = dict(TWO_SEAT_PLAN)
        self.plan_calls = []
        self.judge_result = True
        self.judge_calls = []

    def judge_heavy(self, instruction):
        self.judge_calls.append(instruction)
        return self.judge_result

    def judge_valve_tier(self, instruction):
        self.judge_calls.append(instruction)
        return None if self.judge_result is None else (
            "draft_finalize" if self.judge_result else "none")

    clarify_answer = None

    def clarify_question(self, instruction):
        return self.clarify_answer

    def classify(self, text, nominees=None):
        if self.classify_mode == "light":
            return ("light", "short question form")
        if self.classify_mode == "chat":
            return ("chat", "pure greeting")
        if self.classify_mode == "conversation":
            return ("conversation", "stub conversation")
        return ("work", "deliverable keyword")

    def plan(self, instruction, seats, all_addressed=False):
        self.plan_calls.append((instruction, list(seats), all_addressed))
        return self.plan_answer

    def validate_plan(self, plan, seats, max_assignments=None,
                      required_seats=None):
        if not isinstance(plan, dict) or not plan.get("assignments"):
            return (False, ["empty plan"])
        assigned = {a.get("seat") for a in plan["assignments"]}
        missing = [seat for seat in (required_seats or ())
                   if seat not in assigned]
        if missing:
            return (False, ["missing nominated seats: %s"
                            % ", ".join(missing)])
        return (True, [])


class OrchestrateTestBase(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self._orig_dir = config.TRIAL_DIR
        config.TRIAL_DIR = _fake_trial_dir(tmp.name)
        config._token_cache.clear()
        self.addCleanup(config._token_cache.clear)
        self.addCleanup(setattr, config, "TRIAL_DIR", self._orig_dir)
        self.db_path = str(Path(tmp.name) / "orchestrate.db")
        self.store = Store(self.db_path)
        self.addCleanup(self.store._conn.close)
        self._stub_triage()

    # -- triage stub boundary -------------------------------------------

    def _stub_triage(self):
        self.triage = StubTriage()
        import gougi.core.triage as real_triage
        module = types.ModuleType("gougi.core.triage")
        module.classify = self.triage.classify
        module.conversation_flag = lambda: "off"
        module.conversation_check = lambda text, nominees=None: (
            False, "stub")
        module.judge_heavy = self.triage.judge_heavy
        module.judge_valve_tier = self.triage.judge_valve_tier
        # The deliverable signal is deterministic (no Lite call),
        # so the stub delegates to the real implementation.
        module.deliverable_signal = real_triage.deliverable_signal
        module.clarify_question = self.triage.clarify_question
        module.plan = self.triage.plan
        module.validate_plan = self.triage.validate_plan
        module.ASSIGNABLE_SEATS = None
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

    # -- fixtures ---------------------------------------------------------

    def add_case(self, case_id="case-1", phase=None, status="OPEN"):
        with self.store.transaction() as cur:
            cur.execute(
                "INSERT INTO cases (id, root_id, owner_user_id, status, phase, "
                "created_at, updated_at) VALUES (?,?,?,?,?,?,?)",
                (case_id, case_id, "human-user", status, phase,
                 now_iso(), now_iso()))

    def add_pipeline_case(self, case_id="case-1", phase="PLAN", status="OPEN",
                          post_id="post-1", retries=0,
                          instruction="議題:報告ツールを作って",
                          nominees=None):
        self.add_case(case_id=case_id, phase=phase, status=status)
        orch = {"mode": "work", "retries": retries, "post_id": post_id,
                "channel_id": "ch-fake-main",
                "instruction": instruction}
        if nominees is not None:
            orch["nominees"] = nominees
        with self.store.transaction() as cur:
            cur.execute(
                "INSERT INTO idempotency (key,value) VALUES (?,?)",
                ("orch:" + case_id, json.dumps(orch, ensure_ascii=False)))

    def post(self, post_id="post-1", message="議題:報告ツールを作って",
             root_id=""):
        return {"id": post_id, "channel_id": "ch-fake-main",
                "message": message, "root_id": root_id}

    def kickoff(self, case_id="case-1", post=None):
        post = post or self.post()
        self.add_case(case_id=case_id)
        with self.store.transaction() as cur:
            return orchestrate.kickoff(self.store, cur, case_id, post)

    def kv(self, key):
        row = self.store.scalar(
            "SELECT value FROM idempotency WHERE key=?", (key,))
        return json.loads(row[0]) if row else None

    def set_dispatch_status(self, dispatch_id, status):
        with self.store.transaction() as cur:
            cur.execute("UPDATE dispatches SET status=? WHERE id=?",
                        (status, dispatch_id))

    def set_dispatch_result(self, dispatch_id, text):
        import json as _json
        with self.store.transaction() as cur:
            cur.execute("UPDATE dispatches SET result=? WHERE id=?",
                        (_json.dumps({"text": text}), dispatch_id))

    def dispatch_id_at(self, case_id, ordinal):
        for row in self.dispatch_rows(case_id):
            if row[0] == ordinal:
                return row[5]
        raise AssertionError("no dispatch at ordinal %r" % (ordinal,))

    def dispatch_rows(self, case_id="case-1"):
        """(ordinal, source, target, status, input_ref, id) per dispatch.

        The creation ordinal exists only in the dispatch idempotency key
        ("dispatch:[source, ordinal]"), so it is recovered with a join.
        """
        rows = self.store.fetchall(
            "SELECT i.key, d.source_turn_id, d.target_user_id, d.status, "
            "d.input_ref, d.id FROM dispatches d "
            "JOIN idempotency i ON i.value=d.id "
            "WHERE d.case_id=? AND i.key LIKE 'dispatch:%'", (case_id,))
        parsed = []
        for key, source, target, status, input_ref, dispatch_id in rows:
            ordinal = json.loads(key[len("dispatch:"):])[1]
            parsed.append((ordinal, source, target, status, input_ref,
                           dispatch_id))
        parsed.sort()
        return parsed

    def case_row(self, case_id="case-1"):
        return self.store.scalar(
            "SELECT status, phase, state_reason FROM cases WHERE id=?",
            (case_id,))

    def draft_id(self, case_id="case-1"):
        return self.kv("draft:" + case_id)

    def plan_of(self, case_id="case-1"):
        return self.kv("plan:" + case_id)

    def instruction_at(self, case_id, ordinal):
        dispatch_id = self.dispatch_id_at(case_id, ordinal)
        row = self.store.scalar(
            "SELECT input_ref FROM dispatches WHERE id=?", (dispatch_id,))
        return json.loads(row[0])["instruction"]



    def backdate_dispatch(self, dispatch_id, minutes=11):
        with self.store.transaction() as cur:
            cur.execute(
                "UPDATE dispatches SET updated_at="
                "strftime('%Y-%m-%dT%H:%M:%SZ','now',?) WHERE id=?",
                ("-%d minutes" % minutes, dispatch_id))

class KickoffTest(OrchestrateTestBase):
    def test_chat_records_a_note_and_creates_nothing(self):
        self.triage.classify_mode = "chat"
        mode = self.kickoff()
        self.assertEqual("chat", mode)
        orch = self.kv("orch:case-1")
        self.assertEqual("chat", orch["mode"])
        # Bridge fields ride along on every mode (impl plan 0-2).
        self.assertEqual("post-1", orch["root_post_id"])
        self.assertEqual(1, orch["bridge_v"])
        self.assertEqual([], self.dispatch_rows())
        self.assertIsNone(self.case_row()[1])  # phase stays NULL

    def test_light_summons_the_least_loaded_assignable_seat(self):
        self.triage.classify_mode = "light"
        mode = self.kickoff(post=self.post(message="質問:これは何?"))
        self.assertEqual("light", mode)
        rows = self.dispatch_rows()
        self.assertEqual(1, len(rows))
        ordinal, source, target_user_id, status, input_ref, _ = rows[0]
        self.assertEqual(0, ordinal)
        self.assertEqual("post-1", source)
        self.assertEqual("uid-fake-seat-b", target_user_id)
        self.assertEqual("QUEUED", status)
        snapshot = json.loads(input_ref)
        self.assertEqual("seat-b", snapshot["resident"])
        self.assertEqual("post-1", snapshot["thread_root_id"])
        self.assertEqual("質問:これは何?", snapshot["instruction"])
        self.assertEqual("light", self.kv("orch:case-1")["mode"])

    def test_light_instruction_carries_the_attachment_block(self):
        # Attachments (2026-12-09): classification judges the raw
        # text, but the seat's instruction also carries the block
        # naming the saved attachment paths.
        self.triage.classify_mode = "light"
        post = self.post(message="質問:これは何?")
        post["_attachment_block"] = "【添付ファイル】…: /ws/attachments/p1/a.md"
        mode = self.kickoff(post=post)
        self.assertEqual("light", mode)
        snapshot = json.loads(self.dispatch_rows()[0][4])
        self.assertTrue(
            snapshot["instruction"].startswith("質問:これは何?"))
        self.assertIn("【添付ファイル】", snapshot["instruction"])

    def test_work_instruction_carries_the_attachment_block(self):
        self.triage.classify_mode = "work"
        post = self.post(message="レポートを作って")
        post["_attachment_block"] = "【添付ファイル】…: /ws/attachments/p1/a.md"
        self.kickoff(post=post)
        self.assertIn("【添付ファイル】",
                      self.kv("orch:case-1")["instruction"])

    def test_light_prefers_the_seat_with_fewer_dispatches(self):
        self.triage.classify_mode = "light"
        self.add_case(case_id="case-0")
        with self.store.transaction() as cur:
            cur.execute(
                "INSERT INTO dispatches (id, case_id, source_turn_id, "
                "target_user_id, input_ref, status, created_at, updated_at) "
                "VALUES ('d0','case-0','p0','uid-fake-seat-b','{}','SUCCEEDED',"
                "?,?)", (now_iso(), now_iso()))
        self.kickoff(post=self.post(message="質問:これは何?"))
        rows = self.dispatch_rows()
        self.assertEqual(1, len(rows))
        self.assertEqual("uid-fake-seat-a", rows[0][2])

    def test_work_arms_the_plan_phase(self):
        mode = self.kickoff()
        self.assertEqual("work", mode)
        self.assertEqual(("OPEN", "PLAN", None), self.case_row())
        orch = self.kv("orch:case-1")
        self.assertEqual("work", orch["mode"])
        self.assertEqual(0, orch["retries"])
        self.assertEqual("post-1", orch["post_id"])
        self.assertEqual("議題:報告ツールを作って", orch["instruction"])
        self.assertEqual([], self.dispatch_rows())


class AdvancePlanTest(OrchestrateTestBase):
    def test_plan_creates_the_draft_valve_and_moves_to_draft(self):
        self.add_pipeline_case()
        self.assertEqual(1, orchestrate.advance(self.store))
        self.assertEqual(("OPEN", "DRAFT", None), self.case_row())
        rows = self.dispatch_rows()
        self.assertEqual(1, len(rows))
        ordinal, source, target_user_id, status, input_ref, _ = rows[0]
        self.assertEqual(90, ordinal)
        self.assertEqual("post-1", source)
        self.assertEqual("uid-fake-valve", target_user_id)
        self.assertEqual("QUEUED", status)
        snapshot = json.loads(input_ref)
        self.assertEqual("valve", snapshot["resident"])
        self.assertEqual(self.draft_id(),
                         self.dispatch_id_at("case-1", 90))
        instruction = snapshot["instruction"]
        self.assertIn("プロトタイプ", instruction)
        self.assertIn("ファイルとして保存", instruction)
        self.assertIn("議題:報告ツールを作って", instruction)
        # Division has NOT happened yet: no plan, no planner call.
        self.assertEqual([], self.triage.plan_calls)
        self.assertIsNone(self.kv("plan:case-1"))

    def test_light_judgment_skips_the_draft_and_divides_at_once(self):
        self.triage.judge_result = False
        self.add_pipeline_case(
            instruction="議題:" + "長い依頼" * 80)  # long, but judged light
        self.assertEqual(1, orchestrate.advance(self.store))
        self.assertEqual(("OPEN", "WORK", None), self.case_row())
        rows = self.dispatch_rows()
        self.assertEqual(2, len(rows))  # two assignments, no draft valve
        self.assertEqual("case-1#1", self.plan_of()["plan_ref"])

    def test_lite_announces_the_division_in_its_own_words(self):
        # Lite's sentence leads the post; the assignment table is
        # appended after it (user direction 2026-12-08 supersedes
        # the verbatim-only rule of 2026-12-07).
        self.triage.judge_result = False  # divide immediately
        plan = dict(TWO_SEAT_PLAN)
        plan["announce"] = "分担です。作曲は seat-b、確認は seat-a が見ます。"
        self.triage.plan_answer = plan
        self.add_pipeline_case()
        self.assertEqual(1, orchestrate.advance(self.store))
        rows = self.store.fetchall(
            "SELECT message, props FROM outbox")
        self.assertEqual(1, len(rows))
        self.assertTrue(rows[0][0].startswith(
            "分担です。作曲は seat-b、確認は seat-a が見ます。"))
        self.assertIn("担当:", rows[0][0])
        self.assertIn("- Seat-b:", rows[0][0])
        self.assertIn("- Seat-a:", rows[0][0])
        self.assertIn('"lite"', rows[0][1])

    def test_no_announce_means_no_division_post(self):
        self.triage.judge_result = False
        self.add_pipeline_case()  # TWO_SEAT_PLAN carries no announce
        self.assertEqual(1, orchestrate.advance(self.store))
        self.assertEqual([], self.store.fetchall("SELECT id FROM outbox"))

    def test_content_free_instruction_asks_back_and_closes(self):
        # Guard (2026-12-08): no object of work -> Lite asks back,
        # the case closes, nothing is divided or dispatched.
        self.triage.clarify_answer = "何をSUBTASKで調べましょうか？"
        self.add_pipeline_case(instruction="SUBTASK使ってくれ！")
        self.assertEqual(1, orchestrate.advance(self.store))
        status, phase, _reason = self.case_row()
        self.assertEqual(("DONE", "CLOSED"), (status, phase))
        self.assertEqual([], self.dispatch_rows())
        self.assertEqual([], self.triage.plan_calls)
        self.assertEqual([], self.triage.judge_calls)
        rows = self.store.fetchall("SELECT message, props FROM outbox")
        self.assertEqual(1, len(rows))
        self.assertEqual("何をSUBTASKで調べましょうか？", rows[0][0])
        self.assertIn('"lite"', rows[0][1])

    def test_task_bearing_instruction_still_divides(self):
        self.triage.clarify_answer = None  # a task IS present
        self.triage.judge_result = False
        self.add_pipeline_case()
        self.assertEqual(1, orchestrate.advance(self.store))
        self.assertEqual(2, len(self.dispatch_rows()))

    def test_unjudgeable_falls_back_to_the_length_rule(self):
        self.triage.judge_result = None
        self.add_pipeline_case()  # short instruction -> light by length
        self.assertEqual(1, orchestrate.advance(self.store))
        self.assertEqual(("OPEN", "WORK", None), self.case_row())
        self.assertEqual(2, len(self.dispatch_rows()))

    def test_plan_miss_falls_back_to_one_serial_seat(self):
        self.triage.plan_answer = None
        self.triage.judge_result = False  # divide immediately
        self.add_pipeline_case()
        self.assertEqual(1, orchestrate.advance(self.store))
        plan = self.plan_of()
        self.assertEqual(
            [{"seat": "seat-b", "task": "議題:報告ツールを作って",
              "scope": "全体", "required": True}],
            plan["assignments"])
        self.assertEqual("seat-b", plan["integrator"])
        self.assertEqual(1, len(self.dispatch_rows()))  # the serial seat
        self.assertEqual(("OPEN", "WORK", None), self.case_row())

    def test_plan_miss_with_nominees_fans_out_to_every_nominee(self):
        # User decision 2026-12-09: when the human nominated seats,
        # a planning failure fans the original instruction out to
        # every nominee in parallel instead of collapsing to one.
        self.triage.plan_answer = None
        self.triage.judge_result = False  # divide immediately
        self.add_pipeline_case(nominees=["seat-b", "seat-a", "seat-d"])
        self.assertEqual(1, orchestrate.advance(self.store))
        plan = self.plan_of()
        self.assertEqual(
            [{"seat": seat, "task": "議題:報告ツールを作って",
              "scope": "全体", "required": True}
             for seat in ("seat-b", "seat-a", "seat-d")],
            plan["assignments"])
        self.assertEqual("seat-b", plan["integrator"])
        self.assertEqual(3, len(self.dispatch_rows()))
        self.assertEqual(("OPEN", "WORK", None), self.case_row())

    def test_single_nominee_skips_the_division(self):
        # User direction 2026-12-09: with exactly one nominee the
        # division is ceremony -- the planner is never consulted, no
        # announcement is posted, and the seat is dispatched with
        # the original instruction whole.
        self.triage.judge_result = False  # divide immediately
        self.add_pipeline_case(nominees=["seat-b"])
        self.assertEqual(1, orchestrate.advance(self.store))
        self.assertEqual([], self.triage.plan_calls)
        plan = self.plan_of()
        self.assertEqual(
            [{"seat": "seat-b", "task": "議題:報告ツールを作って",
              "scope": "全体", "required": True}],
            plan["assignments"])
        self.assertEqual("seat-b", plan["integrator"])
        self.assertNotIn("announce", plan)
        self.assertEqual(1, len(self.dispatch_rows()))
        self.assertEqual(0, self.store.scalar(
            "SELECT count(*) FROM outbox WHERE record_type='notice'")[0])
        self.assertEqual(("OPEN", "WORK", None), self.case_row())

    def test_plan_without_agenda_state_waits(self):
        self.add_case(phase="PLAN")  # no orch kv: kickoff never ran
        self.assertEqual(0, orchestrate.advance(self.store))
        self.assertEqual(("OPEN", "PLAN", None), self.case_row())
        self.assertEqual([], self.dispatch_rows())


class AdvanceDraftTest(OrchestrateTestBase):
    def prepare(self, **kwargs):
        self.add_pipeline_case(**kwargs)
        self.assertEqual(1, orchestrate.advance(self.store))
        return self.draft_id()

    def test_running_draft_waits(self):
        self.prepare()
        self.assertEqual(0, orchestrate.advance(self.store))
        self.assertEqual(("OPEN", "DRAFT", None), self.case_row())
        self.assertEqual(1, len(self.dispatch_rows()))

    def test_succeeded_draft_fans_out_one_dispatch_per_assignment(self):
        self.set_dispatch_status(self.prepare(), "SUCCEEDED")
        self.assertEqual(1, orchestrate.advance(self.store))
        self.assertEqual(("OPEN", "WORK", None), self.case_row())
        rows = self.dispatch_rows()
        self.assertEqual(3, len(rows))  # draft valve + two assignments
        self.assertEqual("uid-fake-seat-b",
                         self.store.scalar(
                             "SELECT target_user_id FROM dispatches "
                             "WHERE id=?",
                             (self.dispatch_id_at("case-1", 10),))[0])
        self.assertEqual("uid-fake-seat-a",
                         self.store.scalar(
                             "SELECT target_user_id FROM dispatches "
                             "WHERE id=?",
                             (self.dispatch_id_at("case-1", 11),))[0])
        instruction = self.instruction_at("case-1", 10)
        self.assertIn("調査して設計をまとめる", instruction)
        self.assertIn("scope: 設計テキスト", instruction)
        self.assertIn("plan_ref: case-1#1", instruction)

    def test_fan_out_snapshot_covers_the_origin_thread(self):
        self.set_dispatch_status(self.prepare(), "SUCCEEDED")
        self.assertEqual(1, orchestrate.advance(self.store, None))
        snapshot = json.loads(self.store.scalar(
            "SELECT input_ref FROM dispatches WHERE id=?",
            (self.dispatch_id_at("case-1", 10),))[0])
        self.assertEqual("post-1", snapshot["thread_root_id"])
        self.assertEqual("post-1", snapshot["until_post_id"])

    def test_succeeded_draft_reads_the_latest_thread_post_via_client(self):
        self.set_dispatch_status(self.prepare(), "SUCCEEDED")

        class ThreadClient:
            posts = [
                {"id": "post-1", "root_id": "", "create_at": 100},
                {"id": "reply-7", "root_id": "post-1", "create_at": 300},
                {"id": "reply-9", "root_id": "post-1", "create_at": 500},
                {"id": "unrelated", "root_id": "", "create_at": 900},
            ]

            def recent_posts(self, channel_id, limit):
                return self.posts[:limit]

        self.assertEqual(1, orchestrate.advance(self.store, ThreadClient()))
        snapshot = json.loads(self.store.scalar(
            "SELECT input_ref FROM dispatches WHERE id=?",
            (self.dispatch_id_at("case-1", 10),))[0])
        self.assertEqual("reply-9", snapshot["until_post_id"])

    def test_failed_draft_retries_with_a_fresh_source_key(self):
        draft_id = self.prepare()
        self.set_dispatch_status(draft_id, "FAILED")
        self.backdate_dispatch(draft_id)
        self.assertEqual(1, orchestrate.advance(self.store))
        self.assertEqual(("OPEN", "DRAFT", None), self.case_row())
        sources = sorted(row[1] for row in self.dispatch_rows())
        self.assertEqual(["post-1", "post-1:draft:0"], sources)
        self.assertEqual(1, self.kv("orch:case-1")["retries"])
        # the kv row points at the newest attempt (the retry source)
        self.assertEqual(
            "post-1:draft:0",
            self.store.scalar(
                "SELECT source_turn_id FROM dispatches WHERE id=?",
                (self.draft_id(),))[0])

    def test_failed_draft_blocks_after_the_retry_budget(self):
        self.prepare()
        for _ in range(orchestrate.MAX_DRAFT_RETRIES + 1):
            failed_id = self.draft_id()
            self.set_dispatch_status(failed_id, "FAILED")
            self.backdate_dispatch(failed_id)
            orchestrate.advance(self.store)
        self.assertEqual(("BLOCKED", "DRAFT", "draft_failed"),
                         self.case_row())
        self.assertEqual("draft_failed", self.kv("orch:case-1")["note"])
        self.assertEqual(orchestrate.MAX_DRAFT_RETRIES,
                         self.kv("orch:case-1")["retries"])
        draft_sources = [row[1] for row in self.dispatch_rows()
                         if row[0] == 90]
        self.assertEqual(orchestrate.MAX_DRAFT_RETRIES + 1,
                         len(draft_sources))
        # A blocked case leaves the pipeline pass alone from now on.
        self.assertEqual(0, orchestrate.advance(self.store))

    def test_failed_draft_keeps_retrying_past_the_finalize_budget(self):
        # The draft horizon is far longer than the finalize budget:
        # a quota outage is measured in hours, and no seat work
        # starts until a draft lands (user decision 2026-12-08).
        self.prepare()
        for _ in range(orchestrate.MAX_VALVE_RETRIES + 1):
            failed_id = self.draft_id()
            self.set_dispatch_status(failed_id, "FAILED")
            self.backdate_dispatch(failed_id)
            self.assertEqual(1, orchestrate.advance(self.store))
        self.assertEqual(("OPEN", "DRAFT", None), self.case_row())
        self.assertEqual(orchestrate.MAX_VALVE_RETRIES + 1,
                         self.kv("orch:case-1")["retries"])

    def test_first_draft_failure_records_one_early_signal(self):
        draft_id = self.prepare()
        self.set_dispatch_status(draft_id, "FAILED")
        self.backdate_dispatch(draft_id)
        orchestrate.advance(self.store)
        events = self.store.fetchall(
            "SELECT kind FROM events WHERE kind='draft_valve_failed'")
        self.assertEqual(1, len(events))
        self.assertTrue(self.kv("orch:case-1")["draft_failure_signaled"])
        # A later failure does not signal a second time.
        retry_id = self.draft_id()
        self.set_dispatch_status(retry_id, "FAILED")
        self.backdate_dispatch(retry_id)
        orchestrate.advance(self.store)
        events = self.store.fetchall(
            "SELECT kind FROM events WHERE kind='draft_valve_failed'")
        self.assertEqual(1, len(events))


class AdvanceWorkTest(OrchestrateTestBase):
    def prepare_at_work(self):
        self.add_pipeline_case()
        self.assertEqual(1, orchestrate.advance(self.store))
        self.set_dispatch_status(self.draft_id(), "SUCCEEDED")
        self.assertEqual(1, orchestrate.advance(self.store))
        self.assertEqual(("OPEN", "WORK", None), self.case_row())

    def set_ordinal_status(self, ordinal, status):
        self.set_dispatch_status(self.dispatch_id_at("case-1", ordinal), status)

    def test_work_waits_until_every_assignment_is_terminal(self):
        self.prepare_at_work()
        self.set_ordinal_status(10, "SUCCEEDED")  # ordinal 11 still queued
        self.assertEqual(0, orchestrate.advance(self.store))
        self.assertEqual(("OPEN", "WORK", None), self.case_row())
        self.assertEqual(3, len(self.dispatch_rows()))

    def test_work_opens_the_finalize_valve_when_all_succeed(self):
        self.prepare_at_work()
        self.set_ordinal_status(10, "SUCCEEDED")
        self.set_ordinal_status(11, "SUCCEEDED")
        # Stage 0: the barrier opens the integration dispatch first;
        # the finalize valve waits for it.
        self.assertEqual(1, orchestrate.advance(self.store))
        self.assertEqual(("OPEN", "WORK", None), self.case_row())
        rows = {row[0]: row for row in self.dispatch_rows()}
        self.assertEqual("uid-fake-seat-b", rows[89][2])
        self.set_ordinal_status(89, "SUCCEEDED")
        self.assertEqual(1, orchestrate.advance(self.store))
        self.assertEqual(("OPEN", "FINALIZE", None), self.case_row())
        rows = {row[0]: row for row in self.dispatch_rows()}
        self.assertEqual("uid-fake-valve", rows[91][2])
        self.assertEqual(rows[91][1], "post-1")
        self.assertEqual(self.kv("finalize:case-1"),
                         self.dispatch_id_at("case-1", 91))
        instruction = self.instruction_at("case-1", 91)
        self.assertIn("最初の指示と納品物だけ", instruction)
        self.assertIn("seat-b", instruction)
        self.assertIn("seat-a", instruction)
        self.assertIn("SUCCEEDED", instruction)
        self.assertEqual(0, self.kv("orch:case-1")["retries"])

    def test_required_seat_failure_blocks_the_case(self):
        self.prepare_at_work()
        self.set_ordinal_status(10, "FAILED")   # seat-b is required
        self.set_ordinal_status(11, "SUCCEEDED")
        self.assertEqual(1, orchestrate.advance(self.store))
        self.assertEqual(("BLOCKED", "WORK", "required_failed"),
                         self.case_row())
        self.assertEqual("required_failed", self.kv("orch:case-1")["note"])
        self.assertEqual(3, len(self.dispatch_rows()))  # no finalize valve

    def test_optional_seat_failure_still_finalizes(self):
        self.prepare_at_work()
        self.set_ordinal_status(10, "SUCCEEDED")
        self.set_ordinal_status(11, "FAILED")   # seat-a is optional
        self.assertEqual(1, orchestrate.advance(self.store))
        self.set_ordinal_status(89, "SUCCEEDED")  # integration
        self.assertEqual(1, orchestrate.advance(self.store))
        self.assertEqual(("OPEN", "FINALIZE", None), self.case_row())
        self.assertIn("FAILED (optional)", self.instruction_at("case-1", 91))


class IntegrationStageTest(OrchestrateTestBase):
    """Stage 0 (v2 design): after the work barrier, the integrator
    gets exactly one integration dispatch before the exit opens."""

    def prepare_at_work(self):
        self.add_pipeline_case()
        self.assertEqual(1, orchestrate.advance(self.store))
        self.set_dispatch_status(self.draft_id(), "SUCCEEDED")
        self.assertEqual(1, orchestrate.advance(self.store))
        self.assertEqual(("OPEN", "WORK", None), self.case_row())

    def finish_work(self):
        for ordinal in (10, 11):
            self.set_dispatch_status(
                self.dispatch_id_at("case-1", ordinal), "SUCCEEDED")

    def integration_rows(self):
        return [row for row in self.dispatch_rows() if row[0] == 89]

    def test_no_integration_before_the_barrier(self):
        self.prepare_at_work()
        self.set_dispatch_status(self.dispatch_id_at("case-1", 10),
                                 "SUCCEEDED")  # 11 still queued
        self.assertEqual(0, orchestrate.advance(self.store))
        self.assertEqual([], self.integration_rows())
        self.assertFalse(self.kv("orch:case-1").get("integration_id"))

    def test_integration_created_exactly_once(self):
        self.prepare_at_work()
        self.finish_work()
        self.assertEqual(1, orchestrate.advance(self.store))
        self.assertEqual(1, len(self.integration_rows()))
        integration_id = self.kv("orch:case-1")["integration_id"]
        self.assertEqual(integration_id,
                         self.dispatch_id_at("case-1", 89))
        # In flight: further advances wait and create nothing new.
        self.assertEqual(0, orchestrate.advance(self.store))
        self.assertEqual(0, orchestrate.advance(self.store))
        self.assertEqual(1, len(self.integration_rows()))

    def test_integration_instruction_lists_published_artifacts(self):
        self.prepare_at_work()
        work_id = self.dispatch_id_at("case-1", 10)
        with self.store.transaction() as cur:
            cur.execute(
                "INSERT INTO registry (id, name, sha256, kind, seat, "
                "dispatch_id, job_id, spec_hash, provenance, "
                "size_bytes, stored_path, created_at) VALUES "
                "(?,?,?,?,?,?,?,?,?,?,?,?)",
                ("reg-1", "design.md", "ab" * 32, "file", "seat-b",
                 work_id, None, None, "published", 10,
                 "store/ab/design.md", now_iso()))
        self.finish_work()
        self.assertEqual(1, orchestrate.advance(self.store))
        instruction = self.instruction_at("case-1", 89)
        self.assertIn("【案件】", instruction)
        self.assertIn("統合", instruction)
        self.assertIn("design.md", instruction)
        rows = {row[0]: row for row in self.dispatch_rows()}
        self.assertEqual("uid-fake-seat-b", rows[89][2])  # the integrator

    def test_failed_integration_never_blocks(self):
        self.prepare_at_work()
        self.finish_work()
        self.assertEqual(1, orchestrate.advance(self.store))
        self.set_dispatch_status(self.dispatch_id_at("case-1", 89),
                                 "FAILED")
        self.assertEqual(1, orchestrate.advance(self.store))
        self.assertEqual(("OPEN", "FINALIZE", None), self.case_row())
        self.assertIn("統合: FAILED", self.instruction_at("case-1", 91))
        events = self.store.fetchall(
            "SELECT kind FROM events WHERE kind='integration_finished'")
        self.assertEqual(1, len(events))


class PlanV2ShadowTest(OrchestrateTestBase):
    """Stage 1 shadow: with GOUGI_PLAN_V2=shadow the v2 planner loop
    runs alongside v1 and records plan2:<case_id>; execution is v1."""

    SOLO_FILL = {
        "template": "solo",
        "brief": {"title": "報告ツール", "deliverable": "ツール一式",
                  "constraints": [],
                  "source_quote": "議題:報告ツールを作って"},
        "fill": {"solo": {"seat": "seat-b"}},
        "announce": "単席で進めます。",
    }

    def setUp(self):
        super().setUp()
        module = sys.modules["gougi.core.triage"]
        module.request_fill = lambda ctx: dict(self.SOLO_FILL)
        module.request_repair = lambda ctx, fill, errors: None
        self._prev_env = os.environ.get("GOUGI_PLAN_V2")
        os.environ["GOUGI_PLAN_V2"] = "shadow"
        self.addCleanup(self._restore_env)

    def _restore_env(self):
        if self._prev_env is None:
            os.environ.pop("GOUGI_PLAN_V2", None)
        else:
            os.environ["GOUGI_PLAN_V2"] = self._prev_env

    def test_shadow_records_plan2_and_v1_still_fans_out(self):
        self.add_pipeline_case()
        self.assertEqual(1, orchestrate.advance(self.store))
        self.set_dispatch_status(self.draft_id(), "SUCCEEDED")
        self.assertEqual(1, orchestrate.advance(self.store))
        self.assertEqual(("OPEN", "WORK", None), self.case_row())
        record = self.kv("plan2:case-1")
        self.assertIsNotNone(record)
        self.assertTrue(record["first_pass"])
        self.assertFalse(record["used_fallback"])
        self.assertEqual("solo", record["template"])
        self.assertEqual("plan/v2", record["plan"]["schema"])
        # The case's pinned schema stays 1 (v2 is record-only here).
        self.assertEqual(1, self.kv("orch:case-1")["schema"])

    def test_shadow_off_records_nothing(self):
        os.environ["GOUGI_PLAN_V2"] = "off"
        self.add_pipeline_case()
        self.assertEqual(1, orchestrate.advance(self.store))
        self.set_dispatch_status(self.draft_id(), "SUCCEEDED")
        self.assertEqual(1, orchestrate.advance(self.store))
        self.assertIsNone(self.kv("plan2:case-1"))


class AdvanceFinalizeTest(OrchestrateTestBase):
    def prepare_at_finalize(self):
        self.add_pipeline_case()
        self.assertEqual(1, orchestrate.advance(self.store))
        self.set_dispatch_status(self.draft_id(), "SUCCEEDED")
        self.assertEqual(1, orchestrate.advance(self.store))
        for ordinal in (10, 11):
            self.set_dispatch_status(self.dispatch_id_at("case-1", ordinal),
                                     "SUCCEEDED")
        self.assertEqual(1, orchestrate.advance(self.store))
        self.set_dispatch_status(self.dispatch_id_at("case-1", 89),
                                 "SUCCEEDED")  # integration
        self.assertEqual(1, orchestrate.advance(self.store))
        return self.kv("finalize:case-1")

    def test_succeeded_finalize_closes_the_case(self):
        finalize_id = self.prepare_at_finalize()
        self.set_dispatch_status(finalize_id, "SUCCEEDED")
        self.assertEqual(1, orchestrate.advance(self.store))
        self.assertEqual(("DONE", "CLOSED", None), self.case_row())

    def source_of(self, dispatch_id):
        return self.store.scalar(
            "SELECT source_turn_id FROM dispatches WHERE id=?",
            (dispatch_id,))[0]



    def test_failed_finalize_retries_then_blocks(self):
        finalize_id = self.prepare_at_finalize()
        self.set_dispatch_status(finalize_id, "FAILED")
        self.backdate_dispatch(finalize_id)
        self.assertEqual(1, orchestrate.advance(self.store))
        retry1 = self.kv("finalize:case-1")
        self.assertNotEqual(finalize_id, retry1)
        self.assertEqual("post-1:final:0", self.source_of(retry1))
        self.assertEqual(1, self.kv("orch:case-1")["retries"])
        self.set_dispatch_status(retry1, "FAILED")
        self.backdate_dispatch(retry1)
        self.assertEqual(1, orchestrate.advance(self.store))
        retry2 = self.kv("finalize:case-1")
        self.assertEqual("post-1:final:1", self.source_of(retry2))
        self.set_dispatch_status(retry2, "FAILED")
        self.backdate_dispatch(retry2)
        self.assertEqual(1, orchestrate.advance(self.store))
        self.assertEqual(("BLOCKED", "FINALIZE", "finalize_failed"),
                         self.case_row())
        self.assertEqual("finalize_failed", self.kv("orch:case-1")["note"])
        finalize_sources = sorted(row[1] for row in self.dispatch_rows()
                                  if row[0] == 91)
        self.assertEqual(["post-1", "post-1:final:0", "post-1:final:1"],
                         finalize_sources)


    def test_failed_finalize_waits_out_the_retry_delay(self):
        finalize_id = self.prepare_at_finalize()
        self.set_dispatch_status(finalize_id, "FAILED")
        # Just failed: the valve is NOT recreated yet (an upstream
        # outage must not burn the retry budget on instant failures).
        self.assertEqual(0, orchestrate.advance(self.store))
        self.assertEqual(finalize_id, self.kv("finalize:case-1"))
        self.backdate_dispatch(finalize_id)
        self.assertEqual(1, orchestrate.advance(self.store))
        self.assertNotEqual(finalize_id, self.kv("finalize:case-1"))


class FullPipelineTest(OrchestrateTestBase):
    def test_plan_to_closed_on_a_stubbed_store(self):
        # A long agenda: the valve bookends apply (>= 200 chars); small
        # work skips them (ValveSizingTest covers that path).
        long_agenda = ("議題：報告ツールを本格的に作ってください。"
                       "要件の調査、設計、実装、テストまで含みます。") * 5
        self.kickoff(post=self.post(message=long_agenda))
        phases = [self.case_row()[1]]
        # PLAN -> DRAFT (draft valve queued)
        self.assertEqual(1, orchestrate.advance(self.store))
        phases.append(self.case_row()[1])
        # DRAFT waits while the valve runs, then fans out on success
        self.assertEqual(0, orchestrate.advance(self.store))
        self.set_dispatch_status(self.draft_id(), "SUCCEEDED")
        self.assertEqual(1, orchestrate.advance(self.store))
        phases.append(self.case_row()[1])
        # WORK waits for the seats, then the integration dispatch,
        # then the finalize valve (stage 0: WORK spans both steps)
        self.assertEqual(0, orchestrate.advance(self.store))
        for ordinal in (10, 11):
            self.set_dispatch_status(self.dispatch_id_at("case-1", ordinal),
                                     "SUCCEEDED")
        self.assertEqual(1, orchestrate.advance(self.store))
        self.set_dispatch_status(self.dispatch_id_at("case-1", 89),
                                 "SUCCEEDED")
        self.assertEqual(1, orchestrate.advance(self.store))
        phases.append(self.case_row()[1])
        # FINALIZE closes the case
        self.set_dispatch_status(self.kv("finalize:case-1"), "SUCCEEDED")
        self.assertEqual(1, orchestrate.advance(self.store))
        phases.append(self.case_row()[1])
        self.assertEqual(["PLAN", "DRAFT", "WORK", "FINALIZE", "CLOSED"],
                         phases)
        self.assertEqual("DONE", self.case_row()[0])


class DeliverableGateTest(OrchestrateTestBase):
    """The agenda names a file; seats report success; the file must
    actually exist before the case may close (menu-drill lesson)."""

    def setUp(self):
        super().setUp()
        self.triage.judge_result = None  # short agenda -> light by length
        self._tmp = tempfile.mkdtemp()
        self._ws = orchestrate.WORKSPACE_DIR
        orchestrate.WORKSPACE_DIR = self._tmp

    def tearDown(self):
        orchestrate.WORKSPACE_DIR = self._ws
        shutil.rmtree(self._tmp, ignore_errors=True)
        super().tearDown()

    def _run_work(self):
        self.kickoff(post=self.post(
            message="議題：喫茶店のメモを memo-gate.txt に保存して"))
        self.assertEqual(1, orchestrate.advance(self.store))
        for ordinal in (10, 11):
            self.set_dispatch_status(
                self.dispatch_id_at("case-1", ordinal), "SUCCEEDED")

    def test_missing_file_triggers_repair_then_closes(self):
        self._run_work()
        # Stage 0: integration runs before the deliverable gate.
        self.assertEqual(1, orchestrate.advance(self.store))
        integration_id = self.kv("orch:case-1").get("integration_id")
        self.assertTrue(integration_id)
        self.set_dispatch_status(integration_id, "SUCCEEDED")
        self.assertEqual(1, orchestrate.advance(self.store))
        orch = self.kv("orch:case-1")
        self.assertEqual(1, orch.get("repairs"))
        repair_id = orch.get("repair_id")
        self.assertTrue(repair_id)
        self.assertEqual("WORK", self.case_row()[1])
        with open(os.path.join(self._tmp, "memo-gate.txt"), "w") as fh:
            fh.write("menu")
        self.set_dispatch_status(repair_id, "SUCCEEDED")
        self.assertEqual(1, orchestrate.advance(self.store))
        delivery_id = self.kv("delivery:case-1")
        self.assertTrue(delivery_id)
        self.set_dispatch_status(delivery_id, "SUCCEEDED")
        self.assertEqual(1, orchestrate.advance(self.store))
        self.assertEqual(("DONE", "CLOSED"), self.case_row()[:2])

    def test_still_missing_after_repair_blocks(self):
        self._run_work()
        self.assertEqual(1, orchestrate.advance(self.store))
        integration_id = self.kv("orch:case-1").get("integration_id")
        self.set_dispatch_status(integration_id, "SUCCEEDED")
        self.assertEqual(1, orchestrate.advance(self.store))
        repair_id = self.kv("orch:case-1").get("repair_id")
        self.set_dispatch_status(repair_id, "SUCCEEDED")
        self.assertEqual(1, orchestrate.advance(self.store))
        self.assertEqual("BLOCKED", self.case_row()[0])

    def test_named_files_extraction(self):
        self.assertEqual(
            ["a.txt", "dir/b.md"],
            orchestrate._named_files("a.txt と dir/b.md を作って a.txt"))
        self.assertEqual([], orchestrate._named_files("ファイルは作らない"))


class _StubClient:
    def channel_posts_since(self, channel_id, since_ms):
        return []

    def recent_posts(self, channel_id, limit):
        return []


class RunnerWiringTest(OrchestrateTestBase):
    def make_runner(self, **overrides):
        from gougi.core import runner as runner_module
        defaults = dict(
            db_path=self.db_path, store=self.store,
            channels=["ch-fake-main"], poll_interval=0.0,
            client_for=lambda resident: _StubClient(),
            worker_id="runner-orchestrate-test")
        defaults.update(overrides)
        return runner_module.Runner(**defaults)

    def test_cycle_reports_the_orchestrate_count(self):
        self.add_pipeline_case(phase="DRAFT")  # waiting valve: nothing moves
        counts = self.make_runner().cycle()
        self.assertIn("orchestrate", counts)
        self.assertEqual(0, counts["orchestrate"])

    def test_cycle_survives_an_orchestrate_failure(self):
        def boom(resident):
            raise RuntimeError("no client available")

        counts = self.make_runner(client_for=boom).cycle()
        self.assertIn("turns_run", counts)
        self.assertNotIn("orchestrate", counts)


if __name__ == "__main__":
    unittest.main()


class ValveSizingTest(OrchestrateTestBase):
    """Small work (< 200 chars) runs without the officer valve
    (user decision 2026-12-07): no DRAFT, no FINALIZE."""

    def _set_valve(self, case_id, value):
        orch = self.kv("orch:" + case_id)
        orch["valve"] = value
        orch["heavy"] = value
        with self.store.transaction() as cur:
            cur.execute("UPDATE idempotency SET value=? WHERE key=?",
                        (json.dumps(orch, ensure_ascii=False),
                         "orch:" + case_id))

    def test_kickoff_short_work_disables_the_valve(self):
        self.triage.judge_result = None  # unjudgeable -> length fallback
        self.kickoff()
        orchestrate.advance(self.store)
        self.assertFalse(self.kv("orch:case-1")["valve"])
        self.assertFalse(self.kv("orch:case-1")["heavy"])

    def test_kickoff_long_work_enables_the_valve(self):
        self.triage.judge_result = None  # unjudgeable -> length fallback
        post = self.post(message="議題:" + "詳細な報告ツールを作ってください。" * 20)
        self.kickoff(post=post)
        orchestrate.advance(self.store)
        self.assertTrue(self.kv("orch:case-1")["valve"])
        self.assertTrue(self.kv("orch:case-1")["heavy"])

    def test_kickoff_long_exchange_keeps_the_valve_closed(self):
        # Fallback deliverable gate (2026-12-09): a long post that
        # seeks no deliverable must not open the valve on length
        # alone (the conlang conversation test regression).
        self.triage.judge_result = None  # unjudgeable -> length fallback
        post = self.post(message="議題:" +
                         "お互いに読み解くのが難しい人工言語で話しかけて"
                         "会話が成立するかどうかを試してみてください。" * 8)
        self.kickoff(post=post)
        orchestrate.advance(self.store)
        self.assertFalse(self.kv("orch:case-1")["valve"])
        self.assertFalse(self.kv("orch:case-1")["heavy"])

    def test_no_valve_plan_fans_out_without_a_draft(self):
        self.add_pipeline_case()
        self._set_valve("case-1", False)
        self.assertEqual(1, orchestrate.advance(self.store))
        self.assertEqual(("OPEN", "WORK", None), self.case_row())
        rows = self.dispatch_rows()
        self.assertEqual(2, len(rows))
        self.assertFalse(any(r[0] == 90 for r in rows))

    def test_no_valve_work_goes_to_resident_delivery(self):
        # No mechanical completion (user, 2026-12-07): settled work
        # dispatches do not close a light case. The plan's
        # integrator gets a delivery turn and judges the result.
        self.add_pipeline_case()
        self._set_valve("case-1", False)
        self.assertEqual(1, orchestrate.advance(self.store))
        for row in self.dispatch_rows():
            self.set_dispatch_status(row[5], "SUCCEEDED")
        # Stage 0: the integration dispatch precedes the delivery turn.
        self.assertEqual(1, orchestrate.advance(self.store))
        self.set_dispatch_status(self.dispatch_id_at("case-1", 89),
                                 "SUCCEEDED")
        self.assertEqual(1, orchestrate.advance(self.store))
        self.assertEqual(("OPEN", "FINALIZE", None), self.case_row())
        self.assertFalse(any(r[0] == 91 for r in self.dispatch_rows()))
        delivery_id = self.kv("delivery:case-1")
        self.assertTrue(delivery_id)
        self.assertEqual(delivery_id,
                         self.dispatch_id_at("case-1", 93))
        self.set_dispatch_status(delivery_id, "SUCCEEDED")
        self.set_dispatch_result(delivery_id, "【納品】まとめました")
        self.assertEqual(1, orchestrate.advance(self.store))
        self.assertEqual(("DONE", "CLOSED", None), self.case_row())

    def test_delivery_judged_incomplete_blocks_the_case(self):
        self.add_pipeline_case()
        self._set_valve("case-1", False)
        self.assertEqual(1, orchestrate.advance(self.store))
        for row in self.dispatch_rows():
            self.set_dispatch_status(row[5], "SUCCEEDED")
        self.assertEqual(1, orchestrate.advance(self.store))
        self.set_dispatch_status(self.dispatch_id_at("case-1", 89),
                                 "SUCCEEDED")
        self.assertEqual(1, orchestrate.advance(self.store))
        delivery_id = self.kv("delivery:case-1")
        self.set_dispatch_status(delivery_id, "SUCCEEDED")
        self.set_dispatch_result(
            delivery_id, "【未完成】本体ファイルがありません")
        self.assertEqual(1, orchestrate.advance(self.store))
        self.assertEqual(("BLOCKED", "FINALIZE", "delivery_incomplete"),
                         self.case_row())

    def test_dead_required_assignment_blocks_case(self):
        self.add_pipeline_case()
        self._set_valve("case-1", False)
        self.assertEqual(1, orchestrate.advance(self.store))
        rows = self.dispatch_rows()
        self.set_dispatch_status(rows[0][5], "DEAD")
        self.set_dispatch_status(rows[1][5], "SUCCEEDED")
        self.assertEqual(1, orchestrate.advance(self.store))
        self.assertEqual(("BLOCKED", "WORK", "required_failed"), self.case_row())


class PlanSummaryMessageTests(unittest.TestCase):
    """The announcement post carries Lite's sentence AND the table
    (user direction 2026-12-08)."""

    def test_announce_plus_assignment_table(self):
        msg = orchestrate._plan_summary_message({
            "announce": "分担を決めました。各自お願いします。",
            "assignments": [
                {"seat": "seat-b", "task": "作曲",
                 "scope": "メロディとハーモニーの作成", "required": True},
                {"seat": "seat-d", "task": "コードレビュー",
                 "scope": "楽曲コードとスクリプトの確認", "required": False},
            ]})
        self.assertTrue(msg.startswith("分担を決めました。"))
        self.assertIn("担当:", msg)
        self.assertIn("- Seat-b: 作曲（メロディとハーモニーの作成）", msg)
        self.assertIn("- Seat-d: コードレビュー", msg)

    def test_no_announce_means_no_post(self):
        self.assertEqual("", orchestrate._plan_summary_message({
            "assignments": [{"seat": "seat-b", "task": "作曲",
                             "scope": "全体", "required": True}]}))

    def test_announce_without_assignments_stays_verbatim(self):
        self.assertEqual("一言だけです。", orchestrate._plan_summary_message(
            {"announce": "一言だけです。", "assignments": []}))

    def test_unknown_seat_falls_back_to_seat_id(self):
        msg = orchestrate._plan_summary_message({
            "announce": "始めます。",
            "assignments": [{"seat": "nosuchseat", "task": "確認",
                             "scope": "全体", "required": True}]})
        self.assertIn("- nosuchseat: 確認（全体）", msg)
