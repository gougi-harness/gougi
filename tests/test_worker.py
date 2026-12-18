# SPDX-License-Identifier: Apache-2.0
"""Stage 2 worker tests: run_once against faked lanes and transport ports.

The config points at a synthetic trial directory with fake IDs and fake
token files, so nothing here touches the real trial environment.
"""
import json
import tests  # noqa: F401  (shared fixture)
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from gougi.core import settings as config
from gougi.core import dispatch, outbox, queue as queue_module, worker
from gougi.core.errors import LaneResult, PermanentLaneError, QuotaError
from gougi.core.store import Store, now_iso


def _fake_trial_dir(tmp):
    trial = Path(tmp) / "trial"
    trial.mkdir()
    (trial / "ids.json").write_text(json.dumps({
        "team_id": "team-fake",
        "bot_user": "uid-fake-seat-b",
        "bot2_user": "uid-fake-seat-m",
        "channels": {"main": "ch-fake-main"}}))
    for name in (".token", ".token2", ".admintok"):
        (trial / name).write_text("fake-token-not-a-real-secret\n")
    return str(trial)


class FakeLanes:
    def __init__(self, result=None, error=None):
        self.calls = []
        self.result = result or LaneResult(
            text="mock reply", model_used="mock",
            tokens_in=3, tokens_out=5, structured=[])
        self.error = error

    def run_lane(self, lane_name, input_snapshot, timeout_s):
        self.calls.append((lane_name, input_snapshot, timeout_s))
        if self.error is not None:
            raise self.error
        return self.result


class FakeTransport:
    """Records the contract calls without touching Luna's modules."""

    def __init__(self):
        self.enqueued = []
        self.created = []

    def enqueue(self, store, **kwargs):
        self.enqueued.append(kwargs)
        return "outbox-fake"

    def create_dispatch(self, store, **kwargs):
        self.created.append(kwargs)
        return "dispatch-fake"


class PlaceholderMethodTest(unittest.TestCase):
    def setUp(self):
        self.store = object()
        self.job = SimpleNamespace(dispatch_id="dispatch-fake")
        self.transport = FakeTransport()

    def test_settlement_returns_false_for_missing_or_failing_method(self):
        self.assertFalse(worker._try_placeholder_settlement(
            self.transport, "missing", self.store, self.job, "message"))

        def fail(*args, **kwargs):
            raise RuntimeError("placeholder unavailable")

        self.transport.edit_placeholder = fail
        self.assertFalse(worker._try_placeholder_settlement(
            self.transport, "edit_placeholder", self.store, self.job,
            "message"))

    def test_failure_update_does_not_inspect_method_result(self):
        class NonBooleanResult:
            def __bool__(self):
                raise AssertionError("result should be ignored")

        def return_non_boolean(*args, **kwargs):
            return NonBooleanResult()

        self.transport.edit_placeholder = return_non_boolean
        self.assertIsNone(worker._placeholder_failed(
            self.transport, self.store, self.job))


class ContractTransport:
    """Wraps the real outbox.enqueue / dispatch.create_dispatch contracts."""

    def __init__(self):
        self.enqueued = []

    def enqueue(self, store, **kwargs):
        self.enqueued.append(kwargs)
        return outbox.enqueue(store, **kwargs)

    def create_dispatch(self, store, **kwargs):
        return dispatch.create_dispatch(store, **kwargs)


class WorkerTestBase(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self._orig_dir = config.TRIAL_DIR
        config.TRIAL_DIR = _fake_trial_dir(tmp.name)
        config._token_cache.clear()
        self.addCleanup(config._token_cache.clear)
        self.addCleanup(setattr, config, "TRIAL_DIR", self._orig_dir)

        self.store = Store(str(Path(tmp.name) / "worker.db"))
        self.addCleanup(self.store._conn.close)
        with self.store.transaction() as cur:
            cur.execute(
                "INSERT INTO cases (id, root_id, owner_user_id, status, "
                "created_at, updated_at) VALUES (?,?,?,?,?,?)",
                ("case-1", "case-1", "human-user", "ACTIVE",
                 now_iso(), now_iso()))
        self.input_ref = {
            "thread_root_id": "root-1",
            "until_post_id": "post-1",
            "instruction": "summarize the thread",
            "channel_id": "ch-fake-main",
            "lane": "mock",
        }
        self.dispatch_id = dispatch.create_dispatch(
            self.store, case_id="case-1", source_turn_id="src-turn-1",
            ordinal=0, target_resident="seat-m",
            instruction=self.input_ref["instruction"],
            input_ref=self.input_ref)
        self.job_id = self.store.scalar(
            "SELECT id FROM jobs WHERE dispatch_id=?", (self.dispatch_id,))[0]

    def _dispatch_row(self):
        return self.store.scalar(
            "SELECT status, result FROM dispatches WHERE id=?",
            (self.dispatch_id,))

    def _job_row(self):
        return self.store.scalar(
            "SELECT status, result FROM jobs WHERE id=?", (self.job_id,))


class RunOnceTest(WorkerTestBase):
    def test_returns_false_when_queue_is_empty(self):
        with self.store.transaction() as cur:
            cur.execute("DELETE FROM jobs")
        self.assertFalse(worker.run_once(self.store, FakeLanes(), FakeTransport()))

    def test_turn_claims_lane_and_enqueues_the_result(self):
        lanes = FakeLanes()
        transport = FakeTransport()
        self.assertTrue(worker.run_once(self.store, lanes, transport))

        lane_name, snapshot, timeout_s = lanes.calls[0]
        self.assertEqual("mock", lane_name)
        self.assertEqual(self.input_ref, snapshot)
        self.assertEqual(worker.TURN_TIMEOUT_S, timeout_s)

        call = transport.enqueued[0]
        self.assertEqual(self.dispatch_id, call["dispatch_id"])
        self.assertEqual("ch-fake-main", call["channel_id"])
        self.assertEqual("turn", call["kind"])
        self.assertEqual(("turn", self.dispatch_id, "1-final"), call["render_key"])
        self.assertEqual("mock reply", call["payload"]["message"])
        self.assertEqual("case-1", call["case_id"])

        self.assertEqual("SUCCEEDED", self._job_row()[0])
        result = json.loads(self._dispatch_row()[1])
        self.assertEqual("mock", result["model_used"])
        self.assertEqual(("SUCCEEDED", self._dispatch_row()[1]),
                         self._dispatch_row())

    def test_turn_creates_followup_dispatches_from_structured_output(self):
        structured = LaneResult(
            text="", model_used="mock", structured=[
                {"target_resident": "seat-b", "instruction": "double-check"}])
        transport = FakeTransport()
        self.assertTrue(
            worker.run_once(self.store, FakeLanes(result=structured), transport))

        call = transport.created[0]
        self.assertEqual("case-1", call["case_id"])
        self.assertEqual(self.dispatch_id, call["source_turn_id"])
        self.assertEqual(0, call["ordinal"])
        self.assertEqual("seat-b", call["target_resident"])
        self.assertEqual("double-check", call["instruction"])
        self.assertEqual("root-1", call["input_ref"]["thread_root_id"])
        self.assertEqual("post-1", call["input_ref"]["until_post_id"])
        self.assertEqual("ch-fake-main", call["input_ref"]["channel_id"])
        self.assertEqual("SUCCEEDED", self._job_row()[0])

    def test_turn_followups_use_the_real_dispatch_contract(self):
        structured = LaneResult(
            text="Done.", model_used="mock", structured=[
                {"target_resident": "seat-b", "instruction": "verify"}])
        transport = ContractTransport()
        self.assertTrue(
            worker.run_once(self.store, FakeLanes(result=structured), transport))
        self.assertEqual(1, self.store.scalar(
            "SELECT COUNT(*) FROM outbox WHERE dispatch_id=?",
            (self.dispatch_id,))[0])
        # The follow-up dispatch exists with its own queued 'turn' job.
        self.assertEqual(2, self.store.scalar(
            "SELECT COUNT(*) FROM dispatches")[0])
        followup_status = self.store.scalar(
            "SELECT j.status FROM jobs j JOIN dispatches d ON j.dispatch_id=d.id "
            "WHERE d.source_turn_id=?", (self.dispatch_id,))[0]
        self.assertEqual("QUEUED", followup_status)
        self.assertEqual("SUCCEEDED", self._job_row()[0])
        self.assertIn("Done.", self.store.scalar(
            "SELECT message FROM outbox WHERE dispatch_id=?",
            (self.dispatch_id,))[0])

    def test_result_post_is_idempotent_across_retries(self):
        transport = ContractTransport()
        self.assertTrue(worker.run_once(self.store, FakeLanes(), transport))
        first = self.store.scalar("SELECT id FROM outbox")[0]
        # Simulate a lease reclaim: the same job runs again over the same
        # dispatch and must not produce a second outbox row.
        with self.store.transaction() as cur:
            cur.execute("UPDATE jobs SET status='QUEUED' WHERE id=?",
                        (self.job_id,))
        self.assertTrue(worker.run_once(self.store, FakeLanes(), transport))
        self.assertEqual(1, self.store.scalar("SELECT COUNT(*) FROM outbox")[0])
        self.assertEqual(first, self.store.scalar("SELECT id FROM outbox")[0])

    def test_permanent_lane_error_fails_without_requeue(self):
        # A deterministic rejection (over-window prompt and kin) is
        # returned to the case side at once: no requeue, no deferral.
        lanes = FakeLanes(error=PermanentLaneError(
            "request was not sent: prompt is too long"))
        self.assertTrue(worker.run_once(self.store, lanes, FakeTransport()))
        self.assertEqual("FAILED", self._job_row()[0])
        self.assertEqual("FAILED", self._dispatch_row()[0])

    def test_lane_failure_requeues_job_and_dispatch(self):
        lanes = FakeLanes(error=RuntimeError("lane is down"))
        self.assertTrue(worker.run_once(self.store, lanes, FakeTransport()))
        self.assertEqual(("QUEUED", None), self._job_row())
        self.assertEqual(("QUEUED", None), self._dispatch_row())
        self.assertEqual(
            "job_failed",
            self.store.scalar(
                "SELECT kind FROM events WHERE kind='job_failed'")[0])

    def test_retry_attempt_resumes_mcode_session(self):
        # Session resume (2026-12-09): attempt 1's lane records the
        # mcode session it created into the snapshot before failing;
        # the worker persists it keyed by job, and attempt 2's
        # snapshot carries it back as resume_session_id.
        class SessionCapturingLanes(FakeLanes):
            def __init__(self):
                super().__init__()
                self.seen_resume = []

            def run_lane(self, lane_name, input_snapshot, timeout_s):
                self.calls.append((lane_name, input_snapshot, timeout_s))
                self.seen_resume.append(
                    input_snapshot.get("resume_session_id"))
                if len(self.calls) == 1:
                    input_snapshot["_mcode_session_id"] = "mvs_test123"
                    raise RuntimeError("lane is down")
                return self.result

        lanes = SessionCapturingLanes()
        self.assertTrue(worker.run_once(self.store, lanes, FakeTransport()))
        self.assertEqual(("QUEUED", None), self._job_row())
        row = self.store.scalar(
            "SELECT value FROM idempotency WHERE key=?",
            ("mcode_session:" + self.job_id,))
        self.assertIsNotNone(row)
        self.assertEqual("mvs_test123", row[0])
        self.assertTrue(worker.run_once(self.store, lanes, FakeTransport()))
        self.assertEqual([None, "mvs_test123"], lanes.seen_resume)

    def test_quota_deferred_attempt_resumes_mcode_session(self):
        # A quota deferral spends no attempt, so the attempts>=2 gate
        # alone would never resume the session and every defer cycle
        # would restart the seat's work from scratch (2026-12-09,
        # case-dac0c2883). The deferral itself must count as a
        # previous run for resume purposes.
        class QuotaSessionLanes(FakeLanes):
            def __init__(self):
                super().__init__()
                self.seen_resume = []

            def run_lane(self, lane_name, input_snapshot, timeout_s):
                self.calls.append((lane_name, input_snapshot, timeout_s))
                self.seen_resume.append(
                    input_snapshot.get("resume_session_id"))
                if len(self.calls) == 1:
                    input_snapshot["_mcode_session_id"] = "mvs_quota1"
                    raise QuotaError("HTTP 429", retry_after_s=30)
                return self.result

        lanes = QuotaSessionLanes()
        self.assertTrue(worker.run_once(self.store, lanes, FakeTransport()))
        row = self.store.scalar(
            "SELECT status, attempts, quota_defers FROM jobs WHERE id=?",
            (self.job_id,))
        self.assertEqual("QUEUED", row[0])
        self.assertEqual(1, row[2])
        self.assertTrue(worker.run_once(self.store, lanes, FakeTransport()))
        self.assertEqual([None, "mvs_quota1"], lanes.seen_resume)

    def test_identity_handover_posts_result_as_the_fallback_actor(self):
        # Identity hand-over (2026-12-09): when the lane reports that a
        # post_as leg started (Generation), the worker posts the takeover
        # notice at once under Generation's name and the turn's result
        # under it too; the seat's placeholder becomes the hand-over
        # note instead of the result text.
        class GenerationLanes(FakeLanes):
            def __init__(self):
                super().__init__()
                self._cb = None

            def set_identity_callback(self, cb):
                self._cb = cb
                return "tok"

            def reset_identity_callback(self, token):
                self._cb = None

            def run_lane(self, lane_name, input_snapshot, timeout_s):
                self.calls.append((lane_name, input_snapshot, timeout_s))
                if self._cb is not None:
                    self._cb("generation")
                return self.result

        class RecordingTransport(FakeTransport):
            def __init__(self):
                super().__init__()
                self.edited = []

            def post_placeholder(self, store, **kwargs):
                return "ph-1"

            def edit_placeholder(self, store, **kwargs):
                self.edited.append(kwargs["message"])
                return True

        lanes = GenerationLanes()
        transport = RecordingTransport()
        self.assertTrue(worker.run_once(self.store, lanes, transport))
        kinds = [(c["kind"], c["payload"].get("resident"))
                 for c in transport.enqueued]
        self.assertIn(("notice", "generation"), kinds)
        turn = [c for c in transport.enqueued if c["kind"] == "turn"][0]
        self.assertEqual("generation", turn["payload"]["resident"])
        self.assertEqual(["（Generation に引き継ぎました）"], transport.edited)
        result = json.loads(self._dispatch_row()[1])
        self.assertEqual("generation", result["post_as"])

    def test_permanent_lane_failure_fails_the_job(self):
        lanes = FakeLanes(error=ValueError("bad instruction"))
        self.assertTrue(worker.run_once(self.store, lanes, FakeTransport()))
        self.assertEqual("FAILED", self._job_row()[0])
        self.assertEqual("FAILED", self._dispatch_row()[0])

    def test_missing_dispatch_fails_the_job(self):
        with self.store.transaction() as cur:
            cur.execute("UPDATE jobs SET dispatch_id='ghost' WHERE id=?",
                        (self.job_id,))
        self.assertTrue(worker.run_once(self.store, FakeLanes(), FakeTransport()))
        self.assertEqual("FAILED", self._job_row()[0])

    def test_snapshot_without_channel_fails_permanently(self):
        with self.store.transaction() as cur:
            cur.execute(
                "UPDATE dispatches SET input_ref=? WHERE id=?",
                (json.dumps({"thread_root_id": "r", "until_post_id": "p",
                             "instruction": "x"}),
                 self.dispatch_id))
        lanes = FakeLanes()
        self.assertTrue(worker.run_once(self.store, lanes, FakeTransport()))
        self.assertEqual("FAILED", self._job_row()[0])
        # The lane must not run without a delivery target.
        self.assertEqual([], lanes.calls)

    def test_unknown_job_kind_is_failed(self):
        with self.store.transaction() as cur:
            cur.execute(
                "UPDATE jobs SET job_type='mystery' WHERE id=?", (self.job_id,))
        self.assertTrue(
            worker.run_once(self.store, FakeLanes(), FakeTransport(),
                            kinds=("mystery",)))
        self.assertEqual("FAILED", self._job_row()[0])


if __name__ == "__main__":
    unittest.main()
