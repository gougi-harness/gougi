# SPDX-License-Identifier: Apache-2.0
"""Stage 2 queue tests: claims, fencing, heartbeat, reclaim, DEAD transitions.

All expiry forcing goes through SQL so the DB clock stays the only clock.
"""
import json
import tests  # noqa: F401  (shared fixture)
import tempfile
import unittest
from pathlib import Path

from gougi.core import queue
from gougi.core.store import Store, now_iso


def _insert_job(store, job_id="job-1", job_type="turn", max_attempts=3,
                dispatch_id=None, created_at=None):
    with store.transaction() as cur:
        cur.execute(
            "INSERT INTO jobs (id, dispatch_id, job_type, status, "
            "max_attempts, recovery_mode, created_at, updated_at) "
            "VALUES (?,?,?,?,?,?,?,?)",
            (job_id, dispatch_id, job_type, "QUEUED", max_attempts, "restart",
             created_at or now_iso(), now_iso()))
    return job_id


def _insert_dispatch(store, dispatch_id="disp-1", status="RUNNING"):
    with store.transaction() as cur:
        cur.execute(
            "INSERT OR IGNORE INTO cases (id, root_id, owner_user_id, status, "
            "created_at, updated_at) VALUES (?,?,?,?,?,?)",
            ("case-1", "case-1", "owner-user", "ACTIVE", now_iso(), now_iso()))
        cur.execute(
            "INSERT INTO dispatches (id, case_id, source_turn_id, "
            "target_user_id, input_ref, status, created_at, updated_at) "
            "VALUES (?,?,?,?,?,?,?,?)",
            (dispatch_id, "case-1", "src", "target-user", "{}",
             status, now_iso(), now_iso()))


def _expire_lease(store, job_id, seconds=10):
    """Push the lease expiry into the past using the DB clock."""
    with store.transaction() as cur:
        cur.execute(
            "UPDATE jobs SET lease_expires_at="
            "strftime('%Y-%m-%dT%H:%M:%SZ','now', ?) WHERE id=?",
            ("-%d seconds" % seconds, job_id))


class QueueTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = Store(str(Path(self.tmp.name) / "queue.db"))
        self.addCleanup(self.store._conn.close)

    def _job_row(self, job_id="job-1"):
        return self.store.scalar(
            "SELECT status, lease_epoch, attempts, lease_owner, "
            "lease_expires_at, hard_deadline FROM jobs WHERE id=?", (job_id,))

    def test_claim_bumps_epoch_and_attempts_and_sets_lease(self):
        _insert_job(self.store)
        job = queue.claim_job(self.store, "w1", "turn", 30)
        self.assertIsNotNone(job)
        self.assertEqual(("RUNNING", 1, 1, "w1"),
                         self._job_row()[:4])
        self.assertTrue(job.lease_expires_at)
        self.assertTrue(job.hard_deadline)
        self.assertEqual(job.lease_epoch,
                         self._job_row()[1])
        self.assertIsNone(queue.claim_job(self.store, "w2", "turn", 30))

    def test_claim_respects_kinds_and_orders_by_created_at(self):
        _insert_job(self.store, job_id="job-late", created_at="2099-01-01T00:00:00Z")
        _insert_job(self.store, job_id="job-early", created_at="2020-01-01T00:00:00Z")
        _insert_job(self.store, job_id="job-media", job_type="media")
        job = queue.claim_job(self.store, "w1", ["turn"], 30)
        self.assertEqual("job-early", job.id)
        self.assertEqual("job-media",
                         queue.claim_job(self.store, "w1", "media", 30).id)
        self.assertIsNone(queue.claim_job(self.store, "w1", "rss", 30))

    def test_hard_deadline_set_only_on_first_claim(self):
        _insert_job(self.store)
        first = queue.claim_job(self.store, "w1", "turn", 30)
        _expire_lease(self.store, first.id)
        self.assertEqual(1, queue.reclaim_expired(self.store))
        second = queue.claim_job(self.store, "w2", "turn", 30)
        self.assertEqual(2, second.lease_epoch)
        self.assertEqual(first.hard_deadline, second.hard_deadline)

    def test_fence_conflict_discards_old_epoch_result(self):
        _insert_job(self.store)
        stale = queue.claim_job(self.store, "worker-a", "turn", 30)
        # The lease expires and another worker takes over: epoch 2.
        _expire_lease(self.store, stale.id)
        self.assertEqual(1, queue.reclaim_expired(self.store))
        current = queue.claim_job(self.store, "worker-b", "turn", 30)
        self.assertEqual(2, current.lease_epoch)

        self.assertFalse(
            queue.complete_job(self.store, stale.id, stale.lease_epoch,
                               json.dumps({"text": "stale"})))
        # The stale result was dropped and audited, the job still belongs to b.
        self.assertEqual(
            "discarded_result",
            self.store.scalar(
                "SELECT kind FROM events WHERE kind='discarded_result'")[0])
        payload = json.loads(self.store.scalar(
            "SELECT payload FROM events WHERE kind='discarded_result'")[0])
        self.assertEqual(1, payload["lease_epoch"])
        self.assertEqual(2, payload["current_lease_epoch"])
        self.assertEqual(("RUNNING", 2), self._job_row()[:2])

        self.assertTrue(
            queue.complete_job(self.store, current.id, current.lease_epoch,
                               json.dumps({"text": "current"})))
        self.assertEqual(("SUCCEEDED", 2), self._job_row()[:2])
        self.assertIn("current",
                      self.store.scalar("SELECT result FROM jobs WHERE id=?",
                                        (current.id,))[0])

    def test_fail_job_reports_discarded_when_fence_is_lost(self):
        _insert_job(self.store)
        stale = queue.claim_job(self.store, "worker-a", "turn", 30)
        _expire_lease(self.store, stale.id)
        self.assertEqual(1, queue.reclaim_expired(self.store))
        current = queue.claim_job(self.store, "worker-b", "turn", 30)
        self.assertEqual(
            "discarded",
            queue.fail_job(self.store, stale.id, stale.lease_epoch,
                           "late error", retryable=True))
        payload = json.loads(self.store.scalar(
            "SELECT payload FROM events WHERE kind='discarded_result'")[0])
        self.assertEqual({
            "job_id": stale.id,
            "lease_epoch": stale.lease_epoch,
            "current_status": "RUNNING",
            "current_lease_epoch": current.lease_epoch,
            "phase": "fail",
        }, payload)
        self.assertEqual(("RUNNING", 2), self._job_row()[:2])

        self.assertEqual(
            "requeued",
            queue.fail_job(self.store, current.id, current.lease_epoch,
                           "lane down", retryable=True))
        # Two claims happened, so two attempts are used up.
        self.assertEqual(("QUEUED", 2, 2, None, None),
                         self._job_row()[:5])
        # attempts survive a requeue: the next claim is attempt 3.
        second = queue.claim_job(self.store, "worker-c", "turn", 30)
        self.assertEqual((3, 3), (second.attempts, second.lease_epoch))

    def test_fail_job_not_retryable_marks_failed(self):
        _insert_job(self.store)
        job = queue.claim_job(self.store, "w1", "turn", 30)
        self.assertEqual(
            "FAILED",
            queue.fail_job(self.store, job.id, job.lease_epoch,
                           "bad input", retryable=False))
        self.assertEqual("FAILED", self._job_row()[0])
        self.assertIsNone(queue.claim_job(self.store, "w1", "turn", 30))

    def test_fail_job_dead_when_attempts_exhausted(self):
        _insert_job(self.store, max_attempts=1)
        job = queue.claim_job(self.store, "w1", "turn", 30)
        self.assertEqual(
            "DEAD",
            queue.fail_job(self.store, job.id, job.lease_epoch,
                           "poison", retryable=True))
        self.assertEqual("DEAD", self._job_row()[0])
        self.assertIsNone(queue.claim_job(self.store, "w1", "turn", 30))
        kinds = [row[0] for row in self.store.fetchall(
            "SELECT kind FROM events WHERE kind='job_dead'")]
        self.assertEqual(["job_dead"], kinds)

    def test_claim_kill_settles_the_owning_dispatch(self):
        # Regression (live 2026-12-07): a job killed at claim time left
        # its dispatch QUEUED forever -- no live job, no case movement,
        # the room showing "queued" while every worker idled.
        _insert_dispatch(self.store, dispatch_id="disp-1", status="QUEUED")
        _insert_job(self.store, dispatch_id="disp-1", max_attempts=1)
        job = queue.claim_job(self.store, "w1", "turn", 30)
        _expire_lease(self.store, job.id)
        self.assertEqual(1, queue.reclaim_expired(self.store))
        self.assertIsNone(queue.claim_job(self.store, "w1", "turn", 30))
        status = self.store.scalar(
            "SELECT status FROM dispatches WHERE id='disp-1'")[0]
        self.assertEqual("DEAD", status)

    def test_reconcile_orphaned_dispatches(self):
        _insert_dispatch(self.store, dispatch_id="disp-orphan",
                         status="QUEUED")
        _insert_job(self.store, job_id="job-orphan",
                    dispatch_id="disp-orphan")
        with self.store.transaction() as cur:
            cur.execute("UPDATE jobs SET status='DEAD' WHERE id='job-orphan'")
        # A live dispatch with a live job is untouched.
        _insert_dispatch(self.store, dispatch_id="disp-live", status="QUEUED")
        _insert_job(self.store, job_id="job-live", dispatch_id="disp-live")
        self.assertEqual(1, queue.reconcile_orphaned_dispatches(self.store))
        self.assertEqual("DEAD", self.store.scalar(
            "SELECT status FROM dispatches WHERE id='disp-orphan'")[0])
        self.assertEqual("QUEUED", self.store.scalar(
            "SELECT status FROM dispatches WHERE id='disp-live'")[0])
        # Idempotent.
        self.assertEqual(0, queue.reconcile_orphaned_dispatches(self.store))

    def test_claim_marks_dead_beyond_max_attempts(self):
        _insert_job(self.store, max_attempts=2)
        for _ in range(2):
            job = queue.claim_job(self.store, "w1", "turn", 30)
            _expire_lease(self.store, job.id)
            self.assertEqual(1, queue.reclaim_expired(self.store))
        # attempts == 2 == max_attempts: the next claim must not run it again.
        self.assertIsNone(queue.claim_job(self.store, "w1", "turn", 30))
        self.assertEqual("DEAD", self._job_row()[0])
        payload = json.loads(self.store.scalar(
            "SELECT payload FROM events WHERE kind='job_dead'")[0])
        self.assertEqual("max_attempts", payload["reason"])

    def test_reclaim_only_touches_expired_leases(self):
        _insert_job(self.store)
        job = queue.claim_job(self.store, "w1", "turn", 300)
        self.assertEqual(0, queue.reclaim_expired(self.store))
        self.assertEqual("RUNNING", self._job_row()[0])
        _expire_lease(self.store, job.id)
        self.assertEqual(1, queue.reclaim_expired(self.store))
        self.assertEqual(("QUEUED", 1, 1, None, None),
                         self._job_row()[:5])
        self.assertEqual(0, queue.reclaim_expired(self.store))

    def test_reclaim_requeues_the_owning_dispatch(self):
        _insert_dispatch(self.store, status="RUNNING")
        _insert_job(self.store, dispatch_id="disp-1")
        job = queue.claim_job(self.store, "w1", "turn", 30)
        _expire_lease(self.store, job.id)
        self.assertEqual(1, queue.reclaim_expired(self.store))
        self.assertEqual(
            "QUEUED",
            self.store.scalar(
                "SELECT status FROM dispatches WHERE id='disp-1'")[0])

    def test_heartbeat_extends_and_is_capped_by_hard_deadline(self):
        _insert_job(self.store)
        job = queue.claim_job(self.store, "w1", "turn", 30)
        with self.store.transaction() as cur:
            cur.execute(
                "UPDATE jobs SET hard_deadline="
                "strftime('%Y-%m-%dT%H:%M:%SZ','now','+2 seconds') WHERE id=?",
                (job.id,))
        self.assertTrue(queue.renew_lease(self.store, job.id, job.lease_epoch, 3600))
        row = self._job_row()
        self.assertEqual(row[5], row[4])  # capped at hard_deadline, not +3600

    def test_heartbeat_requires_the_current_fence(self):
        _insert_job(self.store)
        job = queue.claim_job(self.store, "w1", "turn", 30)
        self.assertFalse(queue.renew_lease(self.store, job.id, job.lease_epoch - 1, 60))
        self.assertTrue(queue.renew_lease(self.store, job.id, job.lease_epoch, 60))
        with self.store.transaction() as cur:
            cur.execute("UPDATE jobs SET status='QUEUED' WHERE id=?", (job.id,))
        self.assertFalse(queue.renew_lease(self.store, job.id, job.lease_epoch, 60))

    def test_fail_job_unknown_id_raises(self):
        with self.assertRaises(KeyError):
            queue.fail_job(self.store, "ghost", 1, "error", retryable=True)


if __name__ == "__main__":
    unittest.main()


class PriorityClaimTest(unittest.TestCase):
    """2026-12-07 user instruction: a dispatch that springs directly
    from a human post (source_turn_id == the case's root post)
    claims before older orchestration-derived work; FIFO inside a
    class; dispatch-less jobs stay normal class."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = Store(str(Path(self.tmp.name) / "queue.db"))
        self.addCleanup(self.store._conn.close)

    def _case(self, case_id, root_id):
        with self.store.transaction() as cur:
            cur.execute(
                "INSERT INTO cases (id, root_id, owner_user_id, status, "
                "created_at, updated_at) VALUES (?,?,?,?,?,?)",
                (case_id, root_id, "owner", "ACTIVE",
                 now_iso(), now_iso()))

    def _dispatch_job(self, dispatch_id, job_id, case_id, source_turn_id,
                      created_at):
        with self.store.transaction() as cur:
            cur.execute(
                "INSERT INTO dispatches (id, case_id, source_turn_id, "
                "target_user_id, input_ref, status, created_at, "
                "updated_at) VALUES (?,?,?,?,?,?,?,?)",
                (dispatch_id, case_id, source_turn_id, "target", "{}",
                 "QUEUED", created_at, created_at))
            cur.execute(
                "INSERT INTO jobs (id, dispatch_id, job_type, status, "
                "max_attempts, recovery_mode, created_at, updated_at) "
                "VALUES (?,?,?,?,?,?,?,?)",
                (job_id, dispatch_id, "turn", "QUEUED", 3, "restart",
                 created_at, created_at))

    def test_direct_human_dispatch_claims_before_older_work(self):
        self._case("case-1", "post-root-1")
        # Older fan-out work dispatch (source is a parent turn).
        self._dispatch_job("disp-work", "job-work", "case-1",
                           "parent-turn-id", "2026-01-01T00:00:00Z")
        # Younger direct dispatch from the human's root post.
        self._dispatch_job("disp-direct", "job-direct", "case-1",
                           "post-root-1", "2026-06-01T00:00:00Z")
        first = queue.claim_job(self.store, "w1", "turn", 30)
        self.assertEqual("job-direct", first.id)
        second = queue.claim_job(self.store, "w1", "turn", 30)
        self.assertEqual("job-work", second.id)

    def test_fifo_inside_the_direct_class(self):
        self._case("case-1", "post-root-1")
        self._case("case-2", "post-root-2")
        self._dispatch_job("disp-b", "job-b", "case-2", "post-root-2",
                           "2026-06-01T00:00:00Z")
        self._dispatch_job("disp-a", "job-a", "case-1", "post-root-1",
                           "2026-01-01T00:00:00Z")
        self.assertEqual(
            "job-a", queue.claim_job(self.store, "w1", "turn", 30).id)
        self.assertEqual(
            "job-b", queue.claim_job(self.store, "w1", "turn", 30).id)
