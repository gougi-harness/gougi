# SPDX-License-Identifier: Apache-2.0
"""Job queue: atomic claims, leases, fencing, heartbeat, reclaim.

Step 3 rewrite (contract-compatible with harness.queue):
- Preserves Job dataclass, DB-clock expiry arithmetic, lease_epoch fencing,
  human-post claim priority, exclude_case_ids consult-hold filtering,
  hard_deadline on first claim, and attempt/officer-ledger refund on
  reclaim_expired() / requeue_for_restart().
- Fixes:
  1. lease_current() uses read-only store.scalar() instead of opening a
     BEGIN IMMEDIATE write transaction on every side-effect guard check.
  2. claim_job() loops past exhausted-attempt DEAD jobs inside the same
     transaction so a valid queued job behind a dead one is claimed
     immediately without wasting a runner tick.
  3. Unifies duplicate interrupted-job requeue + officer_ledger refund logic
     between reclaim_expired() and requeue_for_restart() via
     _requeue_interrupted_job().
- Zero additional resident memory; SPEC-INVENTORY #3 (lease fencing) and
  #11 (safe restart refund) preserved.
"""
import json
from dataclasses import dataclass

from . import engine

_DB_NOW = "strftime('%Y-%m-%dT%H:%M:%SZ','now')"

# Absolute per-job-type deadlines in seconds, applied on a job's first claim.
HARD_DEADLINE_SECS = {"turn": 7200}
DEFAULT_HARD_DEADLINE_SECS = 900

_JOB_COLUMNS = (
    "id, dispatch_id, job_type, status, lease_epoch, lease_owner, "
    "lease_expires_at, attempts, max_attempts, recovery_mode, "
    "hard_deadline, result, created_at, updated_at"
)
_QUALIFIED_JOB_COLUMNS = ", ".join(
    "j." + col.strip() for col in _JOB_COLUMNS.split(",")
)


@dataclass(frozen=True)
class Job:
    id: str
    dispatch_id: str
    job_type: str
    status: str
    lease_epoch: int
    lease_owner: str
    lease_expires_at: str
    attempts: int
    max_attempts: int
    recovery_mode: str
    hard_deadline: str
    result: str
    created_at: str
    updated_at: str


def _job(row):
    return Job(*row)


def _hard_deadline_secs(job_type):
    return int(HARD_DEADLINE_SECS.get(job_type, DEFAULT_HARD_DEADLINE_SECS))


def _seconds_modifier(secs):
    return "+%d seconds" % int(secs)


def _record_discarded_result(cur, job_id, lease_epoch, phase, current=None):
    payload = {"job_id": job_id, "lease_epoch": int(lease_epoch)}
    if current is not None:
        payload["current_status"], payload["current_lease_epoch"] = current
    payload["phase"] = phase
    engine.record_event(cur, "discarded_result", payload)


def _update_running_job(cur, job_id, lease_epoch, set_clause, values):
    cursor = cur.execute(
        "UPDATE jobs SET %s, lease_owner=NULL, lease_expires_at=NULL, "
        "updated_at=%s WHERE id=? AND lease_epoch=? AND status='RUNNING'"
        % (set_clause, _DB_NOW),
        (*values, job_id, int(lease_epoch)),
    )
    return cursor.rowcount == 1


def _requeue_interrupted_job(cur, job_id, dispatch_id, case_id, input_ref,
                             event_kind, event_payload):
    """Requeue a RUNNING job whose runner died or restarted, refunding its attempt."""
    from . import hooks

    cur.execute(
        "UPDATE jobs SET status='QUEUED', "
        "attempts=MAX(attempts-1, 0), quota_defers=0, "
        "lease_epoch=lease_epoch+1, lease_owner=NULL, "
        "lease_expires_at=NULL, hard_deadline=NULL, "
        "updated_at=" + _DB_NOW + " WHERE id=?",
        (job_id,),
    )
    if dispatch_id:
        cur.execute(
            "UPDATE dispatches SET status='QUEUED', updated_at="
            + _DB_NOW + " WHERE id=? AND status IN ('LEASED','RUNNING')",
            (dispatch_id,),
        )
    try:
        snap = json.loads(input_ref or "{}")
    except (TypeError, ValueError):
        snap = {}
    valve = snap.get("officer_valve") if isinstance(snap, dict) else None
    if valve in ("draft", "finalize") and case_id:
        ledger = hooks.get("budget_ledger")
        if ledger is not None and hasattr(ledger, "refund_cur"):
            ledger.refund_cur(cur, case_id, valve + "_gen")
    engine.record_event(cur, event_kind, event_payload)


def claim_job(store, worker_id, kinds, lease_secs, exclude_case_ids=None,
              exclude_lanes=None):
    """Claim the next queued job of the given kinds, atomically.

    Human-originated dispatches (source_turn_id == cases.root_id) claim
    before orchestration-derived work; within each class, oldest first.
    Jobs whose next attempt would exceed max_attempts are marked DEAD
    (along with their dispatch) and skipped so valid queued jobs behind
    them are claimed in the same transaction.
    """
    if isinstance(kinds, str):
        kinds = [kinds]
    job_types = [str(kind) for kind in kinds] or [""]
    placeholders = ",".join("?" * len(job_types))
    excluded = [str(case_id) for case_id in (exclude_case_ids or ())]
    exclusion_sql = ""
    params = list(job_types)
    if excluded:
        exclusion_sql = (
            " AND (d.case_id IS NULL OR d.case_id NOT IN (%s))"
            % ",".join("?" * len(excluded))
        )
        params.extend(excluded)
    # Audit #17: never claim a turn job whose lane is cooling down; the
    # head-of-line job would 429, burn quota defers and starve other
    # lanes. Lane lives in the dispatch snapshot (default "mock", as in
    # control.next_queued_turns).
    cooling = [str(lane) for lane in (exclude_lanes or ())]
    if cooling:
        exclusion_sql += (
            " AND NOT (j.job_type='turn' AND COALESCE("
            "CASE WHEN d.input_ref IS NOT NULL AND json_valid(d.input_ref) "
            "THEN json_extract(d.input_ref, '$.lane') END, 'mock') "
            "IN (%s))" % ",".join("?" * len(cooling))
        )
        params.extend(cooling)

    select_sql = (
        "SELECT %s FROM jobs j "
        "LEFT JOIN dispatches d ON d.id = j.dispatch_id "
        "LEFT JOIN cases c ON c.id = d.case_id "
        "WHERE j.status='QUEUED' AND j.job_type IN (%s) %s "
        "ORDER BY (CASE WHEN c.root_id IS NOT NULL "
        "AND d.source_turn_id = c.root_id THEN 0 ELSE 1 END), "
        "j.created_at, j.id LIMIT 1"
        % (_QUALIFIED_JOB_COLUMNS, placeholders, exclusion_sql)
    )

    with store.transaction() as cur:
        while True:
            row = cur.execute(select_sql, params).fetchone()
            if row is None:
                return None
            job = _job(row)
            if job.attempts + 1 > job.max_attempts:
                engine.record_event(cur, "job_dead", {
                    "job_id": job.id,
                    "job_type": job.job_type,
                    "reason": "max_attempts",
                    "attempts": job.attempts,
                    "max_attempts": job.max_attempts,
                })
                cur.execute(
                    "UPDATE jobs SET status='DEAD', lease_owner=NULL, "
                    "lease_expires_at=NULL, updated_at=" + _DB_NOW
                    + " WHERE id=?",
                    (job.id,),
                )
                if job.dispatch_id:
                    updated = cur.execute(
                        "UPDATE dispatches SET status='DEAD', updated_at="
                        + _DB_NOW + " WHERE id=? AND status IN "
                        "('QUEUED','LEASED','RUNNING')",
                        (job.dispatch_id,),
                    )
                    if updated.rowcount:
                        engine.record_event(cur, "dispatch_dead", {
                            "dispatch_id": job.dispatch_id,
                            "job_id": job.id,
                            "reason": "job_dead_max_attempts",
                        })
                continue

            cur.execute(
                "UPDATE jobs SET status='RUNNING', lease_epoch=lease_epoch+1, "
                "attempts=attempts+1, lease_owner=?, "
                "lease_expires_at=strftime('%Y-%m-%dT%H:%M:%SZ','now', ?), "
                "hard_deadline=CASE WHEN lease_epoch=0 THEN "
                "strftime('%Y-%m-%dT%H:%M:%SZ','now', ?) ELSE hard_deadline END, "
                "updated_at=" + _DB_NOW + " WHERE id=?",
                (
                    worker_id,
                    _seconds_modifier(lease_secs),
                    _seconds_modifier(_hard_deadline_secs(job.job_type)),
                    job.id,
                ),
            )
            return _job(cur.execute(
                "SELECT %s FROM jobs WHERE id=?" % _JOB_COLUMNS,
                (job.id,),
            ).fetchone())


def lease_current(store, job_id, lease_epoch):
    """True while this worker still owns the fence (read-only; no write lock)."""
    row = store.scalar(
        "SELECT 1 FROM jobs WHERE id=? AND lease_epoch=? "
        "AND status='RUNNING'",
        (job_id, int(lease_epoch)),
    )
    return row is not None


def complete_job(store, job_id, lease_epoch, result):
    """Finish a RUNNING job behind the fence."""
    if result is not None and not isinstance(result, str):
        result = json.dumps(result, ensure_ascii=False)
    with store.transaction() as cur:
        if not _update_running_job(
            cur, job_id, lease_epoch, "status='SUCCEEDED', result=?",
            (result,),
        ):
            current = cur.execute(
                "SELECT status, lease_epoch FROM jobs WHERE id=?",
                (job_id,),
            ).fetchone()
            current_state = (
                current[0] if current else None,
                current[1] if current else None,
            )
            _record_discarded_result(
                cur, job_id, lease_epoch, "complete", current_state
            )
            return False
        return True


def fail_job(store, job_id, lease_epoch, error, retryable):
    """Fail a RUNNING job behind the fence."""
    with store.transaction() as cur:
        row = cur.execute(
            "SELECT status, lease_epoch, attempts, max_attempts FROM jobs "
            "WHERE id=?",
            (job_id,),
        ).fetchone()
        if row is None:
            raise KeyError(job_id)
        status, current_epoch, attempts, max_attempts = row
        if status != "RUNNING" or int(current_epoch) != int(lease_epoch):
            _record_discarded_result(
                cur, job_id, lease_epoch, "fail", (status, current_epoch)
            )
            return "discarded"
        if not retryable:
            new_status, outcome = "FAILED", "FAILED"
        elif attempts >= max_attempts:
            new_status, outcome = "DEAD", "DEAD"
        else:
            new_status, outcome = "QUEUED", "requeued"
        if not _update_running_job(
            cur, job_id, lease_epoch, "status=?", (new_status,)
        ):
            _record_discarded_result(cur, job_id, lease_epoch, "fail")
            return "discarded"
        if outcome == "requeued":
            cur.execute(
                "UPDATE jobs SET quota_defers=0 WHERE id=?", (job_id,)
            )
        engine.record_event(
            cur,
            "job_dead" if new_status == "DEAD" else "job_failed",
            {
                "job_id": job_id,
                "lease_epoch": int(lease_epoch),
                "error": str(error)[:500],
                "retryable": bool(retryable),
                "outcome": outcome,
            },
        )
        return outcome


def renew_lease(store, job_id, lease_epoch, lease_secs):
    """Heartbeat: extend a RUNNING lease, never past the hard_deadline."""
    modifier = _seconds_modifier(lease_secs)
    with store.transaction() as cur:
        cursor = cur.execute(
            "UPDATE jobs SET lease_expires_at=CASE "
            "WHEN hard_deadline IS NULL THEN strftime('%Y-%m-%dT%H:%M:%SZ','now', ?) "
            "WHEN strftime('%Y-%m-%dT%H:%M:%SZ','now', ?) < hard_deadline "
            "THEN strftime('%Y-%m-%dT%H:%M:%SZ','now', ?) "
            "ELSE hard_deadline END, updated_at=" + _DB_NOW + " "
            "WHERE id=? AND lease_epoch=? AND status='RUNNING'",
            (modifier, modifier, modifier, job_id, int(lease_epoch)),
        )
        return cursor.rowcount == 1


def reconcile_orphaned_dispatches(store):
    """Settle dispatches whose jobs are all terminal with a DEAD one."""
    with store.transaction() as cur:
        rows = cur.execute(
            "SELECT d.id FROM dispatches d "
            "WHERE d.status IN ('QUEUED','LEASED','RUNNING') "
            "AND EXISTS (SELECT 1 FROM jobs j WHERE j.dispatch_id=d.id) "
            "AND NOT EXISTS (SELECT 1 FROM jobs j WHERE j.dispatch_id=d.id "
            "AND j.status IN ('QUEUED','RUNNING','LEASED')) "
            "AND EXISTS (SELECT 1 FROM jobs j WHERE j.dispatch_id=d.id "
            "AND j.status='DEAD')"
        ).fetchall()
        for (dispatch_id,) in rows:
            cur.execute(
                "UPDATE dispatches SET status='DEAD', updated_at="
                + _DB_NOW + " WHERE id=?",
                (dispatch_id,),
            )
            engine.record_event(cur, "dispatch_dead", {
                "dispatch_id": dispatch_id, "reason": "orphan_reconciled",
            })
        return len(rows)


def reclaim_expired(store):
    """Requeue RUNNING jobs whose lease has expired, refunding attempts."""
    with store.transaction() as cur:
        rows = cur.execute(
            "SELECT j.id, j.dispatch_id, j.lease_epoch, d.case_id, "
            "d.input_ref FROM jobs j "
            "LEFT JOIN dispatches d ON d.id = j.dispatch_id "
            "WHERE j.status='RUNNING' AND j.lease_expires_at IS NOT NULL "
            "AND j.lease_expires_at < " + _DB_NOW
        ).fetchall()
        for job_id, dispatch_id, lease_epoch, case_id, input_ref in rows:
            _requeue_interrupted_job(
                cur, job_id, dispatch_id, case_id, input_ref,
                "lease_reclaimed",
                {
                    "job_id": job_id,
                    "dispatch_id": dispatch_id,
                    "lease_epoch": lease_epoch,
                },
            )
        return len(rows)


def requeue_for_restart(store, owner_prefix):
    """Hand this runner's RUNNING jobs back to the queue on shutdown."""
    with store.transaction() as cur:
        rows = cur.execute(
            "SELECT j.id, j.dispatch_id, d.case_id, d.input_ref "
            "FROM jobs j LEFT JOIN dispatches d ON d.id = j.dispatch_id "
            "WHERE j.status='RUNNING' AND j.lease_owner LIKE ?",
            (owner_prefix + "%",),
        ).fetchall()
        for job_id, dispatch_id, case_id, input_ref in rows:
            _requeue_interrupted_job(
                cur, job_id, dispatch_id, case_id, input_ref,
                "job_requeued_restart",
                {"job_id": job_id, "dispatch_id": dispatch_id},
            )
        return len(rows)
