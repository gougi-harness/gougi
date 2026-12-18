# SPDX-License-Identifier: Apache-2.0
"""State machine engine: dispatch and case transitions with optimistic locks,
events written in the same transaction, fence via lease_epoch.

Minimal but structurally complete per design v2 sections 1-3.
"""
import json
import uuid

from .store import now_iso


class OptimisticLockError(RuntimeError):
    """A conditional update matched no rows: the version moved underneath us."""


def ev(kind, payload):
    return (now_iso(), kind, json.dumps(payload))


def bump_metric(cur, name, by=1):
    """Increment a metric:<name> kv counter inside the caller's
    transaction (bridge impl plan 0-10). Metrics are how the
    stage gates get judged: interpretation notices, corrections,
    shadow classifications. Returns the new value."""
    key = "metric:" + name
    row = cur.execute("SELECT value FROM idempotency WHERE key=?",
                      (key,)).fetchone()
    current = 0
    if row:
        try:
            current = int(json.loads(row[0]))
        except (TypeError, ValueError):
            current = 0
    new_value = current + by
    cur.execute(
        "INSERT INTO idempotency (key, value) VALUES (?,?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (key, json.dumps(new_value)))
    return new_value


def quote_material(text):
    """Render foreign material as a quote block (bridge design
    sec.2.5): every line gains a "> " prefix, so declaration-shaped
    lines inside the material ([NEXT: ...], WEB:, [CONCLUDE]) are
    never re-parsed as declarations by the text-level extractors,
    which all skip quoted lines. Empty lines become a bare ">"."""
    lines = str(text or "").split("\n")
    return "\n".join("> " + line if line else ">" for line in lines)


def is_quoted_line(line):
    return str(line or "").lstrip().startswith(">")


def _case_row(cur, case_id):
    return cur.execute(
        "SELECT version, status, state_reason FROM cases WHERE id=?", (case_id,)).fetchone()


def set_case_status(cur, case_id, new_status, state_reason=None, version=None):
    row = _case_row(cur, case_id)
    if row is None:
        raise KeyError(case_id)
    if version is None:
        version = row[0]
    cursor = cur.execute(
        "UPDATE cases SET version=version+1, status=?, state_reason=?, updated_at=? "
        "WHERE id=? AND version=?",
        (new_status, state_reason, now_iso(), case_id, version))
    if cursor.rowcount != 1:
        # 0 rows updated means another writer already advanced the version:
        # the caller must reload and retry, never proceed on a stale read.
        raise OptimisticLockError(
            "case %s: version mismatch (expected %s, current %s)"
            % (case_id, version, row[0]))
    return new_status


def case_status_for(cur, case_id):
    row = _case_row(cur, case_id)
    if row is None:
        return None
    # ACTIVE is derived: active iff any dispatch of this case is not terminal
    n = cur.execute(
        "SELECT COUNT(*) FROM dispatches WHERE case_id=? AND status NOT IN "
        "('SUCCEEDED','FAILED','CANCELLED','DEAD')",
        (case_id,)).fetchone()[0]
    return row[1] if n == 0 else 'ACTIVE'


def record_event(cur, kind, payload):
    ts, k, data = ev(kind, payload)
    cur.execute("INSERT INTO events (id, ts, kind, payload) VALUES (?,?,?,?)",
                (uuid.uuid4().hex, ts, k, data))
