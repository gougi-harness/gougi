# SPDX-License-Identifier: Apache-2.0
"""Chain control, budgets, cancellation, cooldowns and status (design v2 §2, §7).

Step 3 rewrite (contract-compatible with harness.control):
- Preserves gated_create_dispatch (work/consult/intake/phase + consult_hold +
  ask_user_hold + case feeds), _consult_refusal, charge_turn_tokens /
  account_turn_budget, fenced request_case_cancel (with consult/promote
  propagation), lane cooldown streaks + quota_gate + defer_job_for_cooldown,
  /harness chat commands, collect_status/format_status, and blue-green safe
  reclaim_previous_generation (SPEC-INVENTORY #3).
- Fixes:
  1. handle_commands() filters unprocessed inbox posts in SQL via NOT EXISTS
     against idempotency('inbox_processed:' || mm_post_id) and joins
     inbox_post snapshots in one query (O(total_posts) -> O(new_posts)).
  2. account_turn_budget() uses idempotency('budget_accounted:' || d.id)
     NOT EXISTS filter so idle cycles do 1 indexed query and 0-token turns
     are not re-parsed forever (while still checking legacy budget_consumed
     events on upgrade to prevent double-charging).
  3. watch_stagnation() and notify_dead_jobs() push idempotency NOT EXISTS
     into SQL instead of N+1 per-row lookups.
  4. _chain() removes the redundant existence probe per hop (halves queries).
  5. quota_gate() reads (cooldown_until, cooldown_kind) in a single pass per
     lane instead of querying lane_runtime twice.
  6. _execute_command() deduplicates prefix matching via _match_prefix().
"""
import datetime
import json
import os
import random
import uuid

from . import settings, engine, transport, queue
from .store import now_iso

DEFAULT_DECLARATION = {
    "max_depth": 4,
    "max_fanout": 2,
    "max_pingpong": 2,
}

COOLDOWN_BASE_SECS = 5.0
COOLDOWN_MAX_SECS = 300.0
COOLDOWN_STREAK_MAX_SECS = 3600.0
COOLDOWN_STREAK_GRACE_SECS = 600
MAX_QUOTA_DEFERS = 4

STOP_FLAG = "runner_stop"
RECOVERY_NOTIFY_WINDOW_SECS = 60.0
COMMAND_PREFIX = "/harness"

TERMINAL_DISPATCH_STATUSES = ("SUCCEEDED", "FAILED", "CANCELLED", "DEAD")
ACTIVE_JOB_STATUSES = ("QUEUED", "RUNNING")
GATE_KINDS = ("intake", "phase", "work", "consult")

_NON_CONSULTABLE_TARGETS = settings.NON_CONSULTABLE


class CancelledCaseError(RuntimeError):
    """A write was attempted against a case that has been cancelled."""


def default_notice_channel():
    """Channel used for owner notices that have no post of their own."""
    override = os.environ.get("GOUGI_NOTICE_CHANNEL")
    if override:
        return override
    try:
        return settings.channel_ids().get("main")
    except Exception:
        return None


# ---------------------------------------------------------------- declarations

def _declaration_from_env():
    decl = {}
    for key, env in (
        ("max_depth", "GOUGI_MAX_DEPTH"),
        ("max_fanout", "GOUGI_MAX_FANOUT"),
        ("max_pingpong", "GOUGI_MAX_PINGPONG"),
    ):
        raw = os.environ.get(env)
        if raw:
            try:
                decl[key] = int(raw)
            except ValueError:
                pass
    return decl


def ensure_declaration(store, case_id, _cur=None):
    """Return the case declaration, materializing defaults on first touch.

    ``_cur`` lets gated_create_dispatch materialize the declaration inside
    its own transaction instead of opening a nested one (audit #18).
    """
    if _cur is None:
        with store.transaction() as cur:
            return ensure_declaration(store, case_id, _cur=cur)
    row = _cur.execute(
        "SELECT declaration FROM cases WHERE id=?", (case_id,)
    ).fetchone()
    if row is None:
        raise KeyError(case_id)
    if row[0]:
        return json.loads(row[0])
    declaration = dict(DEFAULT_DECLARATION)
    declaration.update(_declaration_from_env())
    _cur.execute(
        "UPDATE cases SET declaration=?, updated_at=? WHERE id=?",
        (
            json.dumps(
                declaration, ensure_ascii=False, separators=(",", ":")
            ),
            now_iso(),
            case_id,
        ),
    )
    return declaration


# -------------------------------------------------------------- chain accounting

def _resident_name(user_id):
    """Map a transport user id to the configured resident name (id otherwise)."""
    if not user_id:
        return None
    for name, candidate_id in transport.resident_users().items():
        if candidate_id == user_id:
            return name
    return str(user_id)


def _normalize_target(target_resident):
    """Accept a resident name or user id; return the canonical name."""
    try:
        return _resident_name(transport.resident_user_id(target_resident))
    except ValueError:
        return str(target_resident)


def _chain(store, dispatch_id):
    """[(dispatch_id, target_name)] from the root dispatch down to dispatch_id."""
    chain = []
    cursor = dispatch_id
    seen = set()
    while cursor and cursor not in seen:
        seen.add(cursor)
        row = store.scalar(
            "SELECT source_turn_id, target_user_id FROM dispatches WHERE id=?",
            (cursor,),
        )
        if row is None:
            break
        source_turn_id, target_user_id = row
        chain.append((cursor, _resident_name(target_user_id)))
        cursor = source_turn_id
    chain.reverse()
    return chain


def _pingpong_returns(targets):
    """Round trips: hops returning to the caller two positions back."""
    return sum(
        1 for i in range(2, len(targets)) if targets[i] == targets[i - 2]
    )


# ----------------------------------------------------------------- case writes

def _try_set_case_status(cur, case_id, status, *, state_reason, version):
    try:
        engine.set_case_status(
            cur, case_id, status, state_reason=state_reason, version=version
        )
    except engine.OptimisticLockError:
        return False
    return True


def _set_case_blocked(cur, case_id, reason):
    """BLOCKED with the previous status kept in blocked_from (design v2 §2)."""
    row = cur.execute(
        "SELECT version, status, state_reason FROM cases WHERE id=?",
        (case_id,),
    ).fetchone()
    if row is None:
        raise KeyError(case_id)
    version, status, _state_reason = row
    if status in ("CANCELLED", "DONE", "BLOCKED"):
        return False
    if not _try_set_case_status(
        cur, case_id, "BLOCKED", state_reason=reason, version=version
    ):
        return False
    cur.execute(
        "UPDATE cases SET blocked_from=? WHERE id=?", (status, case_id)
    )
    return True


def _resume_case(cur, case_id):
    """Restore a BLOCKED case to the status it was blocked from."""
    row = cur.execute(
        "SELECT version, status, blocked_from FROM cases WHERE id=?",
        (case_id,),
    ).fetchone()
    if row is None or row[1] != "BLOCKED":
        return False
    version, _status, blocked_from = row
    restored = (
        blocked_from if blocked_from in ("OPEN", "ACTIVE", "REVIEW") else "ACTIVE"
    )
    if not _try_set_case_status(
        cur, case_id, restored, state_reason=None, version=version
    ):
        return False
    cur.execute("UPDATE cases SET blocked_from=NULL WHERE id=?", (case_id,))
    engine.record_event(cur, "case_resumed", {
        "case_id": case_id, "status": restored,
    })
    return True


def _enqueue_notice(cur, *, case_id, render_key, message, channel_id=None,
                    resident="harness", root_id=None):
    """Idempotent notice row, written inside the caller's transaction."""
    record_type, record_id, revision = render_key
    key = "outbox:" + json.dumps(
        [record_type, str(record_id), revision],
        ensure_ascii=False, separators=(",", ":"),
    )
    existing = cur.execute(
        "SELECT value FROM idempotency WHERE key=?", (key,)
    ).fetchone()
    if existing:
        return existing[0]
    outbox_id = uuid.uuid4().hex
    props = {
        "render_key": [record_type, str(record_id), revision],
        "_harness_resident": resident,
    }
    if root_id:
        props["_harness_root_id"] = str(root_id)
    cur.execute(
        "INSERT INTO outbox "
        "(id,case_id,record_type,record_id,dispatch_id,channel_id,message,props,created_at) "
        "VALUES (?,?,?,?,?,?,?,?,?)",
        (
            outbox_id, case_id, record_type, str(record_id), None,
            channel_id or default_notice_channel(), message,
            json.dumps(props, ensure_ascii=False, separators=(",", ":")),
            now_iso(),
        ),
    )
    cur.execute(
        "INSERT INTO idempotency (key,value) VALUES (?,?)", (key, outbox_id)
    )
    return outbox_id


def _notify_blocked(cur, case_id, reason, detail):
    """Record a blocked case in the audit trail (no room notice)."""
    row = cur.execute(
        "SELECT root_id, owner_user_id FROM cases WHERE id=?",
        (case_id,),
    ).fetchone()
    root_id = row[0] if row and row[0] else case_id
    owner = row[1] if row else None
    engine.record_event(cur, reason, {
        "case_id": case_id,
        "root_case_id": root_id,
        "detail": detail,
        "owner": owner,
    })
    return None


def _run_in_tx(store, _cur, fn):
    if _cur is not None:
        fn(_cur)
    else:
        with store.transaction() as cur:
            fn(cur)


# -------------------------------------------------------------- dispatch gate

def _dispatch_idempotency_hit(store, source_turn_id, ordinal):
    from . import dispatch
    key = dispatch._idempotency_key(source_turn_id, ordinal)
    row = store.scalar("SELECT value FROM idempotency WHERE key=?", (key,))
    return row[0] if row else None


def _case_state_blocks(store, case_id):
    status = store.scalar("SELECT status FROM cases WHERE id=?", (case_id,))
    if status is None:
        raise KeyError(case_id)
    return status[0] in ("CANCELLED", "DONE", "BLOCKED")


def _mark_blocked(store, cur, root_id, reason, detail):
    def _do(tx_cur):
        if _set_case_blocked(tx_cur, root_id, reason):
            _notify_blocked(tx_cur, root_id, reason, detail)
    _run_in_tx(store, cur, _do)


def gated_create_dispatch(store, *, case_id, source_turn_id, ordinal,
                          target_resident, instruction, input_ref,
                          kind="work", _cur=None):
    """Create a dispatch through the chain-control gate (design v2 §7).

    Without a caller transaction, the gate checks and the dispatch
    creation run in ONE transaction (audit #18): previously the checks
    ran outside create_dispatch's transaction, so concurrent workers
    could both pass max_fanout / budget checks (TOCTOU).
    """
    if _cur is None:
        with store.transaction() as cur:
            return _gated_create_dispatch(
                store, case_id=case_id, source_turn_id=source_turn_id,
                ordinal=ordinal, target_resident=target_resident,
                instruction=instruction, input_ref=input_ref,
                kind=kind, _cur=cur,
            )
    return _gated_create_dispatch(
        store, case_id=case_id, source_turn_id=source_turn_id,
        ordinal=ordinal, target_resident=target_resident,
        instruction=instruction, input_ref=input_ref,
        kind=kind, _cur=_cur,
    )


def _gated_create_dispatch(store, *, case_id, source_turn_id, ordinal,
                           target_resident, instruction, input_ref,
                           kind="work", _cur=None):
    if kind not in GATE_KINDS:
        raise ValueError("unknown gate kind: %r" % (kind,))
    existing = _dispatch_idempotency_hit(store, source_turn_id, ordinal)
    if existing:
        return existing

    if kind in ("work", "phase"):
        from . import orchestrate
        holding = orchestrate.unreleased_children(store, case_id)
        if holding:
            marker_key = "consult_hold:%s" % case_id
            encoded_holding = json.dumps(holding)
            seen = store.scalar(
                "SELECT value FROM idempotency WHERE key=?", (marker_key,)
            )
            if (seen[0] if seen else None) != encoded_holding:
                def _note_hold(cur):
                    engine.record_event(cur, "consult_hold", {
                        "case_id": case_id, "children": holding,
                    })
                    cur.execute(
                        "INSERT INTO idempotency (key, value) "
                        "VALUES (?,?) ON CONFLICT(key) DO UPDATE "
                        "SET value=excluded.value",
                        (marker_key, encoded_holding),
                    )
                _run_in_tx(store, _cur, _note_hold)
            return None

        if orchestrate.ask_pending_for(store, case_id, target_resident):
            marker_key = "ask_hold:%s" % case_id
            if not store.scalar(
                "SELECT value FROM idempotency WHERE key=?", (marker_key,)
            ):
                def _note_ask_hold(cur):
                    engine.record_event(cur, "ask_user_hold", {
                        "case_id": case_id, "target": target_resident,
                    })
                    cur.execute(
                        "INSERT INTO idempotency (key, value) "
                        "VALUES (?,?) ON CONFLICT(key) DO UPDATE "
                        "SET value=excluded.value",
                        (marker_key, "1"),
                    )
                _run_in_tx(store, _cur, _note_ask_hold)
            return None

    if kind in ("intake", "phase"):
        if _case_state_blocks(store, case_id):
            return None
        if kind == "phase":
            root_id = _root_case_id(store, case_id)
            if root_id != case_id and _case_state_blocks(store, root_id):
                return None
    else:
        if kind == "consult":
            refusal = _consult_refusal(
                store, case_id, source_turn_id, target_resident
            )
            if refusal is not None:
                def _record(cur):
                    engine.record_event(cur, "consult_refused", {
                        "case_id": case_id,
                        "source_turn_id": source_turn_id,
                        "target": target_resident,
                        "reason": refusal,
                    })
                _run_in_tx(store, _cur, _record)
                return None
        root_id = _root_case_id(store, case_id)
        declaration = ensure_declaration(store, root_id, _cur=_cur)

        if _case_state_blocks(store, case_id):
            return None
        if root_id != case_id and _case_state_blocks(store, root_id):
            return None

        block = (
            _chain_block(
                store, root_id, source_turn_id, target_resident, declaration
            )
            or _budget_block(store, root_id)
        )
        if block is not None:
            reason, detail = block
            _mark_blocked(store, _cur, root_id, reason, detail)
            return None

    input_ref = dict(input_ref or {})
    if not input_ref.get("resident"):
        input_ref["resident"] = _normalize_target(target_resident)
    if not input_ref.get("conversation"):
        from . import orchestrate
        instruction = orchestrate.attach_case_feeds(
            store, case_id, instruction, target_resident=target_resident
        )
        if isinstance(input_ref.get("instruction"), str):
            input_ref["instruction"] = orchestrate.attach_case_feeds(
                store, case_id, input_ref["instruction"],
                target_resident=target_resident,
            )
    from . import dispatch
    created = dispatch.create_dispatch(
        store, case_id=case_id, source_turn_id=source_turn_id, ordinal=ordinal,
        target_resident=target_resident, instruction=instruction,
        input_ref=input_ref, _cur=_cur,
    )
    if created:
        try:
            from . import orchestrate as _orchestrate
            _orchestrate.consume_ask_block(
                store, case_id, target_resident, _cur=_cur
            )
        except Exception:
            pass
    return created


def _consult_refusal(store, case_id, source_turn_id, target_resident):
    """Stage-2 consultation binding (design 追補5)."""
    speaker = _speaker_of(store, source_turn_id)
    if speaker is None:
        return None
    target = _normalize_target(target_resident)
    if target is None or target in _NON_CONSULTABLE_TARGETS:
        return "target_not_consultable"
    if target == speaker:
        return "self_consult"
    from . import seats
    if target not in seats.allowed_targets(speaker):
        return "not_allowed_target"
    row = store.scalar(
        "SELECT value FROM idempotency WHERE key=?", ("plan:%s" % case_id,)
    )
    plan = None
    if row is not None:
        try:
            plan = json.loads(row[0])
        except (TypeError, ValueError):
            plan = None
    if plan:
        assignees = {a.get("seat") for a in plan.get("assignments") or []}
        if plan.get("integrator"):
            assignees.add(plan["integrator"])
        if target not in assignees:
            return "not_assignee"
    return None


def _root_case_id(store, case_id):
    row = store.scalar("SELECT root_id FROM cases WHERE id=?", (case_id,))
    if row is None:
        raise KeyError(case_id)
    return row[0] or case_id


def _speaker_of(store, dispatch_id):
    row = store.scalar(
        "SELECT target_user_id FROM dispatches WHERE id=?", (dispatch_id,)
    )
    return _resident_name(row[0]) if row else None


def _declaration_limit(declaration, name):
    return int(declaration.get(name, DEFAULT_DECLARATION[name]))


def _chain_block(store, _root_id, source_turn_id, target_resident, declaration):
    chain = _chain(store, source_turn_id)
    if not chain:
        return None
    target = _normalize_target(target_resident)
    depth = len(chain)
    max_depth = _declaration_limit(declaration, "max_depth")
    if depth > max_depth:
        return (
            "chain_limit",
            "depth %d would exceed max_depth %d" % (depth, max_depth),
        )
    fanout = store.scalar(
        "SELECT COUNT(*) FROM dispatches WHERE source_turn_id=?",
        (source_turn_id,),
    )[0]
    max_fanout = _declaration_limit(declaration, "max_fanout")
    if fanout >= max_fanout:
        return (
            "chain_limit",
            "fanout %d would exceed max_fanout %d" % (fanout + 1, max_fanout),
        )
    targets = [name for _disp, name in chain] + [target]
    returns = _pingpong_returns(targets)
    max_pingpong = _declaration_limit(declaration, "max_pingpong")
    if returns > max_pingpong:
        return (
            "chain_limit",
            "ping-pong %d would exceed max_pingpong %d (targets %s)"
            % (returns, max_pingpong, "→".join(str(t) for t in targets)),
        )
    return None


def _budget_block(store, root_id):
    row = store.scalar(
        "SELECT budget_used_tokens, budget_cap_tokens FROM cases WHERE id=?",
        (root_id,),
    )
    if row is None:
        return None
    used, cap = row
    if cap and used >= cap:
        return ("budget_exceeded", "tokens used %s of cap %s" % (used, cap))
    return None


# ----------------------------------------------------------------- budget

def charge_turn_tokens(store, dispatch_id):
    """Add a completed turn's tokens to the root case budget. Returns the total."""
    row = store.scalar(
        "SELECT case_id, result FROM dispatches WHERE id=?", (dispatch_id,)
    )
    if row is None:
        return None
    case_id, result_json = row
    tokens = 0
    if result_json:
        try:
            data = json.loads(result_json)
            tokens = (
                int(data.get("tokens_in", 0) or 0)
                + int(data.get("tokens_out", 0) or 0)
            )
        except (TypeError, ValueError, json.JSONDecodeError):
            tokens = 0
    if not tokens:
        return None
    root_id = _root_case_id(store, case_id)
    with store.transaction() as cur:
        cur.execute(
            "UPDATE cases SET budget_used_tokens=budget_used_tokens+?, "
            "updated_at=? WHERE id=?",
            (tokens, now_iso(), root_id),
        )
        engine.record_event(cur, "budget_consumed", {
            "case_id": root_id, "dispatch_id": dispatch_id, "tokens": tokens,
        })
        cur.execute(
            "INSERT INTO idempotency (key, value) VALUES (?, '1') "
            "ON CONFLICT(key) DO UPDATE SET value='1'",
            ("budget_accounted:" + dispatch_id,),
        )
    return store.scalar(
        "SELECT budget_used_tokens FROM cases WHERE id=?", (root_id,)
    )[0]


def account_turn_budget(store):
    """Charge every succeeded turn not yet accounted for (idempotent, O(new))."""
    pending = store.fetchall(
        "SELECT d.id FROM dispatches d "
        "WHERE d.status='SUCCEEDED' "
        "AND NOT EXISTS ("
        "  SELECT 1 FROM idempotency k "
        "  WHERE k.key = 'budget_accounted:' || d.id"
        ")"
    )
    if not pending:
        return 0

    # Guard against double-charging legacy rows that have budget_consumed
    # events recorded prior to the budget_accounted marker.
    charged = set()
    for (payload,) in store.fetchall(
        "SELECT payload FROM events WHERE kind='budget_consumed'"
    ):
        try:
            charged.add(json.loads(payload).get("dispatch_id"))
        except (TypeError, json.JSONDecodeError):
            continue

    total = 0
    mark_only = []
    for (dispatch_id,) in pending:
        if dispatch_id in charged:
            mark_only.append(("budget_accounted:" + dispatch_id, "1"))
            continue
        if charge_turn_tokens(store, dispatch_id) is not None:
            total += 1
        else:
            mark_only.append(("budget_accounted:" + dispatch_id, "0"))

    if mark_only:
        with store.transaction() as cur:
            cur.executemany(
                "INSERT OR IGNORE INTO idempotency (key, value) VALUES (?,?)",
                mark_only,
            )
    return total


# ----------------------------------------------------------------- cancel

def request_case_cancel(store, case_id, _visited=None):
    """Cancel a case and everything it still has in flight (fenced)."""
    cancelled = _cancel_one(store, case_id)
    _propagate_cancel(store, case_id, _visited or set())
    return cancelled


def _propagate_cancel(store, case_id, visited):
    if case_id in visited:
        return
    visited.add(case_id)
    from . import orchestrate
    for child_id in orchestrate.children_of(store, case_id, kind="consult"):
        try:
            request_case_cancel(store, child_id, _visited=visited)
        except Exception:
            pass
    link = orchestrate.parent_link(store, case_id)
    if link and link.get("kind") == "consult":
        if link.get("parent_case_id") not in visited:
            orchestrate.notify_child_ended(store, case_id, "cancelled")
    if link and link.get("kind") == "promote":
        if link.get("parent_case_id") not in visited:
            orchestrate.notify_promote_parent_cancelled(store, case_id)


def _cancel_one(store, case_id):
    term_marks = ",".join("?" * len(TERMINAL_DISPATCH_STATUSES))
    active_marks = ",".join("?" * len(ACTIVE_JOB_STATUSES))
    for _attempt in range(3):
        try:
            with store.transaction() as cur:
                row = cur.execute(
                    "SELECT version, status FROM cases WHERE id=?",
                    (case_id,),
                ).fetchone()
                if row is None:
                    raise KeyError(case_id)
                version, status = row
                if status == "CANCELLED":
                    return 0
                now = now_iso()
                engine.set_case_status(
                    cur, case_id, "CANCELLED",
                    state_reason="cancel_requested", version=version,
                )
                rows = cur.execute(
                    "SELECT id FROM dispatches WHERE case_id=? "
                    "AND status NOT IN (%s)" % term_marks,
                    (case_id,) + TERMINAL_DISPATCH_STATUSES,
                ).fetchall()
                for (dispatch_id,) in rows:
                    cur.execute(
                        "UPDATE dispatches SET status='CANCELLED', updated_at=? "
                        "WHERE id=? AND status NOT IN (%s)" % term_marks,
                        (now, dispatch_id) + TERMINAL_DISPATCH_STATUSES,
                    )
                    # lease_epoch+1 fences out any in-flight completion.
                    cur.execute(
                        "UPDATE jobs SET status='CANCELLED', "
                        "lease_epoch=lease_epoch+1, lease_owner=NULL, "
                        "lease_expires_at=NULL, updated_at=? "
                        "WHERE dispatch_id=? AND status IN (%s)" % active_marks,
                        (now, dispatch_id) + ACTIVE_JOB_STATUSES,
                    )
                    engine.record_event(cur, "dispatch_cancelled", {
                        "case_id": case_id, "dispatch_id": dispatch_id,
                    })
                pending = cur.execute(
                    "SELECT id FROM outbox WHERE case_id=? AND sent=0",
                    (case_id,),
                ).fetchall()
                cur.execute(
                    "DELETE FROM outbox WHERE case_id=? AND sent=0",
                    (case_id,),
                )
                engine.record_event(cur, "outbox_suppressed", {
                    "case_id": case_id,
                    "removed": [pending_id for (pending_id,) in pending],
                })
                _notify_blocked(
                    cur, case_id, "case_cancelled",
                    "cancelled by request; in-flight results discarded",
                )
                return len(rows)
        except engine.OptimisticLockError:
            continue
    raise RuntimeError(
        "case %s could not be cancelled (version raced)" % case_id
    )


# ------------------------------------------------------------- lane cooldowns

def apply_lane_cooldown(store, lane_name, retry_after_s=None, kind="quota"):
    """Park a lane after a 429: retry_after plus exponential backoff (jittered)."""
    row = store.scalar(
        "SELECT cooldown_streak FROM lane_runtime WHERE lane_name=? "
        "AND cooldown_until IS NOT NULL AND cooldown_until > "
        "strftime('%Y-%m-%dT%H:%M:%SZ','now', ?)",
        (lane_name, "-%d seconds" % COOLDOWN_STREAK_GRACE_SECS),
    )
    streak = (int(row[0]) + 1) if row else 1
    cap = min(
        COOLDOWN_STREAK_MAX_SECS, COOLDOWN_MAX_SECS * (2.0 ** (streak - 1))
    )
    delay = min(
        cap,
        COOLDOWN_BASE_SECS * (2.0 ** (streak - 1))
        * (1.0 + random.random() * 0.25),
    )
    if retry_after_s:
        try:
            delay = max(delay, float(retry_after_s))
        except (TypeError, ValueError):
            pass
    with store.transaction() as cur:
        cur.execute(
            "INSERT INTO lane_runtime (lane_name, cooldown_until, "
            "cooldown_streak, cooldown_kind) VALUES (?, "
            "strftime('%Y-%m-%dT%H:%M:%SZ','now', ?), ?, ?) "
            "ON CONFLICT(lane_name) DO UPDATE SET "
            "cooldown_until=excluded.cooldown_until, "
            "cooldown_streak=excluded.cooldown_streak, "
            "cooldown_kind=excluded.cooldown_kind",
            (lane_name, "+%d seconds" % int(delay), streak, kind),
        )
        engine.record_event(cur, "lane_cooldown", {
            "lane": lane_name,
            "cooldown_secs": int(delay),
            "retry_after": retry_after_s,
            "streak": streak,
            "kind": kind,
        })
    return int(delay)


def _active_lane_cooldown(store, lane_name):
    return store.scalar(
        "SELECT cooldown_until, cooldown_kind FROM lane_runtime "
        "WHERE lane_name=? AND cooldown_until IS NOT NULL "
        "AND cooldown_until > strftime('%Y-%m-%dT%H:%M:%SZ','now')",
        (lane_name,),
    )


def lane_cooldown_kind(store, lane_name):
    row = _active_lane_cooldown(store, lane_name)
    return row[1] if row else None


def note_lane_success(store, lane_name):
    with store.transaction() as cur:
        cur.execute(
            "UPDATE lane_runtime SET cooldown_streak=0 WHERE lane_name=?",
            (lane_name,),
        )


def lane_cooldown_until(store, lane_name):
    row = _active_lane_cooldown(store, lane_name)
    return row[0] if row else None


def defer_job_for_cooldown(store, job, via=None):
    """Requeue a claimed 429'd job WITHOUT counting the attempt."""
    with store.transaction() as cur:
        row = cur.execute(
            "SELECT quota_defers FROM jobs WHERE id=?", (job.id,)
        ).fetchone()
        defers = int(row[0]) if row else 0
        if defers >= MAX_QUOTA_DEFERS:
            engine.record_event(cur, "quota_starved", {
                "job_id": job.id,
                "dispatch_id": job.dispatch_id,
                "defers": defers,
                "via": via,
            })
            return "escalate"
        cursor = cur.execute(
            "UPDATE jobs SET status='QUEUED', attempts=MAX(attempts-1, 0), "
            "quota_defers=quota_defers+1, "
            "lease_owner=NULL, lease_expires_at=NULL, updated_at="
            + queue._DB_NOW
            + " WHERE id=? AND lease_epoch=? AND status='RUNNING'",
            (job.id, int(job.lease_epoch)),
        )
        if cursor.rowcount != 1:
            engine.record_event(cur, "discarded_result", {
                "job_id": job.id,
                "lease_epoch": int(job.lease_epoch),
                "phase": "cooldown_defer",
            })
            return False
        if job.dispatch_id:
            cur.execute(
                "UPDATE dispatches SET status='QUEUED', updated_at="
                + queue._DB_NOW
                + " WHERE id=? AND status IN ('LEASED','RUNNING')",
                (job.dispatch_id,),
            )
    return True


def next_queued_turns(store, limit=100):
    """(job_id, dispatch_id, case_id, lane) for queued turn jobs, oldest first."""
    rows = store.fetchall(
        "SELECT j.id, j.dispatch_id, d.case_id, d.input_ref FROM jobs j "
        "JOIN dispatches d ON d.id=j.dispatch_id "
        "WHERE j.status='QUEUED' AND j.job_type='turn' "
        "ORDER BY j.created_at, j.id LIMIT ?",
        (limit,),
    )
    result = []
    for job_id, dispatch_id, case_id, input_ref_json in rows:
        lane = "mock"
        try:
            snapshot = json.loads(input_ref_json)
            if isinstance(snapshot, dict) and snapshot.get("lane"):
                lane = str(snapshot["lane"])
        except (TypeError, json.JSONDecodeError):
            pass
        result.append((job_id, dispatch_id, case_id, lane))
    return result


def quota_gate(store):
    """Decide whether the runner may run queued turn jobs (design v2 §7)."""
    queued = next_queued_turns(store)
    if not queued:
        return "run", {}
    cooling = {}
    kinds = set()
    for lane in {row[3] for row in queued}:
        active = _active_lane_cooldown(store, lane)
        if active:
            cooling[lane] = active[0]
            kinds.add(active[1])
    runnable = [row for row in queued if row[3] not in cooling]
    if runnable:
        with store.transaction() as cur:
            for _job_id, _dispatch_id, case_id, _lane in runnable:
                row = cur.execute(
                    "SELECT status, state_reason FROM cases WHERE id=?",
                    (case_id,),
                ).fetchone()
                if row and row[0] == "BLOCKED" and row[1] in (
                    "quota_exhausted", "lane_unavailable", "credits_exhausted",
                ):
                    _resume_case(cur, case_id)
        return "run", cooling

    parked_desc = ", ".join(
        "%s until %s" % (lane, until) for lane, until in sorted(cooling.items())
    )
    if kinds == {"unavailable"}:
        reason = "lane_unavailable"
        detail = "provider app unavailable; lanes parked: %s" % parked_desc
    elif kinds == {"credits"}:
        reason = "credits_exhausted"
        detail = "lane credits exhausted; lanes parked: %s" % parked_desc
    else:
        reason = "quota_exhausted"
        detail = "all lanes cooling down: %s" % parked_desc

    with store.transaction() as cur:
        for _job_id, _dispatch_id, case_id, _lane in queued:
            row = cur.execute(
                "SELECT status, state_reason FROM cases WHERE id=?",
                (case_id,),
            ).fetchone()
            if row and row[0] in ("CANCELLED", "BLOCKED"):
                continue
            root_id = _root_case_id_of_cur(cur, case_id)
            if _set_case_blocked(cur, root_id, reason):
                _notify_blocked(cur, root_id, reason, detail)
    return "cooldown", cooling


def _root_case_id_of_cur(cur, case_id):
    row = cur.execute(
        "SELECT root_id FROM cases WHERE id=?", (case_id,)
    ).fetchone()
    return (row[0] or case_id) if row else case_id


# ------------------------------------------------------------------ commands

def _strip_leading_mentions(text):
    text = text.strip()
    while text.startswith("@"):
        _mention, _separator, text = text.partition(" ")
        text = text.strip()
    return text


def is_command(message):
    """True for '/harness ...' posts, tolerating a leading mention."""
    text = _strip_leading_mentions(str(message or ""))
    return text.startswith(COMMAND_PREFIX)


def _command_user_ids():
    """User ids allowed to run control commands.

    Source: GOUGI_COMMAND_USER_IDS (comma/space separated). Bot
    accounts are never commanders. Empty means no allowlist is
    configured; handle_commands then keeps the legacy behaviour
    rather than locking the operator out of a misconfigured install.
    """
    import re as _re
    raw = os.environ.get("GOUGI_COMMAND_USER_IDS") or ""
    ids = {part for part in _re.split(r"[\s,;]+", raw.strip()) if part}
    try:
        ids -= set(transport.all_bot_user_ids())
    except Exception:
        pass
    return ids


def handle_commands(store):
    """Process unprocessed inbox posts that are /harness commands."""
    rows = store.fetchall(
        "SELECT i.mm_post_id, i.channel_id, p.value "
        "FROM inbox i "
        "JOIN idempotency p ON p.key = 'inbox_post:' || i.mm_post_id "
        "WHERE NOT EXISTS ("
        "  SELECT 1 FROM idempotency k "
        "  WHERE k.key = 'inbox_processed:' || i.mm_post_id"
        ") "
        "ORDER BY CAST(i.cursor AS INTEGER), i.mm_post_id"
    )
    if not rows:
        return []

    handled = []
    allowed_user_ids = None  # resolved lazily on the first command post
    cancel_requests = []
    decision_actions = []
    node_actions = []
    release_requests = []
    reopen_requests = []

    for post_id, channel_id, raw_post in rows:
        try:
            post = json.loads(raw_post)
        except (TypeError, ValueError):
            continue
        if not is_command(post.get("message")):
            continue
        if allowed_user_ids is None:
            allowed_user_ids = _command_user_ids()
        marker = "inbox_processed:" + post_id
        with store.transaction() as cur:
            if cur.execute(
                "SELECT 1 FROM idempotency WHERE key=?", (marker,)
            ).fetchone():
                continue
            if allowed_user_ids and \
                    str(post.get("user_id") or "") not in allowed_user_ids:
                verb, detail, action = (
                    "unauthorized",
                    "command ignored: poster is not a harness operator",
                    None,
                )
            else:
                verb, detail, action = _execute_command(
                    cur, message=post.get("message")
                )
            if verb == "status":
                detail = format_status(collect_status(store))
            _enqueue_notice(
                cur, case_id=None,
                render_key=("command", post_id, 1),
                message="[harness] %s%s" % (
                    verb, ("\n" + detail) if detail else ""
                ),
                channel_id=channel_id,
            )
            cur.execute(
                "INSERT INTO idempotency (key,value) VALUES (?,?)",
                (marker, "command:" + verb),
            )
        handled.append((verb, post_id, detail))
        if not action:
            continue
        act_kind = action[0]
        if act_kind == "cancel_case":
            cancel_requests.append(action[1])
        elif act_kind in (
            "decision_retry", "decision_accept", "officer_dispatch"
        ):
            decision_actions.append(action)
        elif act_kind in ("node_resume", "node_skip"):
            node_actions.append(action)
        elif act_kind == "release_children":
            release_requests.append(action[1])
        elif act_kind == "reopen_conversation":
            reopen_requests.append(action[1])

    for kind, dispatch_id in decision_actions:
        from . import decisions
        if kind == "officer_dispatch":
            case_id, officer_kind = dispatch_id
            decisions.officer_dispatch(store, case_id, officer_kind)
        elif kind == "decision_retry":
            decisions.retry_dispatch(store, dispatch_id)
        else:
            decisions.accept_dispatch(store, dispatch_id)
    for kind, case_id, node_id in node_actions:
        from . import dataflow
        if kind == "node_resume":
            dataflow.resume_node(store, case_id, node_id)
        else:
            dataflow.skip_node(store, case_id, node_id)
    for case_id in cancel_requests:
        try:
            request_case_cancel(store, case_id)
        except KeyError:
            pass
    for case_id in release_requests:
        from . import orchestrate
        orchestrate.release_all_children(store, case_id)
    for case_id in reopen_requests:
        from . import orchestrate
        orchestrate.reopen_conversation(store, case_id)
    return handled


def _match_prefix(cur, table, target, label):
    if not target:
        return None, "%s id required" % label
    # Escape LIKE wildcards so %/_/\ in the target match literally
    # instead of widening the prefix search (audit #8).
    escaped = (
        target.replace("\\", "\\\\").replace("%", "\\%")
        .replace("_", "\\_")
    )
    matches = cur.execute(
        "SELECT id, status FROM %s WHERE id LIKE ? ESCAPE '\\' "
        "ORDER BY id" % table,
        (escaped + "%",),
    ).fetchall()
    if len(matches) == 1:
        return matches[0], None
    if not matches:
        return None, "no %s matches %r" % (label, target)
    return None, "ambiguous prefix %r: %s" % (
        target, ", ".join(m[0] for m in matches[:5])
    )


def _execute_command(cur, message):
    """Run one command inside the caller's transaction."""
    text = _strip_leading_mentions(str(message))
    parts = text.split()
    verb = parts[1].lower() if len(parts) > 1 else "help"

    if verb == "stop":
        set_stop_switch(cur, True)
        return "stop", "runner stops after the current cycle", None
    if verb == "start":
        set_stop_switch(cur, False)
        return "start", "stop switch cleared", None
    if verb == "status":
        return "status", "", None

    target = parts[2] if len(parts) > 2 else ""

    if verb == "cancel":
        matched, err = _match_prefix(cur, "cases", target, "case")
        if err:
            return "cancel", err, None
        return (
            "cancel",
            "requested: %s (%s)" % (matched[0], matched[1]),
            ("cancel_case", matched[0]),
        )
    if verb in ("retry", "accept"):
        matched, err = _match_prefix(cur, "dispatches", target, "dispatch")
        if err:
            return verb, err, None
        return (
            verb,
            "requested: %s (%s)" % (matched[0], matched[1]),
            ("decision_" + verb, matched[0]),
        )
    if verb == "officer":
        kind = parts[3].lower() if len(parts) > 3 else "final"
        matched, _err = _match_prefix(cur, "cases", target, "case")
        if matched and kind in ("draft", "final"):
            return (
                "officer",
                "requested: %s (%s)" % (matched[0], kind),
                ("officer_dispatch", (matched[0], kind)),
            )
        return "officer", "no unique case/kind for %r %r" % (target, kind), None
    if verb == "release":
        matched, err = _match_prefix(cur, "cases", target, "case")
        if err:
            return "release", err, None
        return (
            "release",
            "requested: %s (%s)" % (matched[0], matched[1]),
            ("release_children", matched[0]),
        )
    if verb == "reopen":
        matched, err = _match_prefix(cur, "cases", target, "case")
        if err:
            return "reopen", err, None
        return (
            "reopen",
            "requested: %s (%s)" % (matched[0], matched[1]),
            ("reopen_conversation", matched[0]),
        )
    if verb in ("resume-node", "skip-node"):
        node_id = parts[3] if len(parts) > 3 else ""
        matched, err = _match_prefix(cur, "cases", target, "case")
        if matched and node_id:
            return (
                verb,
                "requested: %s node %s" % (matched[0], node_id),
                ("node_" + verb.split("-")[0], matched[0], node_id),
            )
        if err and err.startswith("no "):
            return verb, err, None
        if not node_id:
            return verb, "node id required", None
        return verb, err, None

    return (
        "help",
        "commands: /harness stop|start|status|"
        "cancel <case-id>|retry <dispatch-id>|accept <dispatch-id>|"
        "resume-node <case-id> <node>|skip-node <case-id> <node>|"
        "release <case-id>|reopen <case-id>",
        None,
    )


def set_stop_switch(cur_or_store, stopped):
    if hasattr(cur_or_store, "transaction"):
        with cur_or_store.transaction() as cur:
            return set_stop_switch(cur, stopped)
    cur_or_store.execute(
        "INSERT INTO system_flags (key,value) VALUES (?,?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (STOP_FLAG, "1" if stopped else "0"),
    )
    return stopped


def is_stopped(store):
    row = store.scalar(
        "SELECT value FROM system_flags WHERE key=?", (STOP_FLAG,)
    )
    return bool(row and row[0] == "1")


# -------------------------------------------------------------------- status

def _status_counts(store, table_name):
    return dict(store.fetchall(
        "SELECT status, COUNT(*) FROM %s GROUP BY status" % table_name
    ))


def collect_status(store, recent_events=10):
    """Aggregate case/dispatch/job/lane state: the /harness status data."""
    cases = _status_counts(store, "cases")
    dispatches = _status_counts(store, "dispatches")
    jobs = _status_counts(store, "jobs")
    lanes = {
        lane_name: {
            "cooldown_until": cooldown_until,
            "budget_used_tokens": used,
            "budget_cap_tokens": cap,
        }
        for lane_name, cooldown_until, used, cap in store.fetchall(
            "SELECT lane_name, cooldown_until, budget_used_tokens, "
            "budget_cap_tokens FROM lane_runtime"
        )
    }
    budget = [
        {"case_id": case_id, "used_tokens": used, "cap_tokens": cap}
        for case_id, used, cap in store.fetchall(
            "SELECT id, budget_used_tokens, budget_cap_tokens FROM cases "
            "WHERE (root_id IS NULL OR root_id=id) "
            "AND (budget_used_tokens > 0 OR budget_cap_tokens > 0) "
            "ORDER BY id"
        )
    ]
    blocked = store.fetchall(
        "SELECT id, state_reason, blocked_from FROM cases "
        "WHERE status='BLOCKED' ORDER BY updated_at DESC LIMIT 5"
    )
    events = store.fetchall(
        "SELECT ts, kind FROM events ORDER BY ts DESC, id DESC LIMIT ?",
        (recent_events,),
    )
    pending = {
        "inbox": store.scalar("SELECT COUNT(*) FROM inbox")[0],
        "outbox": store.scalar(
            "SELECT COUNT(*) FROM outbox WHERE sent=0"
        )[0],
        "queued_jobs": store.scalar(
            "SELECT COUNT(*) FROM jobs WHERE status='QUEUED'"
        )[0],
    }
    return {
        "stop": is_stopped(store),
        "cases": {
            "total": sum(cases.values()),
            "by_status": cases,
            "blocked": [
                {"case_id": c, "reason": r, "from": f}
                for c, r, f in blocked
            ],
        },
        "dispatches": {
            "total": sum(dispatches.values()), "by_status": dispatches,
        },
        "jobs": {"total": sum(jobs.values()), "by_status": jobs},
        "lanes": lanes,
        "budget": budget,
        "pending": pending,
        "recent_events": [{"ts": ts, "kind": kind} for ts, kind in events],
    }


def format_status(status):
    """Compact one-string rendering of collect_status for a chat reply."""
    cases = status.get("cases", {})
    lines = [
        "stop=%s" % ("yes" if status.get("stop") else "no"),
        "cases=%s" % _fmt_counts(cases.get("by_status", {})),
        "dispatches=%s" % _fmt_counts(
            status.get("dispatches", {}).get("by_status", {})
        ),
        "jobs=%s" % _fmt_counts(status.get("jobs", {}).get("by_status", {})),
        "pending(inbox=%s,outbox=%s,queued=%s)" % (
            status.get("pending", {}).get("inbox"),
            status.get("pending", {}).get("outbox"),
            status.get("pending", {}).get("queued_jobs"),
        ),
    ]
    for entry in status.get("budget", []):
        lines.append("budget %s: %s/%s tokens" % (
            entry["case_id"], entry["used_tokens"], entry["cap_tokens"]
        ))
    for lane, info in sorted(status.get("lanes", {}).items()):
        if info.get("cooldown_until"):
            lines.append(
                "lane %s: cooldown until %s" % (lane, info["cooldown_until"])
            )
    for blocked in cases.get("blocked", []):
        lines.append("blocked %s: %s" % (blocked["case_id"], blocked["reason"]))
    return "\n".join(lines)


def _fmt_counts(by_status):
    if not by_status:
        return "none"
    return ",".join(
        "%s=%s" % (key.lower(), value)
        for key, value in sorted(by_status.items())
    )


# ------------------------------------------------------------------ recovery

def _requeue_job(cur, job_id):
    cur.execute(
        "UPDATE jobs SET status='QUEUED', lease_epoch=lease_epoch+1, "
        "lease_owner=NULL, lease_expires_at=NULL, updated_at="
        + queue._DB_NOW + " WHERE id=?",
        (job_id,),
    )


def reclaim_previous_generation(store):
    """Reclaim RUNNING jobs of a dead generation (expired leases only)."""
    with store.transaction() as cur:
        rows = cur.execute(
            "SELECT id, dispatch_id FROM jobs WHERE status='RUNNING' "
            "AND (lease_expires_at IS NULL OR lease_expires_at < "
            + queue._DB_NOW + ")"
        ).fetchall()
        for job_id, dispatch_id in rows:
            _requeue_job(cur, job_id)
            engine.record_event(cur, "lease_reclaimed", {
                "job_id": job_id,
                "dispatch_id": dispatch_id,
                "reason": "previous_generation",
            })
            if dispatch_id:
                cur.execute(
                    "UPDATE dispatches SET status='QUEUED', updated_at="
                    + queue._DB_NOW
                    + " WHERE id=? AND status IN ('LEASED','RUNNING')",
                    (dispatch_id,),
                )
    return len(rows)


def handle_recovery_modes(store):
    """Apply each non-queued job's recovery_mode after a restart."""
    processed = 0
    with store.transaction() as cur:
        rows = cur.execute(
            "SELECT id, recovery_mode, dispatch_id FROM jobs "
            "WHERE status NOT IN ('QUEUED','SUCCEEDED','CANCELLED','DEAD') "
            "AND recovery_mode != 'restart' "
            "AND (lease_expires_at IS NULL OR lease_expires_at < "
            + queue._DB_NOW + ")"
        ).fetchall()
        for job_id, mode, dispatch_id in rows:
            if mode == "no_retry":
                # lease_epoch+1 fences out the dead generation's worker;
                # the dispatch is settled too, otherwise it stays RUNNING
                # forever (reconcile only settles DEAD jobs) (audit #16).
                cur.execute(
                    "UPDATE jobs SET status='FAILED', "
                    "lease_epoch=lease_epoch+1, lease_owner=NULL, "
                    "lease_expires_at=NULL, updated_at=" + queue._DB_NOW
                    + " WHERE id=?",
                    (job_id,),
                )
                if dispatch_id:
                    cur.execute(
                        "UPDATE dispatches SET status='FAILED', updated_at="
                        + queue._DB_NOW
                        + " WHERE id=? AND status IN "
                        "('QUEUED','LEASED','RUNNING')",
                        (dispatch_id,),
                    )
                engine.record_event(cur, "job_failed", {
                    "job_id": job_id,
                    "error": "recovery_mode=no_retry",
                    "retryable": False,
                    "outcome": "FAILED",
                })
            else:
                _requeue_job(cur, job_id)
            processed += 1
    return processed


def watch_stagnation(store, stale_after_secs=1800):
    """Record queued_stale events for QUEUED jobs older than the threshold."""
    found = 0
    with store.transaction() as cur:
        rows = cur.execute(
            "SELECT j.id, j.dispatch_id, j.created_at FROM jobs j "
            "WHERE j.status='QUEUED' "
            "AND j.created_at < strftime('%Y-%m-%dT%H:%M:%SZ','now', ?) "
            "AND NOT EXISTS ("
            "  SELECT 1 FROM idempotency k "
            "  WHERE k.key = 'queued_stale:' || j.id"
            ")",
            ("-%d seconds" % int(stale_after_secs),),
        ).fetchall()
        for job_id, dispatch_id, created_at in rows:
            engine.record_event(cur, "queued_stale", {
                "job_id": job_id,
                "dispatch_id": dispatch_id,
                "created_at": created_at,
                "stale_after_secs": stale_after_secs,
            })
            cur.execute(
                "INSERT INTO idempotency (key,value) VALUES (?,?)",
                ("queued_stale:" + job_id, "1"),
            )
            found += 1
    return found


def reconcile_dead_dispatches(store):
    """Mark dispatches DEAD when their turn job hit the attempt limit."""
    with store.transaction() as cur:
        rows = cur.execute(
            "SELECT d.id, d.case_id, j.id FROM dispatches d "
            "JOIN jobs j ON j.dispatch_id=d.id "
            "WHERE j.status='DEAD' AND d.status NOT IN "
            "('SUCCEEDED','FAILED','CANCELLED','DEAD')"
        ).fetchall()
        now = now_iso()
        for dispatch_id, case_id, job_id in rows:
            cur.execute(
                "UPDATE dispatches SET status='DEAD', updated_at=? WHERE id=?",
                (now, dispatch_id),
            )
            engine.record_event(cur, "dispatch_dead", {
                "dispatch_id": dispatch_id,
                "case_id": case_id,
                "job_id": job_id,
            })
    return len(rows)


def notify_dead_jobs(store):
    """Record each newly-DEAD job in the audit trail, once per job."""
    notified = 0
    with store.transaction() as cur:
        rows = cur.execute(
            "SELECT j.id, j.dispatch_id FROM jobs j "
            "WHERE j.status='DEAD' "
            "AND NOT EXISTS ("
            "  SELECT 1 FROM idempotency k "
            "  WHERE k.key = 'notice_job_dead:' || j.id"
            ")"
        ).fetchall()
        for job_id, dispatch_id in rows:
            engine.record_event(cur, "job_dead", {
                "job_id": job_id, "dispatch_id": dispatch_id,
            })
            cur.execute(
                "INSERT INTO idempotency (key,value) VALUES (?,?)",
                ("notice_job_dead:" + job_id, "1"),
            )
            notified += 1
    return notified


def record_recovery_notice(store, recovered_jobs, reconciled_outbox):
    """One recovery notification per boot, aggregated over a short window."""
    boot_id = uuid.uuid4().hex[:12]
    with store.transaction() as cur:
        row = cur.execute(
            "SELECT value FROM system_flags WHERE key='last_recovery_notify_at'"
        ).fetchone()
        pending_row = cur.execute(
            "SELECT value FROM system_flags WHERE key='recovery_notify_pending'"
        ).fetchone()
        pending = int(pending_row[0]) if pending_row else 0
        recent = False
        if row and row[0]:
            try:
                last = datetime.datetime.strptime(
                    row[0], "%Y-%m-%dT%H:%M:%SZ"
                )
                now = datetime.datetime.now(datetime.timezone.utc)
                recent = (
                    (now.replace(tzinfo=None) - last).total_seconds()
                    < RECOVERY_NOTIFY_WINDOW_SECS
                )
            except ValueError:
                recent = False
        if recent:
            cur.execute(
                "INSERT INTO system_flags (key,value) VALUES "
                "('recovery_notify_pending',?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (str(pending + 1),),
            )
            return None
        boot_seq = cur.execute(
            "SELECT value FROM system_flags WHERE key='boot_seq'"
        ).fetchone()
        seq = int(boot_seq[0]) if boot_seq else 0
        cur.executemany(
            "INSERT INTO system_flags (key,value) VALUES (?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (
                ("boot_seq", str(seq + 1)),
                ("recovery_notify_pending", "0"),
                ("last_recovery_notify_at", now_iso()),
            ),
        )
        _enqueue_notice(
            cur,
            case_id=None,
            render_key=("notice", "recovery-" + boot_id, 1),
            channel_id=settings.channel_ids().get("status"),
            message="[harness] restarted (boot #%d): recovered %d job(s), "
                    "outbox reconciled %d"
                    % (seq + 1, recovered_jobs, reconciled_outbox),
        )
    return boot_id

