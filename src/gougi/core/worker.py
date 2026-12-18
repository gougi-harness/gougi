# SPDX-License-Identifier: Apache-2.0
"""Worker: claim one job and run it (design v2 section 4).

Step 4 rewrite (contract-compatible with harness.worker):
- Preserves run_once(), default_lanes(), default_transport(), _LanesAdapter,
  _TransportAdapter, partial-output continuation loop, conversation
  postprocessing, identity hand-over (SPEC-INVENTORY #9), quota deferral &
  escalation (SPEC-INVENTORY #7), lease_current() pre-publish fence &
  complete_job() final fence (SPEC-INVENTORY #3), and published-only
  attachment gating (SPEC-INVENTORY #2).
- Fixes:
  1. Heartbeat thread uses threading.Event().wait(20) signaled in finally:
     eliminates lingering 20s zombie threads and post-completion DB writes
     under parallel workers.
  2. Unifies duplicate lane-call + quota/error handling between the initial
     call and partial-output continuation via _invoke_lane() and fixes
     missing _persist_lane_session() on continuation calls.
  3. Adds missing set_identity_callback() / reset_identity_callback()
     forwarding to _LanesAdapter (matches runner.HarnessLanes).
  4. Decomposes the 550-line _run_turn() into cohesive single-purpose helpers.
- Zero additional resident memory; shared workspace model preserved.
"""
import json
import os
import re
import threading
import time
import uuid

from . import (control, engine, progress_guard,
               queue, registry, seats, traces)
from .errors import (CreditsExhaustedError, DeepaiUnavailableError,
                     PermanentLaneError, QuotaError)
from .store import now_iso

DEFAULT_LEASE_SECS = 60
DEFAULT_KINDS = ("turn",)
TURN_TIMEOUT_S = 7200
TURN_RENDER_REVISION = 1
_HEARTBEAT_INTERVAL_S = 20.0

_POST_AS_DISPLAY = {}  # host-configured display names

CRASH_POINT_ENV = "GOUGI_CRASH_POINT"

# Errors that mean the input itself is wrong: retrying cannot help.
_PERMANENT_ERRORS = (KeyError, TypeError, ValueError, PermanentLaneError)

_PARTIAL_INTENT_RE = re.compile(
    r"(します|いたします|作ります|作成します|調べます|確認します|"
    r"進めます|まとめます|書き上げます|生成します)[。．.!！]?\s*$"
)
_PATH_IN_TEXT_RE = re.compile(r"/[\w./\-]+\.\w{1,6}\b")
_FILE_LIST_RE = re.compile(
    r"\n\s*(作成・編集したファイル|Files (?:created|edited))[:：].*$", re.S
)
_ANNOUNCE_MARKERS = (
    "実施中です", "開始します", "再開します", "これから", "実行します", "確認します"
)
_COMPLETE_MARKERS = (
    "完了", "納品", "できました", "確認済み", "保存しました", "作成しました"
)

MAX_PARTIAL_CONTINUATIONS = 2

_CONTINUATION_NUDGE = (
    "\n\n（継続指示）あなたは前ターンで次のように述べて、成果物を"
    "作らないまま終了しました:\n「%s」\n"
    "告知ではなく、今すぐ作業を実行してください。成果物を"
    "作成・保存し、その内容を本文で返してください。"
    "前ターンの続きから作業すること。"
)

_CONV_NEXT_RE = re.compile(r"\[NEXT:\s*([^\]\n]+)\]")
_CONV_SEARCH_PREFIXES = ("WEB:", "MAPS:", "X:", "SOCIAL:")


def _maybe_crash(point):
    """Fault injection (design v2 §9): kill the process at a fixed point."""
    if os.environ.get(CRASH_POINT_ENV) == point:
        os._exit(70)


# ---------------------------------------------------------------- adapters

class _LanesAdapter:
    def __init__(self, lanes_module):
        self._lanes = lanes_module

    def run_lane(self, lane_name, input_snapshot, timeout_s):
        return self._lanes.run_lane(lane_name, input_snapshot, timeout_s)

    def set_trace_callback(self, cb):
        fn = getattr(self._lanes, "set_trace_callback", None)
        return fn(cb) if fn is not None else None

    def reset_trace_callback(self, token):
        fn = getattr(self._lanes, "reset_trace_callback", None)
        if fn is not None and token is not None:
            fn(token)

    def set_identity_callback(self, cb):
        fn = getattr(self._lanes, "set_identity_callback", None)
        return fn(cb) if fn is not None else None

    def reset_identity_callback(self, token):
        fn = getattr(self._lanes, "reset_identity_callback", None)
        if fn is not None and token is not None:
            fn(token)


class _TransportAdapter:
    def __init__(self, outbox_module, dispatch_module):
        self._outbox = outbox_module
        self._dispatch = dispatch_module

    def enqueue(self, store, **kwargs):
        return self._outbox.enqueue(store, **kwargs)

    def create_dispatch(self, store, **kwargs):
        kwargs.setdefault("kind", "consult")
        try:
            case_id = kwargs.get("case_id")
            text = kwargs.get("instruction") or ""
            if case_id and text and "【案件】" not in text:
                from . import case_identity, orchestrate
                identity = orchestrate._kv_get(
                    store, orchestrate._kv_key(case_id, "brief")
                )
                head = case_identity.header(identity)
                if head:
                    kwargs["instruction"] = head + text
        except Exception:
            pass
        return control.gated_create_dispatch(store, **kwargs)


def default_lanes():
    """Host-registered provider lanes adapter."""
    lanes_module = hooks.get("lanes")
    if lanes_module is None:
        raise RuntimeError("no provider lanes registered; "
                           "see gougi.providers")
    return _LanesAdapter(lanes_module)


def default_transport():
    """Adapter exposing the real outbox.enqueue / dispatch.create_dispatch."""
    from . import dispatch as dispatch_module
    outbox_module = hooks.get("outbox")
    if outbox_module is None:
        raise RuntimeError("no transport outbox registered")
    return _TransportAdapter(outbox_module, dispatch_module)


def _worker_id():
    return "worker-%s-%s" % (os.getpid(), uuid.uuid4().hex[:8])


def run_once(store, lanes, transport, *, worker_id=None,
             lease_secs=DEFAULT_LEASE_SECS, kinds=DEFAULT_KINDS,
             exclude_lanes=None):
    """Claim and run at most one job. Returns True when a job was processed."""
    from . import orchestrate
    job = queue.claim_job(
        store,
        worker_id or _worker_id(),
        kinds,
        lease_secs,
        exclude_case_ids=orchestrate.held_case_ids(store),
        exclude_lanes=exclude_lanes,
    )
    if job is None:
        return False
    if job.job_type == "turn":
        _run_turn(store, lanes, transport, job, lease_secs=lease_secs)
        return True
    queue.fail_job(
        store, job.id, job.lease_epoch,
        "unknown job type: %s" % job.job_type, retryable=False,
    )
    return True


# ----------------------------------------------------------- turn context

def _load_turn_context(store, job):
    row = store.scalar(
        "SELECT case_id, input_ref FROM dispatches WHERE id=?",
        (job.dispatch_id,),
    )
    if row is None:
        _fail_turn(
            store, job, "dispatch %s is missing" % job.dispatch_id,
            retryable=False,
        )
        return None

    case_id, input_ref_json = row
    try:
        snapshot = json.loads(input_ref_json)
    except (TypeError, json.JSONDecodeError):
        snapshot = None
    if not isinstance(snapshot, dict):
        _fail_turn(
            store, job, "dispatch input_ref is not a JSON object",
            retryable=False,
        )
        return None

    channel_id = snapshot.get("channel_id")
    if not channel_id:
        _fail_turn(
            store, job, "dispatch snapshot has no channel_id",
            retryable=False,
        )
        return None
    return case_id, snapshot, channel_id


def _placeholder_failed(transport, store, job, message="（失敗しました）"):
    _call_placeholder_method(transport, "edit_placeholder", store, job, message)


def _call_placeholder_method(transport, method_name, store, job, message,
                             *, as_bool=False):
    fn = getattr(transport, method_name, None)
    if not callable(fn):
        return False
    try:
        result = fn(store, dispatch_id=job.dispatch_id, message=message)
        return bool(result) if as_bool else None
    except Exception:
        return False


def _try_placeholder_settlement(transport, method_name, store, job, message):
    return _call_placeholder_method(
        transport, method_name, store, job, message, as_bool=True
    )


# -------------------------------------------------- session resume & handover

def _mcode_session_key(job_id):
    return "mcode_session:" + str(job_id)


def _job_quota_defers(store, job):
    try:
        row = store.scalar(
            "SELECT quota_defers FROM jobs WHERE id=?", (job.id,)
        )
        return int(row[0]) if row else 0
    except Exception:
        return 0


def _inject_resume_session(store, job, snapshot):
    try:
        row = store.scalar(
            "SELECT value FROM idempotency WHERE key=?",
            (_mcode_session_key(job.id),),
        )
        sid = row[0] if row else None
        if isinstance(sid, str) and sid and isinstance(snapshot, dict):
            snapshot["resume_session_id"] = sid
    except Exception:
        pass


def _inject_lane_sessions(store, job, snapshot):
    try:
        rows = store.fetchall(
            "SELECT key,value FROM idempotency WHERE key LIKE ?",
            ("lane_session:" + str(job.id) + ":%",),
        )
        sessions = {}
        for key, value in rows or []:
            family = str(key).rsplit(":", 1)[-1]
            if isinstance(value, str) and value:
                sessions[family] = value
        if sessions and isinstance(snapshot, dict):
            snapshot["resume_lane_sessions"] = sessions
    except Exception:
        pass


def _persist_lane_session(store, job, snapshot):
    try:
        if not isinstance(snapshot, dict):
            return
        sid = snapshot.get("_lane_session_id")
        family = snapshot.get("_lane_session_family")
        if isinstance(sid, str) and sid and isinstance(family, str) and family:
            with store.transaction() as cur:
                cur.execute(
                    "INSERT OR REPLACE INTO idempotency (key,value) "
                    "VALUES (?,?)",
                    ("lane_session:%s:%s" % (job.id, family), sid),
                )
    except Exception:
        pass


def _persist_mcode_session(store, job, snapshot):
    try:
        sid = snapshot.get("_mcode_session_id") if isinstance(snapshot, dict) else None
        if isinstance(sid, str) and sid:
            with store.transaction() as cur:
                cur.execute(
                    "INSERT OR REPLACE INTO idempotency (key,value) "
                    "VALUES (?,?)",
                    (_mcode_session_key(job.id), sid),
                )
    except Exception:
        pass


def _trace_tool_lines(store, dispatch_id, limit=200):
    rows = store.fetchall(
        "SELECT payload_json FROM execution_traces "
        "WHERE dispatch_id=? AND event_type='tool' "
        "ORDER BY seq DESC LIMIT ?",
        (dispatch_id, int(limit)),
    )
    lines = []
    for row in reversed(rows or []):
        try:
            line = json.loads(row[0]).get("line") or ""
        except Exception:
            continue
        if line:
            lines.append(line)
    return lines


def _trace_failed_reasons(store, dispatch_id, limit=4):
    rows = store.fetchall(
        "SELECT payload_json FROM execution_traces "
        "WHERE dispatch_id=? AND event_type='message' "
        "ORDER BY seq DESC LIMIT 20",
        (dispatch_id,),
    )
    reasons = []
    for row in reversed(rows or []):
        try:
            payload = json.loads(row[0])
        except Exception:
            continue
        if payload.get("kind") == "failed" and payload.get("error"):
            reasons.append(str(payload["error"])[:160])
    return reasons[-limit:]


def _inject_handover(store, job, snapshot):
    """Structured handoff_state (<=2 KB) instead of raw trace replay.

    Neon priority-1 (2026-12-17): only confirmed observations cross
    into the next attempt; the cut stream / thinking tail is dropped
    so the next turn's thinking time itself shrinks.
    """
    try:
        if not isinstance(snapshot, dict):
            return
        lines = _trace_tool_lines(store, job.dispatch_id)
        failed = _trace_failed_reasons(store, job.dispatch_id)
        if not lines and not failed:
            return
        state = progress_guard.build_handoff_state(
            lines, failed_reasons=failed)
        snapshot["instruction"] = (
            str(snapshot.get("instruction") or "")
            + progress_guard.render_handoff_state(state)
        )
    except Exception:
        pass


# ------------------------------------------------- progress guard (Neon P1)

def _kv_get(store, key):
    row = store.scalar(
        "SELECT value FROM idempotency WHERE key=?", (key,))
    return row[0] if row else None


def _kv_put(store, key, value):
    with store.transaction() as cur:
        cur.execute(
            "INSERT OR REPLACE INTO idempotency (key,value) VALUES (?,?)",
            (key, str(value)),
        )


def _record_stall_trigger(store, job, reason, detail):
    """stall_trigger event, at most once per hour per dispatch+reason
    (same cadence as the existing leg-cycle watcher)."""
    try:
        key = "stall_trigger:%s:%s" % (job.dispatch_id, reason)
        last = _kv_get(store, key)
        now = time.time()
        if last and now - float(last) < 3600:
            return False
        _kv_put(store, key, repr(now))
        with store.transaction() as cur:
            engine.record_event(cur, "stall_trigger", dict(
                {"dispatch_id": job.dispatch_id, "job_id": job.id,
                 "reason": reason}, **detail))
        return True
    except Exception:
        return False


def _note_attempt_outcome(store, job, lines, duration_s, exc):
    """Evaluate Neon P1 triggers for one finished lane attempt.

    Returns an error-prefix string when the attempt classifies as
    THINKING_TIMEOUT_CUT (so the failure record carries the class),
    else None. Side effects: stall_trigger events; on the second
    consecutive cut, one extra attempt is granted and the degrade
    instruction is armed for the next attempt.
    """
    try:
        verdict = progress_guard.evaluate_tool_lines(lines)
        if verdict["trigger"]:
            _record_stall_trigger(store, job, "read_streak", {
                "read_streak": verdict["read_streak"],
                "limit": verdict["limit"],
            })
        if exc is None:
            if _kv_get(store, "thinking_cuts:%s" % job.id):
                _kv_put(store, "thinking_cuts:%s" % job.id, "0")
            return None
        tool_calls = sum(
            1 for ln in lines
            if progress_guard.classify_tool_line(ln) != "other")
        stream_cut = (
            progress_guard.is_stream_cut_error(str(exc))
            or isinstance(exc, TimeoutError))
        klass = progress_guard.classify_attempt(
            duration_s, stream_cut, visible_chars=0,
            tool_calls=tool_calls)
        if klass != "THINKING_TIMEOUT_CUT":
            return None
        key = "thinking_cuts:%s" % job.id
        cuts = int(_kv_get(store, key) or 0) + 1
        _kv_put(store, key, str(cuts))
        _record_stall_trigger(store, job, "thinking_timeout_cut", {
            "consecutive_cuts": cuts,
            "duration_s": round(float(duration_s), 1),
            "action": progress_guard.degrade_action(cuts),
        })
        if (progress_guard.degrade_action(cuts) == "degrade"
                and not _kv_get(store, "degrade_granted:%s" % job.id)):
            # Exactly one extra attempt, run as the degrade phase.
            _kv_put(store, "degrade_granted:%s" % job.id, "1")
            _kv_put(store, "degrade_pending:%s" % job.id, "1")
            with store.transaction() as cur:
                cur.execute(
                    "UPDATE jobs SET max_attempts=max_attempts+1 "
                    "WHERE id=?", (job.id,))
        return "THINKING_TIMEOUT_CUT"
    except Exception:
        return None


def _inject_degrade(store, job, snapshot):
    try:
        if not isinstance(snapshot, dict):
            return
        if _kv_get(store, "degrade_pending:%s" % job.id) == "1":
            _kv_put(store, "degrade_pending:%s" % job.id, "0")
            snapshot["instruction"] = (
                str(snapshot.get("instruction") or "")
                + progress_guard.DEGRADE_INSTRUCTION)
    except Exception:
        pass


# ----------------------------------------------------------- lane invocation

def _classify_quota_error(exc):
    if isinstance(exc, DeepaiUnavailableError):
        return "unavailable", "deepai_unavailable", "lane unavailable"
    if isinstance(exc, CreditsExhaustedError):
        return "credits", "credits_exhausted", "credits exhausted"
    return "quota", "quota", "quota exhausted"


def _invoke_lane(store, lanes, transport, job, call_snapshot, *,
                 on_identity, record_officer, placeholder, sweep_ctx):
    """Run lanes.run_lane() with trace/identity callbacks and unified error handling.

    Returns the LaneResult on success, or None when the turn has already been
    deferred/failed through the quota or exception path.
    """
    attempt_lines = []

    def _on_trace_line(line):
        if len(attempt_lines) < 500:
            attempt_lines.append(str(line))
        _trace(store, job, "tool", {"line": line})

    set_cb = getattr(lanes, "set_trace_callback", None)
    trace_token = (
        set_cb(_on_trace_line)
        if set_cb is not None else None
    )
    set_icb = getattr(lanes, "set_identity_callback", None)
    identity_token = set_icb(on_identity) if set_icb is not None else None
    started = time.monotonic()
    try:
        result = lanes.run_lane(
            call_snapshot.get("lane", "mock"),
            call_snapshot,
            max(float(call_snapshot.get("timeout_s") or TURN_TIMEOUT_S),
                TURN_TIMEOUT_S),
        )
        _note_attempt_outcome(
            store, job, attempt_lines, time.monotonic() - started, None)
        return result
    except QuotaError as exc:
        lane_name = str(call_snapshot.get("lane") or "mock")
        kind, via, label = _classify_quota_error(exc)
        control.apply_lane_cooldown(
            store, lane_name, getattr(exc, "retry_after_s", None), kind=kind
        )
        if control.defer_job_for_cooldown(store, job, via=via) == "escalate":
            record_officer("supply")
            _fail_turn(
                store, job,
                "%s: %s (lane %s, %d deferrals)"
                % (label, exc, lane_name, control.MAX_QUOTA_DEFERS),
                retryable=True, sweep_ctx=sweep_ctx,
            )
            if placeholder:
                _placeholder_failed(transport, store, job)
        return None
    except Exception as exc:
        record_officer("generation", exc=exc)
        klass = _note_attempt_outcome(
            store, job, attempt_lines, time.monotonic() - started, exc)
        if klass:
            _fail_turn(
                store, job, "%s: %s" % (klass, exc),
                retryable=True, sweep_ctx=sweep_ctx)
        else:
            _fail_turn_from_exception(store, job, exc, sweep_ctx=sweep_ctx)
        if placeholder:
            _placeholder_failed(transport, store, job)
        return None
    finally:
        _persist_mcode_session(store, job, call_snapshot)
        _persist_lane_session(store, job, call_snapshot)
        reset_cb = getattr(lanes, "reset_trace_callback", None)
        if reset_cb is not None and trace_token is not None:
            reset_cb(trace_token)
        reset_icb = getattr(lanes, "reset_identity_callback", None)
        if reset_icb is not None and identity_token is not None:
            reset_icb(identity_token)


def _settle_internal_turn(store, transport, job, result, placeholder):
    if placeholder:
        _placeholder_failed(transport, store, job)
    result_json = json.dumps({
        "text": result.text,
        "model_used": result.model_used,
        "post_as": None,
        "tokens_in": int(getattr(result, "tokens_in", 0) or 0),
        "tokens_out": int(getattr(result, "tokens_out", 0) or 0),
        "dispatches": [],
    }, ensure_ascii=False)
    fenced = queue.complete_job(store, job.id, job.lease_epoch, result_json)
    if fenced:
        _set_dispatch_status(
            store, job.dispatch_id, "SUCCEEDED", result=result_json
        )
        with store.transaction() as cur:
            engine.record_event(cur, "turn_completed", {
                "job_id": job.id,
                "dispatch_id": job.dispatch_id,
                "model_used": result.model_used,
            })


def _deliver_turn_result(store, transport, job, *, case_id, channel_id,
                         snapshot, result, post_text, post_as, registry_ids,
                         placeholder):
    settled = False
    if post_as:
        payload = _post_payload(snapshot, result, registry_ids, text=post_text)
        payload["resident"] = post_as
        transport.enqueue(
            store, case_id=case_id, dispatch_id=job.dispatch_id,
            channel_id=channel_id, kind="turn", payload=payload,
            render_key=(
                "turn", job.dispatch_id,
                "%s-handover-%s" % (TURN_RENDER_REVISION, post_as),
            ),
        )
        if placeholder:
            _placeholder_failed(
                transport, store, job,
                message="（%s に引き継ぎました）"
                % _POST_AS_DISPLAY.get(post_as,
                                       post_as[:1].upper() + post_as[1:]),
            )
        settled = True

    if not settled and placeholder and not registry_ids:
        settled = _try_placeholder_settlement(
            transport, "edit_placeholder", store, job, post_text
        )
    if not settled and not registry_ids:
        settled = _try_placeholder_settlement(
            transport, "edit_placeholder_if_failed", store, job, post_text
        )
    if not settled and not registry_ids:
        settled = _try_placeholder_settlement(
            transport, "adopt_unsent_turn_row", store, job, post_text
        )
    if not settled:
        transport.enqueue(
            store, case_id=case_id, dispatch_id=job.dispatch_id,
            channel_id=channel_id, kind="turn",
            payload=_post_payload(
                snapshot, result, registry_ids, text=post_text
            ),
            render_key=(
                "turn", job.dispatch_id, "%s-final" % TURN_RENDER_REVISION
            ),
        )
        if placeholder and registry_ids and not post_as:
            _placeholder_failed(transport, store, job, message=post_text)


def _promote_post_completion(store, transport, job, *, case_id, channel_id,
                             snapshot, result, post_text, structured, is_conv,
                             sweep_ctx):
    for ordinal, item in enumerate([] if is_conv else structured):
        try:
            transport.create_dispatch(
                store, case_id=case_id, source_turn_id=job.dispatch_id,
                ordinal=ordinal,
                target_resident=item["target_resident"],
                instruction=item["instruction"],
                input_ref=seats.dispatch_snapshot({
                    "thread_root_id": snapshot.get("thread_root_id"),
                    "until_post_id": snapshot.get("until_post_id"),
                    "instruction": item["instruction"],
                    "channel_id": channel_id,
                }, item["target_resident"]),
            )
        except Exception as exc:
            try:
                with store.transaction() as cur:
                    engine.record_event(cur, "consult_create_error", {
                        "case_id": case_id,
                        "dispatch_id": job.dispatch_id,
                        "target": item["target_resident"],
                        "error": str(exc),
                    })
            except Exception:
                pass

    try:
        from . import orchestrate as _orchestrate
        from . import triage as _triage
        if not is_conv and _triage.consult_flag() == "on":
            _orchestrate.handle_work_declarations(
                store, case_id, snapshot.get("resident"),
                result.text, job.dispatch_id,
            )
    except Exception:
        pass

    try:
        from . import hooks as _hooks
        _search = _hooks.get("search_continue")
        if not is_conv and _search is not None:
            _search(
                store, transport, case_id=case_id, channel_id=channel_id,
                snapshot=snapshot, parent_dispatch_id=job.dispatch_id,
                resident_name=snapshot.get("resident"),
                original_instruction=snapshot.get("instruction"),
                reply_text=post_text,
            )
    except Exception:
        pass

    _sweep_after_terminal(store, job, sweep_ctx)


def _run_turn(store, lanes, transport, job,
              lease_secs=DEFAULT_LEASE_SECS):
    _AGENT_WORKSPACE = os.environ.get("GOUGI_AGENT_WORKSPACE", ".")

    context = _load_turn_context(store, job)
    if context is None:
        return
    case_id, snapshot, channel_id = context

    turn_started_at = now_iso()
    sweep_seat = (
        seats.resolve(snapshot.get("resident"))
        or str(snapshot.get("lane") or "unknown")
    )
    sweep_ctx = (_AGENT_WORKSPACE, sweep_seat, turn_started_at)

    _set_dispatch_status(store, job.dispatch_id, "RUNNING")
    _trace(store, job, "message", {
        "kind": "started",
        "lane": snapshot.get("lane", "mock"),
        "resident": snapshot.get("resident"),
    })

    placeholder = None
    ph_post = getattr(transport, "post_placeholder", None)
    if callable(ph_post) and not snapshot.get("internal"):
        try:
            placeholder = ph_post(
                store, case_id=case_id, dispatch_id=job.dispatch_id,
                channel_id=channel_id, resident=snapshot.get("resident"),
                root_id=snapshot.get("thread_root_id"),
            )
        except Exception:
            placeholder = None

    identity_state = {"name": None}

    def _on_identity(name, model=None):
        if model:
            try:
                _trace(store, job, "leg", {"model_used": model})
            except Exception:
                pass
        if not name or name == identity_state["name"]:
            return
        if identity_state.get("noticed"):
            identity_state["name"] = name
            return
        identity_state["noticed"] = True
        identity_state["name"] = name
        try:
            transport.enqueue(
                store, case_id=case_id, dispatch_id=job.dispatch_id,
                channel_id=channel_id, kind="notice",
                payload={"message": "（%s に引き継ぎました）"
                         % _POST_AS_DISPLAY.get(
                             name, name[:1].upper() + name[1:]),
                         "resident": name,
                         "root_id": snapshot.get("thread_root_id")},
                render_key=("notice", job.dispatch_id,
                            "%s-handover-%s" % (TURN_RENDER_REVISION, name)),
            )
        except Exception:
            pass

    def _record_officer(outcome, exc=None):
        valve = snapshot.get("officer_valve")
        if valve not in ("draft", "finalize"):
            return
        try:
            valve_ran = identity_state.get("name") == "generation"
            if valve_ran and hooks.budget_ledger().load(store, case_id)["generation"] == 0:
                hooks.budget_ledger().record(store, case_id, "generation")
            if valve_ran and exc is not None and "supply exhausted" in str(exc).lower():
                hooks.budget_ledger().set_supply_exhausted(store)
            if outcome in ("generation", "success"):
                hooks.budget_ledger().record(store, case_id, "%s_gen" % valve)
                if outcome == "success" and valve_ran:
                    hooks.budget_ledger().clear_supply(store)
            elif outcome == "supply":
                hooks.budget_ledger().record(store, case_id, "supply")
        except Exception:
            pass

    hb_stop = threading.Event()

    # Audit #25: honour the caller's lease_secs (interval scales with
    # it) and survive transient DB errors -- only a lost fence
    # (renew_lease False) stops the heartbeat.
    heartbeat_interval = min(
        _HEARTBEAT_INTERVAL_S, max(1.0, float(lease_secs) / 3.0)
    )

    def _heartbeat():
        while not hb_stop.wait(heartbeat_interval):
            try:
                if not queue.renew_lease(
                    store, job.id, job.lease_epoch, lease_secs
                ):
                    return
            except Exception:
                continue

    threading.Thread(target=_heartbeat, daemon=True).start()
    try:
        if getattr(job, "attempts", 0) >= 2 or _job_quota_defers(store, job) >= 1:
            _inject_resume_session(store, job, snapshot)
            _inject_lane_sessions(store, job, snapshot)
        _inject_handover(store, job, snapshot)
        _inject_degrade(store, job, snapshot)

        result = _invoke_lane(
            store, lanes, transport, job, snapshot,
            on_identity=_on_identity, record_officer=_record_officer,
            placeholder=placeholder, sweep_ctx=sweep_ctx,
        )
        if result is None:
            return
        _maybe_crash("after_lane")

        control.note_lane_success(store, str(snapshot.get("lane") or "mock"))
        _trace(store, job, "usage", {
            "model_used": getattr(result, "model_used", None),
            "tokens_in": int(getattr(result, "tokens_in", 0) or 0),
            "tokens_out": int(getattr(result, "tokens_out", 0) or 0),
        })
        _trace(store, job, "message", {
            "kind": "lane_finished",
            "chars": len(str(getattr(result, "text", "") or "")),
        })

        structured = list(getattr(result, "structured", None) or [])
        if not str(getattr(result, "text", "") or "").strip() and not structured:
            _record_officer("generation")
            _fail_turn(
                store, job, "lane returned neither text nor dispatches",
                retryable=False, sweep_ctx=sweep_ctx,
            )
            if placeholder:
                _placeholder_failed(transport, store, job)
            return

        case_status = store.scalar(
            "SELECT status FROM cases WHERE id=?", (case_id,)
        )
        if case_status and case_status[0] == "CANCELLED":
            if placeholder:
                _placeholder_failed(
                    transport, store, job, message="（中止されました）"
                )
            return

        if snapshot.get("internal"):
            _settle_internal_turn(store, transport, job, result, placeholder)
            return

        is_conv = bool(snapshot.get("conversation"))
        post_text, turn_paths = _prepare_turn_output(
            store, job, result, sweep_ctx, workspace_dir=_AGENT_WORKSPACE,
            append_files=not is_conv,
        )
        conv_next = None
        if is_conv:
            post_text, conv_next = _conversation_postprocess(
                post_text, snapshot.get("resident")
            )
            if conv_next is None:
                for item in structured:
                    target = seats.resolve(item.get("target_resident"))
                    if target and target != snapshot.get("resident"):
                        conv_next = target
                        break

        continuations = 0
        while (
            not is_conv
            and not snapshot.get("poke")
            and _looks_like_partial_output(_strip_file_list(post_text))
            and continuations < MAX_PARTIAL_CONTINUATIONS
        ):
            continuations += 1
            _trace(store, job, "message", {
                "kind": "continuation",
                "n": continuations,
                "announcement": post_text,
            })
            cont_snapshot = dict(snapshot)
            cont_snapshot["instruction"] = (
                str(snapshot.get("instruction") or "")
                + _CONTINUATION_NUDGE % post_text
            )
            cont_result = _invoke_lane(
                store, lanes, transport, job, cont_snapshot,
                on_identity=_on_identity, record_officer=_record_officer,
                placeholder=placeholder, sweep_ctx=sweep_ctx,
            )
            if cont_result is None:
                return
            result = cont_result
            structured = list(getattr(result, "structured", None) or [])
            control.note_lane_success(
                store, str(snapshot.get("lane") or "mock")
            )
            _trace(store, job, "usage", {
                "model_used": getattr(result, "model_used", None),
                "tokens_in": int(getattr(result, "tokens_in", 0) or 0),
                "tokens_out": int(getattr(result, "tokens_out", 0) or 0),
            })
            if not str(getattr(result, "text", "") or "").strip() and not structured:
                break
            post_text, turn_paths = _prepare_turn_output(
                store, job, result, sweep_ctx,
                workspace_dir=_AGENT_WORKSPACE, append_files=True,
            )

        if (
            not is_conv
            and not snapshot.get("poke")
            and _looks_like_partial_output(_strip_file_list(post_text))
        ):
            _record_officer("generation")
            _fail_turn(
                store, job,
                "partial output: the turn ended on an announcement "
                "of future work without producing a deliverable",
                retryable=True, sweep_ctx=sweep_ctx,
            )
            if placeholder:
                _placeholder_failed(transport, store, job)
            return

        # Audit #5: fence check before any externally visible side effect.
        if not queue.lease_current(store, job.id, job.lease_epoch):
            return
        _record_officer("success")

        registry_ids = [
            row["id"]
            for row in registry.list_for_dispatch(
                store, job.dispatch_id, provenance="published"
            )
        ]
        post_as = identity_state.get("name")
        if post_as and post_as == snapshot.get("resident"):
            post_as = None

        try:
            _deliver_turn_result(
                store, transport, job,
                case_id=case_id, channel_id=channel_id, snapshot=snapshot,
                result=result, post_text=post_text, post_as=post_as,
                registry_ids=registry_ids, placeholder=placeholder,
            )
        except Exception as exc:
            _fail_turn_from_exception(store, job, exc, sweep_ctx=sweep_ctx)
            if placeholder:
                _placeholder_failed(transport, store, job)
            return
        _maybe_crash("after_enqueue")

        result_record = {
            "text": post_text,
            "model_used": result.model_used,
            "post_as": post_as,
            "tokens_in": int(getattr(result, "tokens_in", 0) or 0),
            "tokens_out": int(getattr(result, "tokens_out", 0) or 0),
            "dispatches": [
                {
                    "target_resident": item["target_resident"],
                    "instruction": item["instruction"],
                }
                for item in structured
            ],
        }
        if is_conv:
            result_record["conv_next"] = conv_next
            result_record["conv_files"] = list(turn_paths)
        result_json = json.dumps(result_record, ensure_ascii=False)
        fenced = queue.complete_job(store, job.id, job.lease_epoch, result_json)
        if fenced:
            _set_dispatch_status(
                store, job.dispatch_id, "SUCCEEDED", result=result_json
            )
            with store.transaction() as cur:
                engine.record_event(cur, "turn_completed", {
                    "job_id": job.id,
                    "dispatch_id": job.dispatch_id,
                    "model_used": result.model_used,
                })
            _promote_post_completion(
                store, transport, job,
                case_id=case_id, channel_id=channel_id, snapshot=snapshot,
                result=result, post_text=post_text, structured=structured,
                is_conv=is_conv, sweep_ctx=sweep_ctx,
            )
    finally:
        hb_stop.set()


# ------------------------------------------------------- output & formatting

def _strip_file_list(text):
    return _FILE_LIST_RE.sub("", text or "").strip()


def _looks_like_partial_output(text):
    """True when a turn's whole answer is an announcement of future work."""
    t = (text or "").strip()
    if not t or len(t) < 12:
        return False
    if len(t) > 200:
        return (
            len(t) < 600
            and len([ln for ln in t.splitlines() if ln.strip()]) <= 3
            and any(m in t[:160] for m in _ANNOUNCE_MARKERS)
            and not any(m in t for m in _COMPLETE_MARKERS)
        )
    lines = [ln for ln in t.splitlines() if ln.strip()]
    if len(lines) > 3:
        return False
    if _PATH_IN_TEXT_RE.search(t) or "://" in t:
        return False
    if any(ln.lstrip()[:1] in "#-*|`>" or "|" in ln for ln in lines):
        return False
    return bool(_PARTIAL_INTENT_RE.search(t))


def _post_payload(snapshot, result, registry_ids=None, text=None):
    payload = {
        "message": result.text if text is None else text,
        "root_id": snapshot.get("thread_root_id"),
    }
    if snapshot.get("resident"):
        payload["resident"] = snapshot["resident"]
    if registry_ids:
        payload["registry_ids"] = list(registry_ids)
    return payload


def _conversation_postprocess(text, speaker):
    """Clean a conversation turn's post text (design 4.2)."""
    next_seat = None
    lines = str(text or "").splitlines()
    seen_marker = False
    for index, line in enumerate(lines):
        if engine.is_quoted_line(line):
            continue
        match = _CONV_NEXT_RE.search(line)
        if match:
            if not seen_marker:
                seen_marker = True
                target = seats.resolve(match.group(1).strip())
                if target and target != speaker:
                    next_seat = target
            lines[index] = _CONV_NEXT_RE.sub("", line)
    kept = [
        line for line in lines
        if engine.is_quoted_line(line)
        or not line.lstrip().startswith(_CONV_SEARCH_PREFIXES)
    ]
    return "\n".join(kept).strip(), next_seat


def _prepare_turn_output(store, job, result, sweep_ctx, workspace_dir,
                         append_files=True):
    """Journal this turn's files and format their paths for its result."""
    _sweep_after_terminal(store, job, sweep_ctx)
    turn_paths = [
        row["display_path"]
        for row in registry.credited_rows(
            store, dispatch_id=job.dispatch_id, workspace_dir=workspace_dir
        )
    ]
    for row in registry.list_for_dispatch(store, job.dispatch_id):
        path = registry.display_path(row, workspace_dir)
        if path and path not in turn_paths:
            turn_paths.append(path)
    turn_paths = [path for path in turn_paths if path]

    post_text = str(getattr(result, "text", "") or "")
    contested = registry.contested_paths(
        store, dispatch_id=job.dispatch_id, job_id=job.id,
        workspace_dir=workspace_dir,
    )
    unlisted = [
        path for path in turn_paths
        if path not in post_text and path not in contested
    ]
    if unlisted and append_files:
        post_text = post_text.rstrip() + (
            "\n\n作成・編集したファイル:\n"
            + "\n".join("- " + path for path in unlisted)
        )
    return post_text, turn_paths


def _sweep_after_terminal(store, job, sweep_ctx):
    if sweep_ctx is None:
        return
    workspace_dir, _seat, _started_at = sweep_ctx
    try:
        registry.run_journal_diff(
            store, workspace_dir=workspace_dir,
            exclude_dirs=jail.INSTRUCTION_FILE_OVERLAY,
        )
    except Exception:
        pass


def _trace(store, job, event_type, payload):
    try:
        traces.writer_for(store.db_path).append(
            job.dispatch_id, job.lease_epoch, event_type, payload
        )
    except Exception:
        pass


def _fail_turn(store, job, error, retryable, sweep_ctx=None):
    _trace(store, job, "message", {
        "kind": "failed", "error": str(error), "retryable": retryable,
    })
    outcome = queue.fail_job(
        store, job.id, job.lease_epoch, error, retryable=retryable
    )
    if outcome == "requeued":
        _set_dispatch_status(store, job.dispatch_id, "QUEUED")
    elif outcome in ("FAILED", "DEAD"):
        _set_dispatch_status(store, job.dispatch_id, outcome)
        _sweep_after_terminal(store, job, sweep_ctx)


def _fail_turn_from_exception(store, job, exc, sweep_ctx=None):
    retryable = not isinstance(exc, _PERMANENT_ERRORS)
    error = "%s: %s" % (type(exc).__name__, exc)
    _fail_turn(store, job, error, retryable=retryable, sweep_ctx=sweep_ctx)


def _set_dispatch_status(store, dispatch_id, status, result=None):
    with store.transaction() as cur:
        cur.execute(
            "UPDATE dispatches SET status=?, result=COALESCE(?, result), "
            "updated_at=? WHERE id=? "
            "AND status NOT IN ('SUCCEEDED','FAILED','CANCELLED','DEAD')",
            (status, result, now_iso(), dispatch_id),
        )
