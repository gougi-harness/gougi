# SPDX-License-Identifier: Apache-2.0
"""Operator decisions on failed turns (Console 承認/差し戻し,
wired 2026-12-08 at the user's direction).

The Console lists a case's FAILED/DEAD dispatches under 判断待ち.
Two operator actions, issued as /harness commands posted by the
operator from the Console (or typed in the room):

- retry (差し戻し): recreate the failed turn and run it again. The
  orchestration pointer that named the dead dispatch (work list,
  draft, finalize, delivery) is re-pointed at the new dispatch; a
  consultation is simply re-issued to the same target. A BLOCKED
  case reopens so the state machine picks the new turn up.
- accept (承認): record the dispatch in the case's accepted set.
  Orchestration treats an accepted failure as settled and advances
  past it (work proceeds to delivery, an accepted draft divides
  without a draft, an accepted finalize/delivery closes the case).

Both run outside the command transaction (the gate reads committed
case state), mirroring the cancel_case action pattern.
"""
import json

from . import control, engine, orchestrate, seats

_RETRY_ORDINAL_BASE = 900


def _role_of(store, case_id, dispatch_id):
    """Which orchestration pointer names this dispatch, if any."""
    work = orchestrate._kv_get(
        store, orchestrate._kv_key(case_id, "work")) or []
    if dispatch_id in work:
        return "work", work.index(dispatch_id)
    for key in ("draft", "finalize", "delivery"):
        if orchestrate._kv_get(
                store, orchestrate._kv_key(case_id, key)) == dispatch_id:
            return key, None
    return None, None


def _is_delivery_incomplete(store, case_id, dispatch_id):
    """True when the case is blocked on this dispatch's own
    【未完成】 delivery judgement. The Console has offered
    accept/retry on that dispatch since 2026-12-09, but both
    actions only accepted FAILED/DEAD dispatches, so the buttons
    silently did nothing and the case could not be resumed
    (measured 2026-12-12, a production case)."""
    row = store.scalar(
        "SELECT status, state_reason FROM cases WHERE id=?",
        (case_id,))
    if not row or row[0] != "BLOCKED" or row[1] != "delivery_incomplete":
        return False
    role, _index = _role_of(store, case_id, dispatch_id)
    return role == "delivery"


def _reopen_if_blocked(store, case_id):
    row = store.scalar(
        "SELECT status FROM cases WHERE id=?", (case_id,))
    if row and row[0] == "BLOCKED":
        with store.transaction() as cur:
            cur.execute(
                "UPDATE cases SET status='OPEN', state_reason=NULL "
                "WHERE id=?", (case_id,))


def _retry_count(store, dispatch_id):
    row = store.scalar(
        "SELECT value FROM idempotency WHERE key=?",
        ("retries:" + dispatch_id,))
    try:
        return int(row[0]) if row and row[0] else 0
    except (TypeError, ValueError):
        return 0


def _bump_retry_count(store, dispatch_id):
    with store.transaction() as cur:
        cur.execute(
            "INSERT INTO idempotency (key,value) VALUES (?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            ("retries:" + dispatch_id,
             str(_retry_count(store, dispatch_id) + 1)))


def retry_dispatch(store, dispatch_id):
    """Recreate a FAILED/DEAD dispatch and re-point its role.

    Returns the new dispatch id, or None when the dispatch is not
    in a retryable state. Never raises.
    """
    try:
        row = store.scalar(
            "SELECT case_id, source_turn_id, input_ref, status "
            "FROM dispatches WHERE id=?", (dispatch_id,))
        if row is None:
            return None
        case_id, source_turn_id, input_ref, status = row
        send_back = status == "SUCCEEDED" and _is_delivery_incomplete(
            store, case_id, dispatch_id)
        if status not in ("FAILED", "DEAD") and not send_back:
            return None
        try:
            snapshot = json.loads(input_ref or "{}")
        except (TypeError, ValueError):
            return None
        if snapshot.get("conversation"):
            # Conversation turns self-recover by skipping (design
            # 2026-12-09 sec.4.2/5.2); an operator retry would
            # inject a dispatch outside the round-robin order.
            return None
        resident_name = snapshot.get("resident")
        if not resident_name:
            return None
        role, index = _role_of(store, case_id, dispatch_id)
        instruction = snapshot.get("instruction") or ""
        if send_back:
            # A send-back is not a re-judgement of the same work:
            # the assignee must close the gaps its own 【未完成】
            # judgement named (and any operator supplements added
            # while blocked), then deliver. Without this the new
            # turn would simply judge the unchanged work again.
            judgement = orchestrate._dispatch_result_text(
                store, dispatch_id) or ""
            feed = orchestrate._kv_get(
                store, orchestrate._kv_key(case_id, "work_feed")) or {}
            supplements = [
                str(s.get("text") or "")
                for s in (feed.get("supplements") or [])
                if isinstance(s, dict) and not s.get("cancelled")
                and str(s.get("text") or "").strip()]
            instruction += (
                "\n\n【差し戻し】運営者がこの案件を差し戻しました。"
                "前回の【未完成】判定で挙げた不足を、まず自分で"
                "埋めてください（必要なら成果物を修正・追加し、"
                "実行して確認すること）。不足が解消したら、"
                "通常の納品形式で報告してください。解消できない"
                "場合のみ、改めて【未完成】として理由を具体的に"
                "述べてください。\n\n【前回の未完成判定】\n"
                + judgement[:6000])
            if supplements:
                instruction += (
                    "\n\n【停止中に運営者が追加した指示】\n"
                    + "\n".join("- " + s for s in supplements))
            snapshot = dict(snapshot, instruction=instruction)
        _reopen_if_blocked(store, case_id)
        ordinal = _RETRY_ORDINAL_BASE + _retry_count(store, dispatch_id)
        new_id = control.gated_create_dispatch(
            store, case_id=case_id,
            source_turn_id=dispatch_id, ordinal=ordinal,
            target_resident=resident_name,
            instruction=instruction,
            input_ref=seats.dispatch_snapshot(snapshot, resident_name),
            kind="phase")
        if new_id is None:
            return None
        _bump_retry_count(store, dispatch_id)
        with store.transaction() as cur:
            if role == "work":
                work = orchestrate._kv_get(
                    store, orchestrate._kv_key(case_id, "work")) or []
                if index is not None and index < len(work):
                    work[index] = new_id
                    orchestrate._kv_set(
                        cur, orchestrate._kv_key(case_id, "work"), work)
            elif role in ("draft", "finalize", "delivery"):
                orchestrate._kv_set(
                    cur, orchestrate._kv_key(case_id, role), new_id)
            engine.record_event(cur, "decision_retry", {
                "case_id": case_id, "dispatch_id": dispatch_id,
                "new_dispatch_id": new_id, "role": role})
        return new_id
    except Exception:
        return None


def accepted_ids(store, case_id):
    """The case's operator-accepted dispatch ids (a set)."""
    raw = orchestrate._kv_get(
        store, orchestrate._kv_key(case_id, "accepted")) or []
    return set(raw) if isinstance(raw, list) else set()


def accept_dispatch(store, dispatch_id):
    """Record a FAILED/DEAD dispatch as operator-accepted.

    Returns True when recorded. Never raises.
    """
    try:
        row = store.scalar(
            "SELECT case_id, status, input_ref FROM dispatches "
            "WHERE id=?", (dispatch_id,))
        if row is None:
            return False
        case_id, status, input_ref = row
        if status not in ("FAILED", "DEAD") and not (
                status == "SUCCEEDED" and _is_delivery_incomplete(
                    store, case_id, dispatch_id)):
            return False
        try:
            snapshot = json.loads(input_ref or "{}")
        except (TypeError, ValueError):
            snapshot = {}
        if isinstance(snapshot, dict) and snapshot.get("conversation"):
            # Conversation turns are never operator-accepted: the
            # conversation absorbs failures itself (design 5.2).
            return False
        _reopen_if_blocked(store, case_id)
        with store.transaction() as cur:
            accepted = list(accepted_ids(store, case_id))
            if dispatch_id not in accepted:
                accepted.append(dispatch_id)
                orchestrate._kv_set(
                    cur, orchestrate._kv_key(case_id, "accepted"),
                    accepted)
            engine.record_event(cur, "decision_accept", {
                "case_id": case_id, "dispatch_id": dispatch_id})
        return True
    except Exception:
        return False


def officer_dispatch(store, case_id, kind):
    """Ask the valve seat (draft/final) on an existing case.

    Reopens a DONE/BLOCKED case so the dispatch runs attached to
    it; the Console previously posted a thread-reply mention,
    which the inbox reroutes to a brand-new case once the case
    is DONE (2026-12-13, a production case).
    Returns the new dispatch id or None. Never raises.
    """
    try:
        orch = orchestrate._kv_get(
            store, orchestrate._kv_key(case_id, "orch")) or {}
        instruction = (
            "次の議題について、最初の成果物プロトタイプを作成してください。"
            if kind == "draft" else
            "この議題の最終整形（デバッグ＋リファクタ）をお願いします。")
        agenda = orch.get("instruction") or ""
        if agenda:
            instruction += "\n\n【議題】\n" + agenda
        with store.transaction() as cur:
            cur.execute(
                "UPDATE cases SET status='OPEN', state_reason=NULL "
                "WHERE id=? AND status IN ('DONE','BLOCKED')",
                (case_id,))
        snapshot = {
            "resident": orchestrate.VALVE_SEAT, "instruction": instruction,
            "channel_id": orch.get("channel_id"),
            "thread_root_id": orch.get("post_id"),
            "effort_tier": "max",
        }
        ordinal = 950 + _retry_count(store, "officer:" + case_id)
        new_id = control.gated_create_dispatch(
            store, case_id=case_id,
            source_turn_id="officer:" + case_id + ":" + str(ordinal),
            ordinal=ordinal, target_resident=orchestrate.VALVE_SEAT,
            instruction=instruction,
            input_ref=seats.dispatch_snapshot(snapshot, orchestrate.VALVE_SEAT),
            kind="phase")
        if new_id:
            _bump_retry_count(store, "officer:" + case_id)
        return new_id
    except Exception:
        return None
