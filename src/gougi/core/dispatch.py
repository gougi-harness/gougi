# SPDX-License-Identifier: Apache-2.0
"""Idempotent dispatch creation and turn-job enqueueing."""
import json
import uuid

from .store import now_iso


def _idempotency_key(source_turn_id, ordinal):
    return "dispatch:" + json.dumps([str(source_turn_id), int(ordinal)],
                                     separators=(",", ":"), ensure_ascii=False)


def _snapshot(input_ref, instruction):
    if isinstance(input_ref, str):
        try:
            value = json.loads(input_ref)
        except json.JSONDecodeError:
            raise ValueError("input_ref must be a JSON snapshot") from None
    elif isinstance(input_ref, dict):
        value = dict(input_ref)
    else:
        raise TypeError("input_ref must be a mapping or JSON object")
    value.setdefault("instruction", instruction)
    missing = {"thread_root_id", "until_post_id", "instruction"} - value.keys()
    if missing:
        raise ValueError("input_ref is missing required snapshot fields")
    if not isinstance(value["instruction"], str) or not value["instruction"].strip():
        raise ValueError("dispatch instruction must not be empty")
    return value


# Host-injected seat -> transport user id resolver.
_user_id_resolver = None


def _resolve_user_id(seat):
    if _user_id_resolver is not None:
        return _user_id_resolver(seat)
    from . import transport
    return transport.resident_user_id(seat)


def _create_dispatch(cur, *, case_id, source_turn_id, ordinal,
                     target_resident, instruction, input_ref):
    key = _idempotency_key(source_turn_id, ordinal)
    row = cur.execute("SELECT value FROM idempotency WHERE key=?", (key,)).fetchone()
    if row:
        return row[0]

    target_user_id = _resolve_user_id(target_resident)
    snapshot = _snapshot(input_ref, instruction)
    dispatch_id = uuid.uuid4().hex
    job_id = uuid.uuid4().hex
    now = now_iso()
    cur.execute(
        "INSERT INTO dispatches "
        "(id,case_id,source_turn_id,target_user_id,input_ref,status,created_at,updated_at) "
        "VALUES (?,?,?,?,?,?,?,?)",
        (dispatch_id, case_id, str(source_turn_id), target_user_id,
         json.dumps(snapshot, ensure_ascii=False, separators=(",", ":")),
         "QUEUED", now, now))
    cur.execute(
        "INSERT INTO jobs "
        "(id,dispatch_id,job_type,status,recovery_mode,created_at,updated_at) "
        "VALUES (?,?,?,?,?,?,?)",
        (job_id, dispatch_id, "turn", "QUEUED", "restart", now, now))
    cur.execute("INSERT INTO idempotency (key,value) VALUES (?,?)",
                (key, dispatch_id))
    return dispatch_id


def create_dispatch(store, *, case_id, source_turn_id, ordinal, target_resident,
                    instruction, input_ref, _cur=None):
    """Create one dispatch and its queued ``turn`` job exactly once.

    ``_cur`` is an internal transaction hook used by inbox processing so that
    the incoming post, case, dispatch, and job commit atomically.
    """
    args = dict(case_id=case_id, source_turn_id=source_turn_id,
                ordinal=ordinal, target_resident=target_resident,
                instruction=instruction, input_ref=input_ref)
    if _cur is not None:
        return _create_dispatch(_cur, **args)
    with store.transaction() as cur:
        return _create_dispatch(cur, **args)