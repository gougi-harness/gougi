# SPDX-License-Identifier: Apache-2.0
"""Transactional outbox enqueueing and Mattermost delivery reconciliation.

Step 3 rewrite (contract-compatible with harness.outbox):
- Preserves enqueue() idempotency via render_key, 12k-char truncation guard,
  registry-only attachments, CancelledCaseError, claim_row/unclaim_row for
  turn rows, after_post crash-point hook, promote_root/consult_root case_root
  recording, and per-row flush isolation.
- Fixes:
  1. Bounded LRU _ROOT_CACHE (max 512 entries) instead of unbounded dict
     (prevents long-running RSS growth on the 7.8 GB VM).
  2. _true_root_id() no longer permanently caches root_id on transient
     get_post() failures.
  3. _flush_one() resolves client_for(resident) once instead of twice.
  4. _reconcile_or_post() releases turn claim on BaseException as well as
     Exception so an interrupted post never leaves a turn row stuck sent=1.
"""
from collections import OrderedDict
import json
import os
import threading
import time
import uuid

from . import settings, transport, registry
from .store import now_iso


_RECENT_POST_LIMIT = 200
_MAX_MESSAGE_CHARS = 12000
_ROOT_CACHE_MAX = 512
_FLUSH_LOCK = threading.Lock()
# Poison-row backoff (audit #27), kept in the row's props JSON so no
# schema change is needed: exponential delay between flush attempts and
# a dead-letter cap after which the row is skipped (sent stays 0).
_FLUSH_BACKOFF_BASE_S = 5.0
_FLUSH_BACKOFF_MAX_S = 3600.0
_FLUSH_MAX_FAILURES = 12
CRASH_POINT_ENV = "GOUGI_CRASH_POINT"

_ROOT_CACHE = OrderedDict()


class CancelledCaseError(RuntimeError):
    """Delivery was attempted for a case that has been cancelled."""


def _render_key_parts(render_key):
    if not isinstance(render_key, (tuple, list)) or len(render_key) != 3:
        raise ValueError("render_key must be (record_type, record_id, revision)")
    record_type, record_id, revision = render_key
    if not isinstance(record_type, str) or not record_type:
        raise ValueError("render_key record_type must not be empty")
    if (isinstance(record_id, bool)
            or not isinstance(record_id, (str, int)) or not str(record_id)):
        raise ValueError("render_key record_id must not be empty")
    if isinstance(revision, bool) or not isinstance(revision, (str, int)):
        raise ValueError("render_key revision must be a string or integer")
    return [record_type, str(record_id), revision]


def _render_key_value(parts):
    return json.dumps(parts, ensure_ascii=False, separators=(",", ":"))


def _outbox_key(parts):
    return "outbox:" + _render_key_value(parts)


def _resident_name(resident):
    if resident is None:
        return settings.DEFAULT_SEAT
    if not isinstance(resident, str):
        raise ValueError("unknown resident for outbox delivery")
    if resident == settings.DEFAULT_SEAT:
        return resident
    residents = transport.resident_users()
    if resident in residents:
        return resident
    for name, user_id in residents.items():
        if resident == user_id:
            return name
    raise ValueError("unknown resident for outbox delivery")


def enqueue(store, *, case_id, dispatch_id, channel_id, kind, payload,
            render_key):
    """Persist a message exactly once for its stable render key."""
    parts = _render_key_parts(render_key)
    if not isinstance(payload, (dict, str)):
        raise TypeError("payload must be a mapping or message string")
    data = {"message": payload} if isinstance(payload, str) else dict(payload)
    message = data.get("message", data.get("text"))
    if not isinstance(message, str):
        raise ValueError("outbox payload must contain a message string")
    if len(message) > _MAX_MESSAGE_CHARS:
        message = (
            message[:_MAX_MESSAGE_CHARS]
            + "\n\n…（長文のため切り詰め。全量は案件記録にあります）"
        )
    if not isinstance(channel_id, str) or not channel_id:
        raise ValueError("channel_id must not be empty")
    if not isinstance(kind, str) or not kind:
        raise ValueError("kind must not be empty")

    props = data.get("props")
    if props is None:
        props = {}
    if not isinstance(props, dict):
        raise TypeError("payload props must be a mapping")
    props = dict(props)
    props.pop("_harness_root_id", None)
    props.pop("_harness_resident", None)
    props.pop("_harness_registry_ids", None)
    props["render_key"] = parts
    root_id = data.get("root_id") or data.get("thread_root_id")
    if root_id:
        props["_harness_root_id"] = str(root_id)
    registry_ids = data.get("registry_ids")
    if registry_ids is not None:
        if (not isinstance(registry_ids, (list, tuple))
                or not all(isinstance(r, str) and r for r in registry_ids)):
            raise TypeError(
                "payload registry_ids must be a list of non-empty strings"
            )
        props["_harness_registry_ids"] = list(registry_ids)

    key = _outbox_key(parts)
    with store.transaction() as cur:
        if case_id:
            status_row = cur.execute(
                "SELECT status FROM cases WHERE id=?", (case_id,)
            ).fetchone()
            if status_row and status_row[0] == "CANCELLED":
                raise CancelledCaseError(
                    "case %s is cancelled; dropping outbox message" % case_id
                )
        row = cur.execute(
            "SELECT value FROM idempotency WHERE key=?", (key,)
        ).fetchone()
        if row:
            return row[0]
        resident = data.get("resident")
        if resident is None and dispatch_id:
            row = cur.execute(
                "SELECT target_user_id FROM dispatches WHERE id=?",
                (dispatch_id,),
            ).fetchone()
            if row:
                resident = row[0]
        resident = _resident_name(resident)
        props["_harness_resident"] = resident
        outbox_id = uuid.uuid4().hex
        now = now_iso()
        cur.execute(
            "INSERT INTO outbox "
            "(id,case_id,record_type,record_id,dispatch_id,channel_id,message,props,created_at) "
            "VALUES (?,?,?,?,?,?,?,?,?)",
            (
                outbox_id, case_id, str(kind), parts[1], dispatch_id,
                channel_id, message,
                json.dumps(props, ensure_ascii=False, separators=(",", ":")),
                now,
            ),
        )
        cur.execute(
            "INSERT INTO idempotency (key,value) VALUES (?,?)",
            (key, outbox_id),
        )
        return outbox_id


def attach_registry_files(store, client, channel_id, registry_ids):
    """Resolve each registry row id to its stored_path and upload to Mattermost."""
    file_ids = []
    for registry_id in registry_ids:
        row = registry.get(store, registry_id)
        file_ids.append(client.upload_file(channel_id, row["stored_path"]))
    return file_ids


def _expected_user_id(resident, client):
    user_id = getattr(client, "user_id", None)
    if user_id:
        return user_id
    return transport.resident_user_id(resident)


def _matching_post(posts, *, channel_id, render_key, expected_user_id):
    expected_key = _render_key_value(render_key)
    for post in posts:
        if post.get("channel_id") != channel_id:
            continue
        props = post.get("props")
        if not isinstance(props, dict):
            continue
        found_key = props.get("render_key")
        try:
            key_matches = _render_key_value(_render_key_parts(found_key)) == expected_key
        except (TypeError, ValueError):
            key_matches = found_key == expected_key
        if key_matches:
            if post.get("user_id") == expected_user_id and post.get("id"):
                return post
    return None


def _record_sent(store, outbox_id, post_id):
    with store.transaction() as cur:
        cur.execute(
            "UPDATE outbox SET sent=1 WHERE id=? AND sent=0", (outbox_id,)
        )
        cur.execute(
            "INSERT INTO idempotency (key,value) VALUES (?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            ("outbox_post:" + outbox_id, str(post_id)),
        )
        row = cur.execute(
            "SELECT record_type, record_id FROM outbox WHERE id=?",
            (outbox_id,),
        ).fetchone()
        if row and row[0] in ("promote_root", "consult_root") and row[1]:
            cur.execute(
                "INSERT INTO idempotency (key,value) VALUES (?,?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                ("case_root:" + str(post_id), json.dumps(str(row[1]))),
            )


def claim_row(store, outbox_id):
    """Atomically claim delivery of a pending outbox row."""
    with store.transaction() as cur:
        cursor = cur.execute(
            "UPDATE outbox SET sent=1 WHERE id=? AND sent=0",
            (outbox_id,),
        )
        return cursor.rowcount == 1


def unclaim_row(store, outbox_id):
    """Release a claim whose post never landed."""
    with store.transaction() as cur:
        cur.execute(
            "UPDATE outbox SET sent=0 WHERE id=? AND sent=1",
            (outbox_id,),
        )


def _record_flush_failure(store, outbox_id, encoded_props, error):
    """Bookkeep a per-row flush failure in the row's props."""
    try:
        props = json.loads(encoded_props)
    except (TypeError, ValueError):
        props = {}
    failures = int(props.get("_flush_failures", 0)) + 1
    props["_flush_failures"] = failures
    props["_flush_error"] = str(error)[:200]
    if failures >= _FLUSH_MAX_FAILURES:
        props["_flush_dead"] = True
        props.pop("_flush_next_attempt_at", None)
    else:
        delay = min(
            _FLUSH_BACKOFF_MAX_S,
            _FLUSH_BACKOFF_BASE_S * (2.0 ** (failures - 1)),
        )
        props["_flush_next_attempt_at"] = time.time() + delay
    with store.transaction() as cur:
        cur.execute(
            "UPDATE outbox SET props=? WHERE id=? AND sent=0",
            (json.dumps(props, ensure_ascii=False), outbox_id),
        )


def _post_new_message(store, client, channel_id, message, root_id, props,
                      registry_ids):
    file_ids = None
    if registry_ids:
        file_ids = attach_registry_files(
            store, client, channel_id, registry_ids
        )
    if file_ids:
        return client.post_message(
            channel_id, message, root_id=root_id, props=props,
            file_ids=file_ids,
        )
    return client.post_message(
        channel_id, message, root_id=root_id, props=props
    )


def _reconcile_or_post(store, client, *, outbox_id, channel_id, message,
                       render_key, resident, kind, root_id, props,
                       registry_ids):
    recent = client.recent_posts(channel_id, _RECENT_POST_LIMIT)
    existing = _matching_post(
        recent, channel_id=channel_id, render_key=render_key,
        expected_user_id=_expected_user_id(resident, client),
    )
    if existing:
        post_id = existing["id"]
        if existing.get("message") != message:
            try:
                client.edit_message(post_id, message)
            except Exception:
                pass
        return post_id

    claimed = kind != "turn" or claim_row(store, outbox_id)
    if not claimed:
        return None
    try:
        post_id = _post_new_message(
            store, client, channel_id, message, root_id, props, registry_ids
        )
    except BaseException:
        if kind == "turn":
            unclaim_row(store, outbox_id)
        raise
    if not post_id:
        if kind == "turn":
            unclaim_row(store, outbox_id)
        raise RuntimeError("Mattermost post did not return an ID")
    return post_id


def _cache_root(root_id, resolved):
    _ROOT_CACHE[root_id] = resolved
    _ROOT_CACHE.move_to_end(root_id)
    while len(_ROOT_CACHE) > _ROOT_CACHE_MAX:
        _ROOT_CACHE.popitem(last=False)


def _true_root_id(client, root_id):
    """Resolve a thread-reply id to its thread root (bounded LRU cache)."""
    if not root_id:
        return root_id
    if root_id in _ROOT_CACHE:
        _ROOT_CACHE.move_to_end(root_id)
        return _ROOT_CACHE[root_id]
    try:
        post = client.get_post(root_id)
    except Exception:
        return root_id
    resolved = (
        post["root_id"]
        if isinstance(post, dict) and post.get("root_id")
        else root_id
    )
    _cache_root(root_id, resolved)
    return resolved


def _flush_one(store, client_for, row):
    (outbox_id, channel_id, message, encoded_props, kind, _record_id,
     _dispatch_id) = row
    props = json.loads(encoded_props)
    render_key = _render_key_parts(props["render_key"])
    resident = props.pop("_harness_resident", settings.DEFAULT_SEAT)
    for bookkeeping in ("_flush_failures", "_flush_error",
                        "_flush_next_attempt_at", "_flush_dead"):
        props.pop(bookkeeping, None)
    root_id = props.pop("_harness_root_id", None)
    registry_ids = props.pop("_harness_registry_ids", None)
    client = client_for(resident)
    root_id = _true_root_id(client, root_id)
    post_id = _reconcile_or_post(
        store, client, outbox_id=outbox_id, channel_id=channel_id,
        message=message, render_key=render_key, resident=resident, kind=kind,
        root_id=root_id, props=props, registry_ids=registry_ids,
    )
    if post_id is None:
        return
    if os.environ.get(CRASH_POINT_ENV) == "after_post":
        os._exit(70)
    _record_sent(store, outbox_id, post_id)


def _flush_pending(store, client_for):
    pending = store.fetchall(
        "SELECT id,channel_id,message,props,record_type,record_id,dispatch_id "
        "FROM outbox WHERE sent=0 ORDER BY created_at,rowid"
    )
    completed = 0
    now = time.time()
    for row in pending:
        try:
            row_props = json.loads(row[3])
        except (TypeError, ValueError):
            row_props = {}
        if isinstance(row_props, dict):
            if row_props.get("_flush_dead"):
                continue
            next_attempt = row_props.get("_flush_next_attempt_at")
            if isinstance(next_attempt, (int, float)) \
                    and next_attempt > now:
                continue
        try:
            _flush_one(store, client_for, row)
            completed += 1
        except Exception as exc:  # noqa: BLE001 - per-row isolation
            _record_flush_failure(store, row[0], row[3], exc)
    return completed


def flush_once(store, client_for):
    """Send pending messages once, serializing in-process flush attempts."""
    with _FLUSH_LOCK:
        return _flush_pending(store, client_for)
