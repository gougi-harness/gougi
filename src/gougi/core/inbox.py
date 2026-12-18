# SPDX-License-Identifier: Apache-2.0
"""Mattermost inbox catch-up and structured resident summons.

Step 3 rewrite (contract-compatible with harness.inbox):
- Preserves catch_up() cursor overlap, bot/system_ post filtering,
  attachment downloading into shared workspace attachments/<post_id>/,
  promote reply handling, conversation interjections, work reply routing
  (absorb / guide / reroute / correct_last), and intake/kickoff dispatch.
- Fixes:
  1. process_inbox() filters already-processed rows in SQL via NOT EXISTS
     against idempotency('inbox_processed:' || mm_post_id) instead of
     opening a BEGIN IMMEDIATE write transaction for every historical post
     on every runner cycle (O(total_posts) -> O(new_posts)).
  2. _attachments_root() delegates to settings.shared_workspace() (single
     source of truth, same default path).
  3. _attachment_block() also enforces _MAX_ATTACHMENT_BYTES on actual
     downloaded bytes and writes files atomically via .tmp + os.replace().
"""
import hashlib
import json
import os
import re
import threading
import uuid

from . import settings, control, engine, transport, seats
from .store import now_iso


_CURSOR_OVERLAP_MS = 1000
_TERMINAL_CASE_STATUSES = ("DONE", "CANCELLED", "FAILED")
_MENTION_TOKEN = re.compile(r"@([A-Za-z0-9_\-\.]+)")

_ATTACHMENTS_SUBDIR = "attachments"
_MAX_ATTACHMENT_BYTES = 20 * 1024 * 1024
# Serializes process_inbox callers (not workers): attachment downloads
# now happen outside the DB transaction (audit #24), and this lock keeps
# two inbox sweeps from downloading / processing the same post twice.
_PROCESS_LOCK = threading.RLock()

_CONV_STOP_PHRASES = {
    "終了", "止めて", "ストップ", "もういい", "終わり", "おわり",
    "やめて", "stop", "終了して", "止めてください",
}


def _post_storage_key(post_id):
    return "inbox_post:" + str(post_id)


def _attachments_root():
    if hasattr(config, "shared_workspace"):
        return settings.shared_workspace()
    return settings.shared_workspace()


def _download_client():
    return transport.client_for_resident("harness")


def _safe_filename(name, fallback):
    base = os.path.basename(str(name or "")).replace("\x00", "").strip()
    return base if base and base not in (".", "..") else fallback


def _write_atomic_bytes(path, data):
    tmp_path = "%s.tmp-%s" % (path, uuid.uuid4().hex)
    try:
        with open(tmp_path, "wb") as handle:
            handle.write(data)
        os.replace(tmp_path, path)
    except BaseException:
        try:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)
        except OSError:
            pass
        raise


def _attachment_block(post):
    """Download the post's attachments; return the instruction block or ''."""
    file_ids = post.get("file_ids") or []
    if not file_ids:
        return ""
    dest_dir = os.path.join(
        _attachments_root(), _ATTACHMENTS_SUBDIR,
        str(post.get("id") or "unknown"),
    )
    lines = [
        "【添付ファイル】この投稿には添付があります。"
        "共有ワークスペースに保存しました。必要なら読み込んでください:"
    ]
    try:
        client = _download_client()
    except Exception:
        client = None
    for index, file_id in enumerate(file_ids):
        label = str(file_id)
        try:
            if client is None:
                raise RuntimeError("download client unavailable")
            info = client.file_info(file_id)
            name = _safe_filename(
                info.get("name"), "attachment-%d" % (index + 1)
            )
            label = name
            declared_size = int(info.get("size") or 0)
            if declared_size > _MAX_ATTACHMENT_BYTES:
                lines.append(
                    "- %s: サイズ上限（%d バイト）のため保存しませんでした"
                    % (name, declared_size)
                )
                continue
            data = client.download_file(file_id)
            if len(data) > _MAX_ATTACHMENT_BYTES:
                lines.append(
                    "- %s: サイズ上限（%d バイト）のため保存しませんでした"
                    % (name, len(data))
                )
                continue
            os.makedirs(dest_dir, exist_ok=True)
            path = os.path.join(dest_dir, name)
            stem, ext = os.path.splitext(name)
            suffix = 2
            while os.path.exists(path):
                path = os.path.join(dest_dir, "%s-%d%s" % (stem, suffix, ext))
                suffix += 1
            _write_atomic_bytes(path, data)
            lines.append("- %s（%d バイト）" % (path, len(data)))
        except Exception as exc:  # noqa: BLE001 - degrade to a note
            lines.append(
                "- %s: 保存に失敗しました（%s）" % (label, str(exc)[:80])
            )
    return "\n".join(lines)


def _post_timestamp(post):
    try:
        return max(0, int(post.get("create_at", 0)))
    except (TypeError, ValueError):
        return 0


def catch_up(store, client, channel_id):
    """Fetch posts since the saved channel cursor and store each post once."""
    row = store.scalar(
        "SELECT cursor FROM channel_cursors WHERE channel_id=?",
        (channel_id,),
    )
    previous_cursor = int(row[0]) if row else 0
    since_ms = max(0, previous_cursor - _CURSOR_OVERLAP_MS)
    posts = client.channel_posts_since(channel_id, since_ms)
    posts = sorted(
        posts,
        key=lambda post: (_post_timestamp(post), str(post.get("id", ""))),
    )
    bot_ids = transport.all_bot_user_ids()
    inserted = 0
    latest = previous_cursor

    with store.transaction() as cur:
        for post in posts:
            post_id = post.get("id")
            if not post_id or post.get("channel_id", channel_id) != channel_id:
                continue
            timestamp = _post_timestamp(post)
            latest = max(latest, timestamp)
            if post.get("user_id") in bot_ids:
                continue
            if str(post.get("type") or "").startswith("system_"):
                continue
            result = cur.execute(
                "INSERT OR IGNORE INTO inbox "
                "(mm_post_id,channel_id,cursor,fetched_at) VALUES (?,?,?,?)",
                (str(post_id), channel_id, str(timestamp), now_iso()),
            )
            if result.rowcount:
                cur.execute(
                    "INSERT OR IGNORE INTO idempotency (key,value) VALUES (?,?)",
                    (
                        _post_storage_key(post_id),
                        json.dumps(
                            post, ensure_ascii=False, separators=(",", ":")
                        ),
                    ),
                )
                inserted += 1
        if latest > previous_cursor:
            cur.execute(
                "INSERT INTO channel_cursors (channel_id,cursor) VALUES (?,?) "
                "ON CONFLICT(channel_id) DO UPDATE SET cursor=excluded.cursor",
                (channel_id, str(latest)),
            )
    return inserted


def _append_unique_resident(result, resident):
    if resident and resident not in result:
        result.append(resident)


def _resolve_post_mentions(post):
    """Return resolved residents and whether the post contains a mention."""
    metadata = post.get("metadata") or {}
    mentions = metadata.get("mentions") if isinstance(metadata, dict) else None
    has_metadata_mention = bool(mentions)
    if not isinstance(mentions, list):
        mentions = []
    residents_map = transport.resident_users()
    by_id = {user_id: name for name, user_id in residents_map.items()}
    targets = []
    for user_id in mentions:
        _append_unique_resident(targets, by_id.get(user_id))

    message = post.get("message")
    text_mentions = (
        list(_MENTION_TOKEN.finditer(message))
        if isinstance(message, str)
        else []
    )
    if not targets:
        for match in text_mentions:
            _append_unique_resident(targets, seats.resolve(match.group(1)))
    return targets, has_metadata_mention or bool(text_mentions)


def _case_id(channel_id, post_id):
    digest = hashlib.sha256((channel_id + "\0" + str(post_id)).encode("utf-8"))
    return "case-" + digest.hexdigest()


def _mark_processed(cur, marker, outcome):
    cur.execute(
        "INSERT INTO idempotency (key,value) VALUES (?,?)",
        (marker, outcome),
    )


def _is_unaddressed_agenda(post, targets, message, has_mention):
    return (
        not targets
        and not post.get("root_id")
        and not has_mention
        and isinstance(message, str)
        and bool(message.strip())
    )


def _post_message(post):
    message = post.get("message") or ""
    return message if isinstance(message, str) else ""


def _seat_instruction(post, message, attachment_block=None):
    if not post.get("file_ids"):
        return message
    block = (
        attachment_block if attachment_block is not None
        else _attachment_block(post)
    )
    if not block:
        return message
    post["_attachment_block"] = block
    return (message + "\n\n" + block).strip() if message.strip() else block


def _create_case(cur, channel_id, post_id, post, user_id, message):
    case_id = _case_id(channel_id, post_id)
    now = now_iso()
    thread_root_id = post.get("root_id") or post_id
    if post.get("root_id"):
        parent_case = _case_id(channel_id, post["root_id"])
        parent_row = cur.execute(
            "SELECT status FROM cases WHERE id=?", (parent_case,)
        ).fetchone()
        parent_status = parent_row[0] if parent_row else None
        if parent_status in _TERMINAL_CASE_STATUSES:
            engine.record_event(cur, "late_reply", {
                "post_id": post_id,
                "channel_id": channel_id,
                "finished_case_id": parent_case,
                "finished_status": parent_status,
                "new_case_id": case_id,
            })
    cur.execute(
        "INSERT OR IGNORE INTO cases "
        "(id,root_id,owner_user_id,status,created_at,updated_at) "
        "VALUES (?,?,?,?,?,?)",
        (case_id, case_id, user_id, "OPEN", now, now),
    )
    snapshot = {
        "thread_root_id": thread_root_id,
        "until_post_id": post_id,
        "instruction": message,
        "channel_id": channel_id,
    }
    return case_id, snapshot


def _route_post(store, cur, case_id, post_id, post, targets, message,
                snapshot):
    if not targets:
        from . import orchestrate
        orchestrate.kickoff(store, cur, case_id, post)
        return

    from . import triage
    mode, _why = triage.classify(message, nominees=targets)
    if mode == "conversation":
        from . import orchestrate
        orchestrate.kickoff(store, cur, case_id, post, nominees=targets)
        return
    if mode == "work" and (len(targets) >= 2 or len(message) >= 200):
        from . import orchestrate
        orchestrate.kickoff(store, cur, case_id, post, nominees=targets)
        return

    for ordinal, resident in enumerate(targets):
        control.gated_create_dispatch(
            store, case_id=case_id, source_turn_id=post_id,
            ordinal=ordinal, target_resident=resident,
            instruction=snapshot.get("instruction") or message,
            input_ref=seats.dispatch_snapshot(snapshot, resident),
            kind="intake", _cur=cur,
        )


def _kv_read(cur, key):
    row = cur.execute(
        "SELECT value FROM idempotency WHERE key=?", (key,)
    ).fetchone()
    if not row:
        return None
    try:
        return json.loads(row[0])
    except (TypeError, ValueError):
        return None


def _kv_write(cur, key, value):
    cur.execute(
        "INSERT INTO idempotency (key,value) VALUES (?,?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (key, json.dumps(value, ensure_ascii=False, separators=(",", ":"))),
    )


def _is_stop_phrase(message):
    """Short whole-text stop instruction for an OPEN conversation."""
    text = (message or "").strip().rstrip("。！!．. ")
    if len(text) > 12:
        return False
    return text in _CONV_STOP_PHRASES or text.lower() == "stop"


def _absorb_interjection(cur, case_id, post, message, targets):
    """Record a user thread reply into an OPEN conversation case."""
    from . import triage
    feed = _kv_read(cur, "conv_feed:" + case_id) or {}
    entries = feed.get("interjections") or []
    entries.append({
        "post_id": post.get("id"), "text": message, "ts": now_iso(),
    })
    feed["interjections"] = entries
    _kv_write(cur, "conv_feed:" + case_id, feed)
    ctl = _kv_read(cur, "conv_ctl:" + case_id) or {}
    if _is_stop_phrase(message):
        ctl["stop"] = True
    named = [
        seat for seat in (targets or []) if seat in triage.ASSIGNABLE_SEATS
    ]
    if named:
        merged = list(ctl.get("add_seats") or [])
        for seat in named:
            if seat not in merged:
                merged.append(seat)
        ctl["add_seats"] = merged
        ctl["next_speaker"] = named[0]
    _kv_write(cur, "conv_ctl:" + case_id, ctl)


def _enqueue_reply_notice(cur, case_id, post, message, notice_kind):
    control._enqueue_notice(
        cur,
        case_id=case_id,
        render_key=(
            "notice", case_id, notice_kind + ":" + str(post.get("id"))
        ),
        message=message,
        channel_id=post.get("channel_id"),
        resident="lite",
        root_id=post.get("root_id"),
    )


def _work_reply_notice(cur, case_id, post, message):
    engine.bump_metric(cur, "work_reply_notices")
    _enqueue_reply_notice(cur, case_id, post, message, "workreply")


def _handle_work_reply(store, cur, case_id, parent, post, message, user_id):
    """Route a thread reply whose parent is a work case."""
    from . import commands, orchestrate, triage
    if parent is None:
        return None
    status, _phase, owner = parent
    orch = _kv_read(cur, "orch:" + case_id) or {}
    if not isinstance(orch, dict):
        orch = {}
    if orch.get("mode") == "conversation":
        return None
    flag = triage.work_reply_flag()
    if flag == "off":
        return None
    kind, body = commands.parse_command(message)
    originator = orch.get("originator_user_id") or owner
    is_originator = bool(user_id) and user_id == originator
    if kind == "new" and body:
        action, detail = "reroute_new", body
    elif kind == "new":
        action, detail = "correct_last", None
    elif orch.get("mode") in ("light", "chat"):
        action, detail = "reroute_plain", None
    elif status in ("OPEN", "BLOCKED"):
        action = "absorb" if is_originator else "guide"
        detail = status
    elif status in ("DONE", "CANCELLED"):
        action, detail = "reroute_plain", status
    else:
        return None

    if flag == "shadow":
        engine.record_event(cur, "work_reply_shadow", {
            "case_id": case_id, "post_id": post.get("id"), "action": action,
        })
        engine.bump_metric(cur, "work_reply_shadow_" + action)
        return None
    if action == "reroute_new":
        _work_reply_notice(
            cur, case_id, post, "この返信は新規案件として起こしました。"
        )
        return ("reroute", body)
    if action == "correct_last":
        gone = orchestrate.cancel_last_work_supplement(cur, case_id)
        if gone is None:
            _work_reply_notice(
                cur, case_id, post, "取り消せる補足がありませんでした。"
            )
            return ("handled", "work_reply_correct_noop")
        engine.bump_metric(cur, "work_reply_corrections")
        _work_reply_notice(
            cur, case_id, post,
            "直前の補足を取り消し、その内容で新規案件を起こしました。",
        )
        return ("reroute", gone.get("text") or "")
    if action == "reroute_plain":
        if detail in ("DONE", "CANCELLED"):
            _work_reply_notice(
                cur, case_id, post,
                "この案件は終了しているため、この返信は新規案件として"
                "起こしました。",
            )
        return ("reroute", message)
    if action == "guide":
        _work_reply_notice(
            cur, case_id, post,
            "補足は案件の起案者だけが追加できます。"
            "この返信は取り込まれていません。",
        )
        return ("handled", "work_reply_guided")

    orchestrate.append_work_supplement(cur, case_id, post.get("id"), message)
    orchestrate.record_ask_answer(cur, case_id, message)
    if detail == "BLOCKED":
        text = (
            "補足として記録しました。この案件は停止中です。"
            "再開は Console の判断からどうぞ。"
        )
    else:
        text = (
            "補足として記録しました。後続の派遣に添付されます"
            "（別案件にする場合は「新規:」で返信してください）。"
        )
    _work_reply_notice(cur, case_id, post, text)
    return ("handled", "work_reply_supplement")


def _promote_notice(cur, case_id, post, message):
    _enqueue_reply_notice(cur, case_id, post, message, "promote")


def _handle_promote_reply(store, cur, case_id, parent, post, message,
                          user_id):
    """Route a thread reply on a conversation case through the promote path."""
    from . import commands, orchestrate, triage
    if parent is None:
        return None
    status, _phase, owner = parent
    if status not in ("OPEN", "DONE"):
        return None
    orch = _kv_read(cur, "orch:" + case_id) or {}
    if not isinstance(orch, dict) or orch.get("mode") != "conversation":
        return None
    record = orchestrate.promote_record_from_cur(cur, case_id)
    if record and record.get("state") in orchestrate.PROMOTE_ACTIVE_STATES:
        if record["state"] in ("requested", "drafted"):
            _promote_notice(
                cur, case_id, post,
                "引き継ぎ書を作成中です。完成したら確認をお願いします。",
            )
            return "promote_pending"
        originator = orch.get("originator_user_id") or owner
        if not user_id or user_id != originator:
            _promote_notice(
                cur, case_id, post, "確認は案件の起案者だけが行えます。"
            )
            return "promote_confirm_guided"
        kind, body = commands.parse_command(message)
        if kind in ("approve", "amend"):
            if kind == "amend":
                record["amendment"] = body
                _kv_write(cur, "promote:" + case_id, record)
                engine.bump_metric(cur, "promote_amended")
            else:
                engine.bump_metric(cur, "promote_approved")
            work_id = orchestrate.kickoff_promoted(
                store, cur, case_id, orch, record, post
            )
            record["state"] = "kicked"
            record["work_case_id"] = work_id
            _kv_write(cur, "promote:" + case_id, record)
            orchestrate.close_conversation_promoted(
                cur, case_id, orch, work_id
            )
            return "promote_kicked"
        if str(message or "").strip() in orchestrate._CANCEL_WORDS:
            record["state"] = "abandoned"
            record["abandon_reason"] = "user_cancelled"
            _kv_write(cur, "promote:" + case_id, record)
            engine.bump_metric(cur, "promote_cancelled")
            orchestrate._set_conversation_stop(cur, case_id, orch, False)
            _kv_write(cur, "orch:" + case_id, orch)
            _promote_notice(
                cur, case_id, post, "移行を取り消しました。会話を続けます。"
            )
            return "promote_cancelled"
        _promote_notice(
            cur, case_id, post,
            "確認待ちです。「承認」「修正: <内容>」「取消」の"
            "いずれかで返信してください。",
        )
        return "promote_confirm_guided"

    if triage.promote_flag() != "on":
        return None
    kind, _body = commands.parse_command(message)
    if kind not in ("promote", "promote_separate"):
        return None
    originator = orch.get("originator_user_id") or owner
    if not user_id or user_id != originator:
        _promote_notice(
            cur, case_id, post,
            "作業への移行は案件の起案者だけが開始できます。",
        )
        return "promote_guided"
    ok, reason = orchestrate.start_promote(
        cur, case_id, orch, post, separate=(kind == "promote_separate")
    )
    if not ok:
        if reason == "already_promoted":
            text = (
                "すでに作業へ移行済みです。再度移行する場合は"
                "「別件で作業:」で始めてください。"
            )
        elif reason == "consult_child":
            text = "相談案件からは作業へ移行できません。"
        else:
            text = "すでに移行手続きが進行中です。"
        _promote_notice(cur, case_id, post, text)
        return "promote_refused"
    _kv_write(cur, "orch:" + case_id, orch)
    return "promote_requested"


def _process_inbox_post(store, cur, post_id, channel_id, bot_ids, marker,
                        attachment_block=None):
    raw = cur.execute(
        "SELECT value FROM idempotency WHERE key=?",
        (_post_storage_key(post_id),),
    ).fetchone()
    if raw is None:
        _mark_processed(cur, marker, "ignored_missing_snapshot")
        return

    post = json.loads(raw[0])
    user_id = post.get("user_id")
    if not user_id or user_id in bot_ids:
        _mark_processed(cur, marker, "ignored_bot_or_missing_author")
        return
    if str(post.get("type") or "").startswith("system_"):
        _mark_processed(cur, marker, "ignored_system_post")
        return

    targets, has_mention = _resolve_post_mentions(post)
    message = _post_message(post)
    has_files = bool(post.get("file_ids"))
    if not message.strip() and not has_files:
        targets = []

    force_case = False
    outcome = "processed"
    if post.get("root_id"):
        parent_case = _case_id(channel_id, post["root_id"])
        parent = cur.execute(
            "SELECT status, phase, owner_user_id FROM cases WHERE id=?",
            (parent_case,),
        ).fetchone()
        if parent is None:
            mapped = _kv_read(cur, "case_root:" + str(post["root_id"]))
            if isinstance(mapped, str) and mapped:
                parent_case = mapped
                parent = cur.execute(
                    "SELECT status, phase, owner_user_id FROM cases "
                    "WHERE id=?",
                    (parent_case,),
                ).fetchone()
        promote_outcome = _handle_promote_reply(
            store, cur, parent_case, parent, post, message, user_id
        )
        if promote_outcome is not None:
            _mark_processed(cur, marker, promote_outcome)
            return
        if parent and parent[0] == "OPEN" and parent[1] == "CONVERSE":
            _absorb_interjection(cur, parent_case, post, message, targets)
            _mark_processed(cur, marker, "conversation_interjection")
            return
        reply = _handle_work_reply(
            store, cur, parent_case, parent, post, message, user_id
        )
        if reply is not None:
            disposition, payload = reply
            if disposition == "handled":
                _mark_processed(cur, marker, payload)
                return
            post = dict(post)
            post["message"] = payload
            message = payload
            targets, has_mention = _resolve_post_mentions(post)
            force_case = True
            outcome = "work_reply_rerouted"

    is_agenda = _is_unaddressed_agenda(post, targets, message, has_mention)
    if targets or is_agenda or force_case:
        seat_message = _seat_instruction(
            post, message, attachment_block=attachment_block
        )
        case_id, snapshot = _create_case(
            cur, channel_id, post_id, post, user_id, seat_message
        )
        _route_post(
            store, cur, case_id, post_id, post, targets, message, snapshot
        )
    _mark_processed(cur, marker, outcome)


def _prefetch_attachment_block(store, post_id, bot_ids):
    """Download a post's attachments BEFORE any DB transaction (audit #24).

    Previously _attachment_block ran inside store.transaction(), holding
    the store lock + BEGIN IMMEDIATE for up to 30s/20MB per file and
    stalling every worker and lease heartbeat. Returns None when the
    post needs no download (missing/bot/system/no files); the caller
    re-checks everything inside the transaction.
    """
    row = store.scalar(
        "SELECT value FROM idempotency WHERE key=?",
        (_post_storage_key(post_id),),
    )
    if row is None:
        return None
    try:
        post = json.loads(row[0])
    except (TypeError, ValueError):
        return None
    if not isinstance(post, dict) or not post.get("file_ids"):
        return None
    if not post.get("user_id") or post.get("user_id") in bot_ids:
        return None
    if str(post.get("type") or "").startswith("system_"):
        return None
    return _attachment_block(post)


def process_inbox(store):
    """Create one case and one queued dispatch per unprocessed structured post."""
    with _PROCESS_LOCK:
        return _process_inbox_locked(store)


def _process_inbox_locked(store):
    rows = store.fetchall(
        "SELECT i.mm_post_id, i.channel_id FROM inbox i "
        "WHERE NOT EXISTS ("
        "  SELECT 1 FROM idempotency k "
        "  WHERE k.key = 'inbox_processed:' || i.mm_post_id"
        ") "
        "ORDER BY CAST(i.cursor AS INTEGER), i.mm_post_id"
    )
    if not rows:
        return 0
    bot_ids = transport.all_bot_user_ids()
    processed = 0
    for post_id, channel_id in rows:
        marker = "inbox_processed:" + post_id
        if store.scalar(
            "SELECT 1 FROM idempotency WHERE key=?", (marker,)
        ):
            continue
        # Synchronous HTTP download + disk write: outside the transaction.
        attachment_block = _prefetch_attachment_block(store, post_id, bot_ids)
        with store.transaction() as cur:
            if cur.execute(
                "SELECT 1 FROM idempotency WHERE key=?", (marker,)
            ).fetchone():
                continue
            _process_inbox_post(
                store, cur, post_id, channel_id, bot_ids, marker,
                attachment_block=attachment_block,
            )
            processed += 1
    return processed
