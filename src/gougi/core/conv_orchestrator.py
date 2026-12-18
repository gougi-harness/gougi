# SPDX-License-Identifier: Apache-2.0
"""Conversation-mode orchestrator (extracted from harness.orchestrate).

Owns serial round-robin conversation lifecycle: kickoff, turn creation,
transcript assembly, seat join/skip/failure tracking, deferral handling,
round advancement, and clean/stalled closing.

Core kv/dispatch helpers are resolved lazily from harness.orchestrate and
promote/consult hooks from harness.promote_consult to avoid circular imports.
"""
from datetime import datetime, timedelta, timezone
import json

from . import control, engine, seats
from .store import now_iso


def _orch():
    from . import orchestrate
    return orchestrate


def _pc():
    from . import hooks
    pc = hooks.get("promote_consult")
    if pc is None:
        raise RuntimeError("promote_consult hook not registered")
    return pc


def _kv_key(*a, **kw): return _orch()._kv_key(*a, **kw)
def _kv_get(*a, **kw): return _orch()._kv_get(*a, **kw)
def _kv_set(*a, **kw): return _orch()._kv_set(*a, **kw)
def _decode_json(*a, **kw): return _orch()._decode_json(*a, **kw)
def _bridge_fields(*a, **kw): return _orch()._bridge_fields(*a, **kw)
def _register_case_root(*a, **kw): return _orch()._register_case_root(*a, **kw)
def _dispatch_snapshot(*a, **kw): return _orch()._dispatch_snapshot(*a, **kw)
def _dispatch_status(*a, **kw): return _orch()._dispatch_status(*a, **kw)
def _dispatch_result_text(*a, **kw): return _orch()._dispatch_result_text(*a, **kw)

def promote_record_from_cur(*a, **kw): return _pc().promote_record_from_cur(*a, **kw)
def _advance_promote(*a, **kw): return _pc()._advance_promote(*a, **kw)
def _create_consult_result_dispatch(*a, **kw): return _pc()._create_consult_result_dispatch(*a, **kw)
def _reconcile_consult_root_cur(*a, **kw): return _pc()._reconcile_consult_root_cur(*a, **kw)

PROMOTE_ACTIVE_STATES = ("requested", "drafted", "awaiting_confirm")

# ------------------------------------------------------------------
# Conversation mode (design 2026-12-09, implemented 2026-12-10).
#
# A conversation case is a serial round-robin among the nominated
# seats: at most one turn dispatch exists at a time, and every
# turn's instruction is rebuilt from the transcript so far, so each
# seat answers the actual preceding posts instead of a frozen
# snapshot. None of the work machinery applies (no division, no
# valve seat, no SAVE_ANCHOR, no integration, no delivery
# judgement); the seats stay ordinary agents and may use their
# tools inside a turn. A seat's failure never blocks the case.

# No round or turn cap (user direction 2026-12-10: conversations
# run freely until the seats conclude, the user stops them, or a
# time bound below trips).
CONV_WALL_LIMIT = timedelta(hours=12)
CONV_DORMANT_LIMIT = timedelta(hours=24)
CONV_CLIP_CHARS = 1200
CONV_TRANSCRIPT_CAP = 24000
CONV_ORDINAL_BASE = 300
CONV_CONSEC_FAILURES = 2
CONV_TOTAL_FAILURES = 3
CONV_DEFER_SKIP = timedelta(minutes=30)
CONV_TERMINAL = ("SUCCEEDED", "FAILED", "CANCELLED", "DEAD")

_CONV_LABELS = {}  # host-configured display labels


def _conv_label(seat):
    return _CONV_LABELS.get(seat, str(seat).capitalize())


def _conv_now():
    return datetime.now(timezone.utc)


def _conv_parse_ts(value):
    try:
        return datetime.strptime(
            value, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    except (TypeError, ValueError):
        return None


def _kickoff_conversation(store, cur, case_id, post, roster,
                          seat_message, reason):
    """Arm a conversation case (kickoff branch, inbox transaction)."""
    orch = dict({
        "mode": "conversation",
        "classify_reason": reason,
        "post_id": post.get("id"),
        "channel_id": post.get("channel_id"),
        "instruction": seat_message,
        "roster": list(roster),
        "order": list(roster),
        "round": 1,
        "turn_seq": 0,
        "turn_records": [],
        "round_turns": [],
        "round_outcomes": [],
        "current_dispatch": None,
        "seats": {seat: {"state": "active", "concluded": False,
                         "consec_failures": 0, "total_failures": 0,
                         "files": []}
                  for seat in roster},
        "next_speaker": None,
        "stop": False,
        "feed_cursor": 0,
        "started_at": now_iso(),
        "stats": {"posts": 0, "passes": 0, "skips": 0},
        "note": None,
    }, **_bridge_fields(post, post.get("message")))
    cur.execute("UPDATE cases SET phase='CONVERSE', updated_at=? "
                "WHERE id=?", (now_iso(), case_id))
    _kv_set(cur, _kv_key(case_id, "orch"), orch)
    _register_case_root(cur, case_id, post.get("id"))
    engine.record_event(cur, "conversation_classified", {
        "case_id": case_id, "mode": "on", "reason": reason,
        "roster": list(roster)})
    labels = "、".join(_conv_label(seat) for seat in roster)
    control._enqueue_notice(
        cur, case_id=case_id,
        render_key=("notice", case_id, "conv:start"),
        message=("会話を始めます: 参加 %s。"
                 "止める場合はこのスレッドに「ストップ」と返信するか "
                 "/harness cancel を使ってください。"
                 % labels),
        channel_id=post.get("channel_id"), resident="lite",
        root_id=post.get("id"))
    _create_conversation_turn(store, cur, case_id, orch, roster[0])
    _kv_set(cur, _kv_key(case_id, "orch"), orch)
    return "conversation"


def _create_conversation_turn(store, cur, case_id, orch, seat):
    """Create the next turn dispatch inside the caller's transaction
    and point orch at it. Returns the dispatch id or None."""
    turn_seq = orch["turn_seq"]
    instruction = _conversation_instruction(store, case_id, orch, seat)
    snapshot = _dispatch_snapshot(
        resident=seat, instruction=instruction,
        channel_id=orch.get("channel_id"),
        thread_root_id=orch.get("post_id"),
        until_post_id=orch.get("post_id"))
    snapshot["conversation"] = {"round": orch["round"],
                                "turn": turn_seq}
    dispatch_id = control.gated_create_dispatch(
        store, case_id=case_id, source_turn_id=orch.get("post_id"),
        ordinal=CONV_ORDINAL_BASE + turn_seq, target_resident=seat,
        instruction=instruction, input_ref=snapshot, kind="intake",
        _cur=cur)
    if dispatch_id is None:
        return None
    orch["turn_seq"] = turn_seq + 1
    orch["current_dispatch"] = dispatch_id
    orch["current_seat"] = seat
    return dispatch_id


def _conversation_instruction(store, case_id, orch, seat):
    parts = [_build_transcript(store, orch)]
    files = (orch.get("seats", {}).get(seat, {}) or {}).get("files")
    if files:
        parts.append("（あなたがこれまでのターンで触れたファイル: %s）"
                     % "、".join(files[-20:]))
    references = orch.get("references_text")
    if references:
        # Consult material from the parent case (stage 4, design
        # rev.3 sec.4.4): quoted, so declarations inside it are
        # never re-parsed as this conversation's own.
        parts.append(references)
    parts.append("%s として、次の発言を投稿本文だけで述べてください。"
                 % _conv_label(seat))
    return "\n\n".join(part for part in parts if part)


def _clip_speech(text):
    if len(text) <= CONV_CLIP_CHARS:
        return text
    head = text[:800]
    tail = text[-400:]
    return head + "\n（中略）\n" + tail


def _sanitize_speech(text):
    """Drop lines that mimic the transcript's own heading format, so
    a speech cannot forge another speaker's heading (design 3.2)."""
    kept = []
    for line in str(text or "").splitlines():
        stripped = line.lstrip()
        if stripped.startswith("【発言") or stripped.startswith("【ユーザ"):
            continue
        kept.append(line)
    return "\n".join(kept).strip()


def _build_transcript(store, orch):
    """Rebuild the transcript from the DB: the agenda post, then each
    settled turn's posted text in order, with interjections woven in
    at their recorded position (design 3.2)."""
    entries = []  # (protected, rendered)
    entries.append((True, "【ユーザ】\n" + str(orch.get("instruction")
                                               or "")))
    records = orch.get("turn_records", [])
    spoke_counts = {}
    total = len(records)
    for idx, record in enumerate(records):
        kind = record.get("kind")
        if kind == "interjection":
            entries.append((True, "【ユーザの介入】\n"
                            + str(record.get("text") or "")))
            continue
        seat = record.get("seat")
        outcome = record.get("outcome")
        label = _conv_label(seat)
        if outcome == "pass":
            entries.append((False, "【発言: %s】\n（パス）" % label))
            continue
        if outcome not in ("spoke", "concluded"):
            continue  # skips and declaration-only turns leave no text
        text = _dispatch_result_text(store, record.get("dispatch_id"))
        if not text:
            continue
        text = _sanitize_speech(text)
        if outcome == "concluded":
            text = re.sub(r"^\s*\[CONCLUDE\]\s*", "", text)
        spoke_counts[seat] = spoke_counts.get(seat, 0) + 1
        protected = spoke_counts[seat] == 1 or idx >= total - 6
        entries.append((protected, "【発言: %s】\n%s"
                        % (label, text if protected
                           else _clip_speech(text))))
    rendered = [text for _p, text in entries]
    blob = "\n\n".join(rendered)
    if len(blob) > CONV_TRANSCRIPT_CAP:
        # Compress the oldest unprotected middle entries (design 3.2
        # rule 3); protected entries (agenda, first speeches, the
        # last six turns) always stay verbatim.
        kept = []
        omitted = 0
        for protected, text in entries:
            if protected or len("\n\n".join(kept)) < CONV_TRANSCRIPT_CAP:
                kept.append(text)
            else:
                omitted += 1
        if omitted:
            kept.append("（中略: %d件の発言を省略）" % omitted)
        blob = "\n\n".join(kept)
    return blob


def _conv_join_seat(orch, seat):
    """A seat joins (or rejoins) the conversation roster at the end
    of the order. Used by user interjections naming a seat and by
    a participant's [NEXT:] invitation (user direction 2026-12-10:
    seats may freely call in any resident, not only participants)."""
    if seat not in orch.get("roster", []):
        orch.setdefault("roster", []).append(seat)
        orch.setdefault("order", []).append(seat)
    state = orch.setdefault("seats", {}).setdefault(
        seat, {"state": "active", "concluded": False,
               "consec_failures": 0, "total_failures": 0,
               "files": []})
    if state.get("state") in ("done", "absent"):
        state["state"] = "active"
        state["concluded"] = False
        state["consec_failures"] = 0
    return state


def _absorb_conversation_feed(store, cur, case_id, orch):
    """Merge the append-only inbox feed (interjections) and the
    control record (stop / next speaker) into orch. The feed lives
    under its own kv keys so advance's write-back of orch can never
    rewind an interjection (design 3.3)."""
    feed = _kv_get(store, "conv_feed:" + case_id) or {}
    entries = feed.get("interjections") or []
    cursor = orch.get("feed_cursor", 0)
    while cursor < len(entries):
        entry = entries[cursor]
        orch["turn_records"].append({
            "kind": "interjection", "text": entry.get("text") or "",
            "post_id": entry.get("post_id"), "ts": entry.get("ts")})
        cursor += 1
    orch["feed_cursor"] = cursor
    ctl = _kv_get(store, "conv_ctl:" + case_id) or {}
    if ctl.get("stop"):
        orch["stop"] = True
    # Roster additions from interjections (design 3.3): a mentioned
    # seat joins at the end of the order; a seat that had left
    # (done / absent) rejoins when the user names it.
    for seat in ctl.get("add_seats") or []:
        _conv_join_seat(orch, seat)
    if ctl.get("add_seats"):
        ctl["add_seats"] = []
        _kv_set(cur, "conv_ctl:" + case_id, ctl)
    nxt = ctl.get("next_speaker")
    if nxt:
        orch["next_speaker"] = nxt
        ctl["next_speaker"] = None
        _kv_set(cur, "conv_ctl:" + case_id, ctl)


def _conversation_defer_stuck(store, dispatch_id):
    """A turn whose job sits quota-deferred past the skip window
    (design 5.2): one seat's empty quota must not stall the whole
    conversation."""
    row = store.scalar(
        "SELECT status, quota_defers, updated_at FROM jobs "
        "WHERE dispatch_id=?", (dispatch_id,))
    if not row:
        return False
    status, defers, updated = row
    if status not in ("QUEUED", "RUNNING") or not defers:
        return False
    stamp = _conv_parse_ts(updated)
    return bool(stamp and _conv_now() - stamp > CONV_DEFER_SKIP)


def _cancel_conversation_dispatch(store, dispatch_id, reason):
    """Explicitly cancel a deferred turn (design 5.2): the fence
    discards any late result, so a seat that recovers later cannot
    post a speech the transcript never saw."""
    from . import queue
    row = store.scalar(
        "SELECT id, lease_epoch FROM jobs WHERE dispatch_id=?",
        (dispatch_id,))
    if row:
        queue.fail_job(store, row[0], row[1], reason, retryable=False)
    with store.transaction() as cur:
        cur.execute(
            "UPDATE dispatches SET status='CANCELLED', updated_at=? "
            "WHERE id=? AND status NOT IN "
            "('SUCCEEDED','FAILED','CANCELLED','DEAD')",
            (now_iso(), dispatch_id))


def _settle_conversation_turn(store, cur, case_id, orch):
    """Process the terminal current dispatch: record the turn,
    update the seat's state, enqueue any skip notice. Runs inside
    the advance transaction."""
    dispatch_id = orch.get("current_dispatch")
    seat = orch.get("current_seat")
    status = _dispatch_status(store, dispatch_id)
    seats = orch.setdefault("seats", {})
    state = seats.setdefault(seat, {"state": "active",
                                     "concluded": False,
                                     "consec_failures": 0,
                                     "total_failures": 0,
                                     "files": []})
    record = {"kind": "turn", "seat": seat,
              "dispatch_id": dispatch_id,
              "round": orch.get("round", 1)}
    was_concluded = bool(state.get("concluded"))
    outcome = "skip"
    if status == "SUCCEEDED":
        result = _conversation_result(store, dispatch_id) or {}
        text = (result.get("text") or "").strip()
        for path in result.get("conv_files") or []:
            if path not in state["files"]:
                state["files"].append(path)
        state["consec_failures"] = 0
        nxt = result.get("conv_next")
        if nxt and nxt != seat:
            # A participant may call in any resident (2026-12-10):
            # a non-participant joins the roster and speaks next;
            # a done/absent participant rejoins the same way.
            _conv_join_seat(orch, nxt)
            orch["next_speaker"] = nxt
        if not text:
            # A declaration-only turn is a pass, not a failure
            # (design 5.2).
            outcome = "declared" if nxt else "pass"
            if outcome == "pass":
                orch["stats"]["passes"] += 1
        elif text.startswith("[PASS]"):
            outcome = "pass"
            orch["stats"]["passes"] += 1
        elif text.startswith("[CONCLUDE]"):
            outcome = "concluded"
            state["concluded"] = True
            orch["stats"]["posts"] += 1
        else:
            outcome = "spoke"
            orch["stats"]["posts"] += 1
    elif status in ("FAILED", "DEAD"):
        state["consec_failures"] += 1
        state["total_failures"] += 1
        orch["stats"]["skips"] += 1
        control._enqueue_notice(
            cur, case_id=case_id,
            render_key=("notice", case_id,
                        "conv:skip:%s" % dispatch_id),
            message="（%s のターンに失敗したためスキップします）"
                    % _conv_label(seat),
            channel_id=orch.get("channel_id"), resident="lite",
            root_id=orch.get("root_post_id") or orch.get("post_id"))
        if (state["consec_failures"] >= CONV_CONSEC_FAILURES
                or state["total_failures"] >= CONV_TOTAL_FAILURES):
            state["state"] = "absent"
            engine.record_event(cur, "conversation_seat_absent", {
                "case_id": case_id, "seat": seat,
                "consec_failures": state["consec_failures"],
                "total_failures": state["total_failures"]})
    elif status == "CANCELLED":
        orch["stats"]["skips"] += 1
    record["outcome"] = outcome
    orch["turn_records"].append(record)
    orch["round_turns"].append(seat)
    orch["round_outcomes"].append(outcome)
    if was_concluded and state.get("state") == "active":
        # The seat had already concluded before this turn, so the
        # turn just settled was its final one (design 5.2): it now
        # leaves the rotation.
        state["state"] = "done"
    orch["current_dispatch"] = None
    orch["current_seat"] = None
    return outcome


def _conversation_result(store, dispatch_id):
    if not dispatch_id:
        return None
    row = store.scalar(
        "SELECT result FROM dispatches WHERE id=?", (dispatch_id,))
    if not row or not row[0]:
        return None
    result = _decode_json(row[0])
    return result if isinstance(result, dict) else None


def _active_conversation_seats(orch):
    return [seat for seat in orch.get("order", [])
            if orch.get("seats", {}).get(seat, {}).get("state")
            == "active"]


def _conversation_end_reason(store, case_id, orch):
    if orch.get("stop"):
        return "user_stop"
    started = _conv_parse_ts(orch.get("started_at"))
    if started:
        age = _conv_now() - started
        if age > CONV_DORMANT_LIMIT:
            return "dormant"
        if age > CONV_WALL_LIMIT:
            return "wall_limit"
    if len(_active_conversation_seats(orch)) < 2:
        return "all_absent"
    return None


def _close_conversation(store, cur, case_id, orch, reason):
    if (orch.get("link") or {}).get("kind") == "consult" \
            and (orch.get("link") or {}).get("advisory") \
            and (orch.get("consult_result") or {}).get("state") \
            in (None, "none"):
        # Stage 4: an advisory consult owes its parent a typed
        # result (rev.3 sec.4.5). The generation dispatch is
        # created now, while the case is still OPEN (the intake
        # gate would refuse a DONE case); the advance sweep
        # delivers it once it settles.
        dispatch_id = _create_consult_result_dispatch(
            store, cur, case_id, orch, 0)
        orch["consult_result"] = {
            "state": "drafting" if dispatch_id else "pending",
            "dispatch_id": dispatch_id, "regen": 0}
    orch["note"] = reason
    cur.execute(
        "UPDATE cases SET status='DONE', phase='CLOSED', "
        "updated_at=? WHERE id=? AND status='OPEN'",
        (now_iso(), case_id))
    _kv_set(cur, _kv_key(case_id, "orch"), orch)
    engine.record_event(cur, "conversation_closed", {
        "case_id": case_id, "reason": reason,
        "rounds": orch.get("round", 1),
        "posts": orch.get("stats", {}).get("posts", 0),
        "passes": orch.get("stats", {}).get("passes", 0),
        "skips": orch.get("stats", {}).get("skips", 0)})
    message = ("（会話を終了しました: %dラウンド、発言%d件）"
               % (orch.get("round", 1),
                  orch.get("stats", {}).get("posts", 0)))
    # Stage 2 (design 3.1): the close notice carries the promote
    # hint, so a finished conversation can still become work. Only
    # while promote is enabled, never for consult children (they
    # cannot promote), and not on the unconfirmed-timeout close.
    from . import triage
    if triage.promote_flag() == "on" \
            and (orch.get("link") or {}).get("kind") != "consult" \
            and reason not in ("promote_unconfirmed",
                               "consult_deadline"):
        message += ("\n作業に進める場合は、このスレッドに"
                    "「作業:」と返信してください。")
    control._enqueue_notice(
        cur, case_id=case_id,
        render_key=("notice", case_id, "conv:end"),
        message=message,
        channel_id=orch.get("channel_id"), resident="lite",
        root_id=orch.get("root_post_id") or orch.get("post_id"))


def _close_stalled_conversation(store, case_id):
    orch = _kv_get(store, _kv_key(case_id, "orch"))
    if not orch or orch.get("mode") != "conversation":
        return
    with store.transaction() as cur:
        _close_conversation(store, cur, case_id, orch, "stalled")


def _next_conversation_seat(orch):
    """Next speaker: an explicit designation wins, then the first
    active seat in order that has not had a turn this round."""
    round_turns = orch.get("round_turns", [])
    seats = orch.get("seats", {})
    nxt = orch.get("next_speaker")
    if nxt and seats.get(nxt, {}).get("state") == "active" \
            and nxt not in round_turns:
        return nxt
    for seat in orch.get("order", []):
        if seats.get(seat, {}).get("state") == "active" \
                and seat not in round_turns:
            return seat
    return None


def _finish_conversation_round(store, cur, case_id, orch):
    """The round is complete: natural end, exhaustion, or roll
    over into the next round (rotating the start seat when three
    or more seats are active). Returns True when the case closed."""
    outcomes = orch.get("round_outcomes", [])
    if orch.get("round", 1) >= 1 and outcomes and all(
            outcome in ("pass", "concluded", "declared")
            for outcome in outcomes):
        _close_conversation(store, cur, case_id, orch,
                            "all_concluded")
        return True
    orch["round"] = orch.get("round", 1) + 1
    orch["round_turns"] = []
    orch["round_outcomes"] = []
    active = _active_conversation_seats(orch)
    if len(active) >= 3:
        order = orch.get("order", [])
        orch["order"] = order[1:] + order[:1]
    return False


def _advance_conversation(store, case_id, client=None):
    orch = _kv_get(store, _kv_key(case_id, "orch"))
    if not orch or orch.get("mode") != "conversation":
        return False
    current = orch.get("current_dispatch")
    if current:
        status = _dispatch_status(store, current)
        if status not in CONV_TERMINAL:
            if _conversation_defer_stuck(store, current):
                _cancel_conversation_dispatch(
                    store, current,
                    "conversation: quota defer exceeded the "
                    "turn skip window")
            else:
                return False
    with store.transaction() as cur:
        orch = _kv_get(store, _kv_key(case_id, "orch"))
        if not orch or orch.get("mode") != "conversation":
            return False
        _absorb_conversation_feed(store, cur, case_id, orch)
        if orch.get("root_post_pending"):
            # Consult case (stage 4): the opening post is the
            # conversation's root; until the outbox delivers it
            # there is no thread to post turns into, so the case
            # waits here (the promoted-work root pattern, 1-5).
            if not _reconcile_consult_root_cur(
                    store, cur, case_id, orch):
                _kv_set(cur, _kv_key(case_id, "orch"), orch)
                return True
        if orch.get("current_dispatch"):
            status = _dispatch_status(store,
                                      orch["current_dispatch"])
            if status not in CONV_TERMINAL:
                _kv_set(cur, _kv_key(case_id, "orch"), orch)
                return False
            _settle_conversation_turn(store, cur, case_id, orch)
        # Bridge stage 1: while a promote is in flight the
        # conversation is halted for it -- no end-reason close, no
        # new turns. The promote machine itself decides what
        # happens next (kick closes the case; abandon clears the
        # stop so the conversation resumes on a later pass).
        record = promote_record_from_cur(cur, case_id)
        if record and record.get("state") in PROMOTE_ACTIVE_STATES:
            _advance_promote(store, cur, case_id, orch)
            _kv_set(cur, _kv_key(case_id, "orch"), orch)
            return True
        reason = _conversation_end_reason(store, case_id, orch)
        if reason:
            _close_conversation(store, cur, case_id, orch, reason)
            return True
        seat = _next_conversation_seat(orch)
        if seat is None:
            if _finish_conversation_round(store, cur, case_id, orch):
                return True
            seat = _next_conversation_seat(orch)
            if seat is None:
                _close_conversation(store, cur, case_id, orch,
                                    "all_absent")
                return True
        orch["next_speaker"] = None
        # A concluded seat's upcoming turn is its final one.
        created = _create_conversation_turn(
            store, cur, case_id, orch, seat)
        if created is None:
            _kv_set(cur, _kv_key(case_id, "orch"), orch)
            return False
        _kv_set(cur, _kv_key(case_id, "orch"), orch)
        return True