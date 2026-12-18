# SPDX-License-Identifier: Apache-2.0
"""Agenda kickoff and the case phase pipeline (design-core-v2 追補3〜6,
stage 1; contract 2026-12-07).

kickoff(store, cur, case_id, post) runs inside the inbox transaction that
created the case: it triages the agenda with triage.classify and either
records a chat note, summons one light seat through the intake gate, or arms
the work pipeline at PLAN. advance(store, client) moves every pipeline case
(cases.phase NOT NULL, status OPEN) one phase per runner cycle:

    PLAN -> DRAFT -> WORK -> FINALIZE -> CLOSED

The draft and finalize steps are the officer valves: single dispatches to
the valve seat (kind="phase", ordinals 90 / 91) gating the fan-out of the planned
seat assignments (ordinals 10+i) in between. A failed valve step is retried
twice with a fresh idempotency source key per attempt; beyond that the case
is BLOCKED with the reason in state_reason and one owner notification. All
state changes for one case happen inside a single store.transaction().

Scratch state lives in the idempotency table (the harness kv): ``orch:``,
``plan:``, ``draft:``, ``work:`` and ``finalize:`` rows keyed by case id.
triage is imported lazily so orchestrate stays importable
while the two stages land in parallel; a triage.plan miss or an unusable
plan degrades to the single-seat serial fallback.
"""
import json
import os
import pathlib
import re
from datetime import datetime, timedelta, timezone

from . import (control, deliverable_gate, engine, transport, parent_orchestrator, seats)
from . import hooks, settings
from .store import cooling_lanes as _cooling_lanes_disk
from .store import now_iso

# The draft/finalize valve is dormant by default; hosts enable
# it with GOUGI_VALVE=1 and a configured valve seat.
def _officer_abolished():
    return os.environ.get("GOUGI_VALVE", "0") != "1"


OFFICER_ABOLISHED = True
VALVE_SEAT = settings.VALVE_SEAT
# Seats that never receive planned work (host-configured).
NON_ASSIGNABLE_SEATS = settings.NON_ASSIGNABLE_SEATS

DRAFT_ORDINAL = 90
FINALIZE_ORDINAL = 91
DELIVERY_ORDINAL = 93
# Stage 0 (v2 design): after the work barrier, the plan's integrator
# gets one integration dispatch (ordinal 89) before the exit opens.
INTEGRATE_ORDINAL = 89
# Assignment dispatches fan out at ordinals 10+i; ordinals exist only in the
# dispatch idempotency keys ("dispatch:[source, ordinal]"), so the kv row
# "work:<case_id>" records the created ids in assignment order.
WORK_ORDINAL_BASE = 10

# Valve retries: two re-creations per valve, then the case is BLOCKED.
MAX_VALVE_RETRIES = 2
# A failed valve is recreated only after this delay: an upstream
# outage (e.g. upstream 503s) otherwise burns the whole
# retry budget in minutes on instantly-failing valve turns.
VALVE_RETRY_DELAY = timedelta(minutes=10)
# The draft valve gets a far longer horizon (user decision 2026-12-08):
# a draft failure usually means the officer's quota is exhausted -- an
# outage measured in hours (measured in production) -- and while the draft is blocked NO seat work starts at
# all, unlike the finalize valve, where the work product already
# exists. At the shared 10-minute delay, 18 re-creations span about
# three hours before the case gives up and BLOCKs.
MAX_DRAFT_RETRIES = 18

WORKSPACE_DIR = os.environ.get("GOUGI_SHARED_WORKSPACE", ".")
_FILE_RE = re.compile(
    r"[\w./\-]+\.(?:txt|md|py|js|ts|json|html|css|csv|song|tex|xml|"
    r"ya?ml|png|jpe?g|mp3|mp4|wav)")
SAVE_ANCHOR = (
    "\n\n成果物ファイルを作る場合は、必ず共有ワークスペースの絶対パス "
    + WORKSPACE_DIR + "/ 配下に保存してください。"
    "本文に内容を書くだけでは完了になりません。")
REPAIR_TEMPLATE = (
    "成果物ファイルが共有ワークスペースに見つかりません: {names}\n"
    "保存先は必ず絶対パス {ws}/<ファイル名> です。"
    "この議題のスレッドと各席の出力を集めて、不足しているファイルを"
    "書き上げてください。元の議題: {instruction}")
INTEGRATION_TEMPLATE = (
    "各席の担当作業が完了しました。成果物を1つの案件成果として"
    "統合してください。\n"
    "重複や食い違いがあれば、どれを正式版とするか決めて統合し、"
    "最終形のファイルは共有ワークスペース {ws}/ 配下に保存して"
    "ください。他の席の成果物を壊さないこと。\n"
    "完了した担当:\n{outcomes}\n"
    "登録済み成果物:\n{artifacts}\n"
    "元の議題: {instruction}")


def _named_files(text):
    return deliverable_gate.named_files(text)


def _file_present(name):
    return deliverable_gate.file_present(name, workspace_dir=WORKSPACE_DIR)


def _missing_files(orch):
    return deliverable_gate.missing_files(orch, workspace_dir=WORKSPACE_DIR)


def _invalid_files(orch):
    """L2/L3-invalid deliverables (present but stub/empty/bad syntax)."""
    return deliverable_gate.invalid_files(orch, workspace_dir=WORKSPACE_DIR)


def _gate_failures(orch):
    """All deliverable-gate failures as display names.

    L1 missing names verbatim; L2/L3 failures annotated with layer and
    reason so repair prompts and block reasons say what to fix.
    """
    failures = list(_missing_files(orch))
    for item in _invalid_files(orch):
        failures.append("%s (%s: %s)" % (
            item["name"], item["layer"], item["reason"]))
    return failures

TERMINAL_DISPATCH_STATUSES = control.TERMINAL_DISPATCH_STATUSES

# Valve instructions (contract: Japanese, concise). Substitution is
# token-based because agenda text may contain braces or percent signs.
DRAFT_TEMPLATE = (
    "次の議題について、最初の成果物プロトタイプを作成してください。\n"
    "議題の中心となる成果物の骨組みを、実際に動く最小の形で作り、"
    "共有ワークスペース（議題用フォルダを作る）にファイルとして"
    "保存してください。例: ゲームなら遊べるHTML、楽曲なら楽譜"
    "ファイル、文書なら本文ファイルそのものです。\n"
    "凝った土台は不要です。中核の仕組みが動き、構造が見える"
    "ところまでで十分です。住民がその骨組みをもとに編集・拡張・"
    "補強して完成させます。ワークスペースの探索は不要です。\n"
    "最後に、保存したファイルのパスと、住民が次に伸ばすべき点を"
    "簡潔に報告してください。\n\n"
    "【議題】\n{agenda}"
)
DELIVERY_TEMPLATE = (
    "あなたはこの議題の最後の担当（納品役）です。各席の成果物を"
    "確認してください。\n"
    "完成していると判断したら、成果物を納品としてまとめて報告して"
    "ください。その場合は報告の先頭に【納品】と書いてください。\n"
    "まだ完成していないと判断したら、無理に納品せず、報告の先頭に"
    "【未完成】と書いて、何が足りないかを具体的に書いてください。\n\n"
    "【議題】\n{agenda}\n\n【座位の実行内容と結果】\n{assignments}"
)
FINALIZE_TEMPLATE = (
    "納品物が最初の指示を満たしているか確認し、必要なら仕上げて"
    "完成させてください。見るのは最初の指示と納品物だけで"
    "十分です。各座位の作業過程や他のファイルを探索する必要は"
    "ありません。基本は納品物だけを見て、納品物が参照している"
    "ものが必要なら辿ってください。\n\n"
    "【最初の指示】\n{agenda}\n\n【納品物】\n{deliverables}"
)


def _render(template, **values):
    text = template
    for name, value in values.items():
        text = text.replace("{" + name + "}", str(value))
    return text


def _dispatch_snapshot(*, resident, instruction, channel_id,
                       thread_root_id, until_post_id, effort_tier=None):
    snapshot = {
        "thread_root_id": thread_root_id,
        "until_post_id": until_post_id,
        "instruction": instruction,
        "channel_id": channel_id,
    }
    if effort_tier:
        # Effort policy (user decision 2026-12-08): case-work turns
        # run at each seat's top tier; everything else (direct
        # summons, consults, intake) stays at the normal tier.
        snapshot["effort_tier"] = effort_tier
    return seats.dispatch_snapshot(snapshot, resident)


def _valve_generation_blocked(store, case_id):
    """Whether new officer dispatches for this case must skip the
    Valve generation leg (valve stage 0): the case's generation ledger cap is
    spent, or the account-wide supply marker is inside its
    exhaustion window."""
    try:
        if hooks.budget_ledger().load(store, case_id)["generation"] \
                >= hooks.budget_ledger().CAPS["generation"]:
            return True
    except Exception:
        pass
    return hooks.budget_ledger().supply_exhausted(store)


def _officer_gate_open(store, case_id, valve):
    """Whether one more dispatch of this valve may be created
    (valve stage 0): the valve's generation cap (and the shared
    total) still has room, and the case's supply-refusal budget
    is not spent."""
    if not hooks.budget_ledger().allowed(store, case_id, "%s_gen" % valve):
        return False
    return hooks.budget_ledger().load(store, case_id)["supply"] \
        < hooks.budget_ledger().CAPS["supply"]


def _stamp_officer_snapshot(store, case_id, valve, input_ref):
    """Mark a valve dispatch's snapshot for the worker's ledger
    counting and the lanes' generation skip (valve stage 0)."""
    if isinstance(input_ref, dict):
        input_ref["officer_valve"] = valve
        input_ref["generation_blocked"] = _valve_generation_blocked(
            store, case_id)
    return input_ref


def _create_valve_dispatch(cur, store, case_id, orch, post_id, ordinal,
                           instruction, valve):
    if not _officer_gate_open(store, case_id, valve):
        _block_case(cur, case_id, "officer_cap",
                    "%s valve stopped by the officer ledger caps "
                    "(ledger: %s); reopening the case is the "
                    "operator's call"
                    % (valve, hooks.budget_ledger().load(store, case_id)))
        return None
    return control.gated_create_dispatch(
        store, case_id=case_id, source_turn_id=str(post_id),
        ordinal=ordinal, target_resident=VALVE_SEAT,
        instruction=instruction,
        input_ref=_stamp_officer_snapshot(
            store, case_id, valve,
            _dispatch_snapshot(
                resident=VALVE_SEAT, instruction=instruction,
                channel_id=orch.get("channel_id"),
                thread_root_id=str(post_id),
                until_post_id=str(post_id))),
        kind="phase", _cur=cur)


# ------------------------------------------------------------------- kv rows

def _kv_key(case_id, namespace):
    return "%s:%s" % (namespace, case_id)


def _decode_json(value, default=None):
    try:
        return json.loads(value)
    except (TypeError, ValueError):
        return default


def _kv_get(store, key):
    row = store.scalar("SELECT value FROM idempotency WHERE key=?", (key,))
    if row is None:
        return None
    return _decode_json(row[0])


def _kv_set(cur, key, value):
    cur.execute(
        "INSERT INTO idempotency (key,value) VALUES (?,?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (key, json.dumps(value, ensure_ascii=False, separators=(",", ":"))))


def _bridge_fields(post, message):
    """Bridge bookkeeping every new case carries (impl plan 0-2):
    the root post, its author, and the root intent verbatim (design
    sec.2.4 -- the original wording travels across every bridge
    crossing so re-summaries cannot dilute it)."""
    post = post or {}
    return {
        "root_post_id": post.get("id"),
        "originator_user_id": post.get("user_id"),
        "root_intent": message if isinstance(message, str) else "",
        "bridge_v": 1,
    }


def _register_case_root(cur, case_id, post_id):
    if post_id:
        _kv_set(cur, "case_root:%s" % post_id, case_id)


def case_id_for_root(store, post_id):
    """Reverse lookup: root post id -> case id (impl plan 0-2)."""
    if not post_id:
        return None
    value = _kv_get(store, "case_root:%s" % post_id)
    return value if isinstance(value, str) else None


WORK_FEED_CAP = 4000


def _work_feed(store, case_id):
    feed = _kv_get(store, _kv_key(case_id, "work_feed"))
    if not isinstance(feed, dict):
        feed = {"supplements": []}
    feed.setdefault("supplements", [])
    return feed


def append_work_supplement(cur, case_id, post_id, text):
    """Append one user supplement to a work case's feed, inside the
    caller's transaction (impl plan 0-5: the feed write, the
    processed mark and the interpretation notice commit together
    or not at all)."""
    feed = _work_feed_from_cur(cur, case_id)
    feed["supplements"].append(
        {"post_id": post_id, "text": text, "ts": now_iso(),
         "cancelled": False})
    _kv_set(cur, _kv_key(case_id, "work_feed"), feed)
    return len(feed["supplements"])


def _work_feed_from_cur(cur, case_id):
    row = cur.execute(
        "SELECT value FROM idempotency WHERE key=?",
        (_kv_key(case_id, "work_feed"),)).fetchone()
    feed = _decode_json(row[0]) if row else None
    if not isinstance(feed, dict):
        feed = {"supplements": []}
    feed.setdefault("supplements", [])
    return feed


def cancel_last_work_supplement(cur, case_id):
    """Tombstone the newest live supplement (impl plan 0-5: the
    correction path when the user follows up with 新規:). Returns
    the cancelled supplement, or None when there is nothing live."""
    feed = _work_feed_from_cur(cur, case_id)
    for item in reversed(feed["supplements"]):
        if not item.get("cancelled"):
            item["cancelled"] = True
            _kv_set(cur, _kv_key(case_id, "work_feed"), feed)
            return item
    return None


def supplement_block(store, case_id):
    """The supplement attachment for a new dispatch's instruction
    (impl plan 0-4, decision D5): every live supplement, newest
    last, each quoted as material, capped at WORK_FEED_CAP chars
    with older ones folded into a count line. Empty string when
    there is nothing to attach -- callers must leave the
    instruction byte-identical in that case."""
    feed = _work_feed(store, case_id)
    live = [item for item in feed["supplements"]
            if not item.get("cancelled")]
    if not live:
        return ""
    parts = []
    used = 0
    omitted = 0
    for index, item in enumerate(reversed(live)):
        quoted = engine.quote_material(item.get("text") or "")
        if parts and used + len(quoted) + 2 > WORK_FEED_CAP:
            # The cap folds OLDEST first: once one does not fit,
            # it and everything older than it become the count.
            omitted = len(live) - index
            break
        if not parts and len(quoted) > WORK_FEED_CAP:
            quoted = quoted[:WORK_FEED_CAP]
        parts.append(quoted)
        used += len(quoted) + 2
    parts.reverse()
    header = "ユーザ補足（%d件）" % len(live)
    if omitted:
        header += "（古い補足%d件は容量のため省略）" % omitted
    return header + "\n" + "\n>\n".join(parts)


_SUPPLEMENT_BLOCK_RE = re.compile(
    r"\n\nユーザ補足（\d+件）[^\n]*\n(?:>[^\n]*(?:\n|$))+$")


def attach_supplements(store, case_id, instruction):
    """Attach the current supplement block to an instruction.

    A previously attached block (an operator retry rebuilds the
    new dispatch from the original's stored instruction) is
    stripped first, so a retry sees the CURRENT supplements --
    never a stale copy, never two blocks. A case with no feed
    record at all is never touched."""
    if _kv_get(store, _kv_key(case_id, "work_feed")) is None:
        return instruction
    text = _SUPPLEMENT_BLOCK_RE.sub("", instruction or "")
    block = supplement_block(store, case_id)
    if not block:
        return text
    return text + "\n\n" + block


CONSULT_DEADLINE_HOURS = 6


def link_child(cur, parent_case_id, child_case_id, kind,
               advisory=False):
    """Record a bridge link (impl plan 0-6): the child's orch
    carries link {kind, parent_case_id, released} -- the single
    source of truth -- and the parent's links:<parent> index gains
    the child id as a candidate for enumeration. The index is
    append-only and may hold extras; every state judgement re-reads
    the child's orch. Nesting is banned: a consult case can never
    be a parent (design sec.2.3). Consult children also receive
    their deadline here (0-9 enforces it).

    Note: cases.root_id is a separate, older scoping mechanism
    (budget/chain roots); bridge links deliberately do not touch
    it -- a promoted work case whose conversation parent is DONE
    would be refused by the root-state gate if it did."""
    if kind not in ("consult", "promote"):
        raise ValueError("unknown link kind: %r" % (kind,))
    if parent_case_id == child_case_id:
        raise ValueError("a case cannot be its own parent")
    parent_orch = _orch_from_cur(cur, parent_case_id)
    if (parent_orch.get("link") or {}).get("kind") == "consult":
        raise ValueError("a consult case cannot be a parent")
    child_orch = _orch_from_cur(cur, child_case_id)
    child_orch["link"] = {"kind": kind,
                          "parent_case_id": parent_case_id,
                          "released": False,
                          "advisory": bool(advisory)}
    if kind == "consult" and not child_orch.get("deadline"):
        from datetime import datetime, timedelta, timezone
        child_orch["deadline"] = (
            datetime.now(timezone.utc)
            + timedelta(hours=CONSULT_DEADLINE_HOURS)).strftime(
                "%Y-%m-%dT%H:%M:%SZ")
    _kv_set(cur, _kv_key(child_case_id, "orch"), child_orch)
    index = _kv_list_from_cur(cur, "links:%s" % parent_case_id)
    if child_case_id not in index:
        index.append(child_case_id)
        _kv_set(cur, "links:%s" % parent_case_id, index)


def _orch_from_cur(cur, case_id):
    row = cur.execute(
        "SELECT value FROM idempotency WHERE key=?",
        (_kv_key(case_id, "orch"),)).fetchone()
    orch = _decode_json(row[0]) if row else None
    return orch if isinstance(orch, dict) else {}


def _kv_list_from_cur(cur, key):
    row = cur.execute("SELECT value FROM idempotency WHERE key=?",
                      (key,)).fetchone()
    value = _decode_json(row[0]) if row else None
    return value if isinstance(value, list) else []


def parent_link(store, case_id):
    """The case's bridge link dict, or None (child orch is truth)."""
    orch = _kv_get(store, _kv_key(case_id, "orch"))
    if isinstance(orch, dict):
        link = orch.get("link")
        if isinstance(link, dict) and link.get("parent_case_id"):
            return link
    return None


def children_of(store, parent_case_id, kind=None):
    """Candidate children from the index, confirmed against each
    child's own orch (extras in the index never change a verdict)."""
    index = _kv_get(store, "links:%s" % parent_case_id)
    if not isinstance(index, list):
        return []
    out = []
    for child_id in index:
        link = parent_link(store, child_id)
        if link is None or link.get("parent_case_id") != parent_case_id:
            continue
        if kind is not None and link.get("kind") != kind:
            continue
        out.append(child_id)
    return out


def is_alive(store, case_id):
    row = store.scalar("SELECT status FROM cases WHERE id=?",
                       (case_id,))
    return bool(row) and row[0] == "OPEN"


def unreleased_children(store, parent_case_id, kind="consult"):
    """Children still holding their parent (decision D1): the gate
    predicate. A child stops holding only when its link is
    released -- by a typed-result close or an explicit user
    release -- never merely by ending."""
    out = []
    for child_id in children_of(store, parent_case_id, kind=kind):
        link = parent_link(store, child_id)
        if link is not None and not link.get("released"):
            # Advisory children (stage 4) never hold the parent:
            # the consult runs in parallel by design (rev.3 sec.4.3).
            if link.get("advisory"):
                continue
            out.append(child_id)
    return out


def living_children(store, parent_case_id, kind="consult"):
    """Children that are still OPEN: the stagnation-exclusion
    predicate (decision D1). A dead-but-unreleased child keeps the
    dispatch gate closed yet lets stagnation detection see the
    parent again, so the hold surfaces instead of going silent."""
    out = []
    for child_id in children_of(store, parent_case_id, kind=kind):
        link = parent_link(store, child_id)
        if link is not None and link.get("advisory"):
            # The parent is not waiting on an advisory consult, so
            # it earns no stagnation exclusion either (rev.3 4.3).
            continue
        if is_alive(store, child_id):
            out.append(child_id)
    return out


def held_case_ids(store):
    """Every case currently held by an unreleased consult child
    (impl plan 0-8): the worker excludes these cases' queued jobs
    at claim time, so a dispatch created before the consult opened
    cannot slip through the creation gate."""
    rows = store.fetchall(
        "SELECT key FROM idempotency WHERE key LIKE 'links:%'")
    held = []
    for (key,) in rows:
        parent_case_id = key[len("links:"):]
        if unreleased_children(store, parent_case_id):
            held.append(parent_case_id)
    return held


def release_all_children(store, parent_case_id, kind="consult"):
    """Release every unreleased child of a case (the user's
    explicit release: /harness release <case>). Returns the count."""
    released = 0
    for child_id in unreleased_children(store, parent_case_id,
                                        kind=kind):
        with store.transaction() as cur:
            if release_child(cur, child_id):
                released += 1
    return released


def notify_child_ended(store, child_case_id, how):
    """Tell the parent case's thread, once, that a consult child
    ended without a typed result (impl plan 0-9): the parent stays
    held, and the notice names the release command. `how` is
    "cancelled" or "deadline"."""
    link = parent_link(store, child_case_id)
    if not link or link.get("kind") != "consult":
        return False
    parent_id = link.get("parent_case_id")
    parent_orch = _kv_get(store, _kv_key(parent_id, "orch")) or {}
    with store.transaction() as cur:
        marker = "child_end_notified:%s" % child_case_id
        if cur.execute("SELECT 1 FROM idempotency WHERE key=?",
                       (marker,)).fetchone():
            return False
        cur.execute("INSERT INTO idempotency (key, value) VALUES (?,?)",
                    (marker, how))
        if link.get("advisory"):
            # Advisory consults never held the parent, so the
            # notice is purely informational (rev.3 sec.4.3).
            if how == "deadline":
                text = "相談が期限切れで終了しました。"
            else:
                text = "相談がキャンセルされました。"
        elif how == "deadline":
            text = ("相談が期限切れで終了しました。親案件は保留のままです"
                    "（解放は /harness release %s）。" % parent_id)
        else:
            text = ("相談がキャンセルされました。親案件は保留のままです"
                    "（解放は /harness release %s）。" % parent_id)
        control._enqueue_notice(
            cur, case_id=parent_id,
            render_key=("notice", parent_id, "consult-child:" + child_case_id),
            message=text, channel_id=parent_orch.get("channel_id"),
            resident="lite", root_id=parent_orch.get("root_post_id"))
    return True


def _sweep_consult_deadlines(store):
    """Close consult children past their deadline (impl plan 0-9).

    The child closes like a stalled conversation; the parent is
    notified once and stays held (the link is NOT released), so
    the hold surfaces through the parent's stagnation detection
    instead of silently resuming or silently waiting forever."""
    rows = store.fetchall(
        "SELECT key FROM idempotency WHERE key LIKE 'links:%'")
    closed = 0
    for (key,) in rows:
        parent_id = key[len("links:"):]
        for child_id in children_of(store, parent_id, kind="consult"):
            orch = _kv_get(store, _kv_key(child_id, "orch"))
            if not isinstance(orch, dict):
                continue
            deadline = orch.get("deadline")
            if not deadline or not is_alive(store, child_id):
                continue
            if str(deadline) >= now_iso():
                continue
            with store.transaction() as cur:
                _close_conversation(store, cur, child_id, orch,
                                    "consult_deadline")
            notify_child_ended(store, child_id, "deadline")
            closed += 1
    return closed


def release_child(cur, child_case_id):
    orch = _orch_from_cur(cur, child_case_id)
    link = orch.get("link")
    if isinstance(link, dict) and not link.get("released"):
        link["released"] = True
        orch["link"] = link
        _kv_set(cur, _kv_key(child_case_id, "orch"), orch)
        return True
    return False


def backfill_bridge_fields(store):
    """One-shot, idempotent: fill bridge fields on cases created
    before the bridge existed (impl plan 0-2). Runs at runner
    startup; a second run changes nothing."""
    filled = 0
    rows = store.fetchall("SELECT id, owner_user_id FROM cases")
    for case_id, owner in rows:
        orch = _kv_get(store, _kv_key(case_id, "orch"))
        if not isinstance(orch, dict) or orch.get("bridge_v"):
            continue
        orch.setdefault("root_post_id", orch.get("post_id"))
        orch.setdefault("originator_user_id", owner)
        orch.setdefault("root_intent", orch.get("instruction") or "")
        orch["bridge_v"] = 1
        with store.transaction() as cur:
            _kv_set(cur, _kv_key(case_id, "orch"), orch)
            _register_case_root(cur, case_id, orch.get("root_post_id"))
        filled += 1
    return filled


def _kv_append(cur, key, items):
    """Extend a JSON list kv inside the caller's transaction."""
    row = cur.execute(
        "SELECT value FROM idempotency WHERE key=?", (key,)).fetchone()
    current = []
    if row:
        current = _decode_json(row[0], []) or []
    _kv_set(cur, key, list(current) + list(items))


def _record_event_safe(store, kind, payload):
    try:
        with store.transaction() as cur:
            engine.record_event(cur, kind, payload)
    except Exception:
        pass



def _ensure_integrator_eligible(plan):
    """Swap an ineligible integrator for an eligible assignee.

    The integrator/delivery role must inspect artifacts and close the
    case; a seat whose tool execution is unreliable (residents'
    integrator_ok=False) cannot carry it.
    Work assignments are untouched, and a solo-seat plan keeps its
    seat (there is nobody to swap to).
    """
    try:
        integrator = plan.get("integrator")
        assignments = plan.get("assignments") or []
        if not integrator or seats.integrator_eligible(integrator):
            return plan
        for candidate in assignments:
            seat = candidate.get("seat")
            if seat and seat != integrator and \
                    seats.integrator_eligible(seat):
                plan = dict(plan)
                plan["integrator"] = seat
                plan["integrator_swapped"] = {
                    "from": integrator, "to": seat,
                    "reason": "integrator ineligible (tool execution)"}
                return plan
    except Exception:
        pass
    return plan

def _accepted_ids(store, case_id):
    """Dispatch ids the operator accepted (Console 承認). Written by
    harness.decisions; an accepted failure counts as settled here."""
    raw = _kv_get(store, _kv_key(case_id, "accepted")) or []
    return set(raw) if isinstance(raw, list) else set()


def _has_pending_acceptance(store, case_id):
    """An operator acceptance the phase advance has not consumed yet:
    one of the case's awaited dispatches (draft / delivery / finalize
    / a work assignment) is FAILED or DEAD and its id sits in the
    accepted set. Such a case is not stuck -- the advance moves it --
    so advance() must give the phase machine its turn before the
    stagnation block (2026-12-10 live bug: approving the bell case
    reopened it, and the no_progress sweep re-blocked it one second
    later, before _advance_finalize could consume the acceptance;
    the approval could never take effect)."""
    accepted = _accepted_ids(store, case_id)
    if not accepted:
        return False
    candidates = []
    for namespace in ("draft", "delivery", "finalize"):
        dispatch_id = _kv_get(store, _kv_key(case_id, namespace))
        if dispatch_id:
            candidates.append(dispatch_id)
    work_ids = _kv_get(store, _kv_key(case_id, "work")) or []
    if isinstance(work_ids, list):
        candidates.extend(
            item for item in work_ids if isinstance(item, str))
    return any(
        dispatch_id in accepted
        and _dispatch_status(store, dispatch_id) in ("FAILED", "DEAD")
        for dispatch_id in candidates)


def _bump_phase(cur, case_id, phase):
    cur.execute("UPDATE cases SET phase=?, updated_at=? WHERE id=?",
                (phase, now_iso(), case_id))


# -------------------------------------------------------------- seat loading

def _assignable_seats():
    """Summit seats eligible for planned work, registry order.
    Seats in cooldown (quota/credits) are excluded so division
    never assigns work to a seat that cannot run."""
    # Unified path/connection handling: store.cooling_lanes reads
    # settings.DB_PATH (GOUGI_DB-aware) under contextlib.closing and
    # returns {} on any failure (audit #30).
    cooling = set(_cooling_lanes_disk())
    return [seat for seat in seats.seat_ids()
            if seat not in NON_ASSIGNABLE_SEATS
            and seat not in cooling]


def _resolvable_seats():
    """Assignable seats that map to a configured transport user here."""
    seats = []
    for seat in _assignable_seats():
        try:
            transport.resident_user_id(seat)
        except ValueError:
            continue
        seats.append(seat)
    return seats


def _seat_loads(store):
    """Dispatch count per resolvable assignable seat (fewest first wins)."""
    loads = dict.fromkeys(_resolvable_seats(), 0)
    if not loads:
        return loads
    seat_by_user = {transport.resident_user_id(seat): seat for seat in loads}
    for target_user_id, count in store.fetchall(
            "SELECT target_user_id, COUNT(*) FROM dispatches "
            "GROUP BY target_user_id"):
        seat = seat_by_user.get(target_user_id)
        if seat:
            loads[seat] += int(count or 0)
    return loads


def _least_loaded_seat(store, pool=None):
    """Assignable seat with the fewest dispatches; registry order ties."""
    loads = _seat_loads(store)
    best = None
    for seat in (pool or _assignable_seats()):
        if seat not in loads:
            continue
        if best is None or loads[seat] < loads[best]:
            best = seat
    return best


# ------------------------------------------------------------------- kickoff

def kickoff(store, cur, case_id, post, nominees=None):
    """Triage a fresh agenda case inside the inbox transaction.

    post is the raw transport post dict. Returns the triage mode: "chat"
    (a kv note only, nothing created), "light" (one intake dispatch to the
    least-loaded assignable seat) or "work" (the case is armed at PLAN for
    advance()).
    """
    from . import triage
    post = post or {}
    message = post.get("message")
    if not isinstance(message, str):
        message = ""
    # Attachments (2026-12-09): classification judges the human's raw
    # text; the seats' instruction additionally carries the block
    # naming the saved attachment paths (prepared by the inbox).
    block = post.get("_attachment_block")
    seat_message = (message + "\n\n" + block).strip() if block else message
    mode, _reason = triage.classify(message, nominees=nominees)
    if triage.conversation_flag() == "shadow":
        # Shadow (design sec.2.6): record what the conversation
        # routing WOULD have done, keep the legacy routing.
        try:
            shadow_hit, shadow_why = triage.conversation_check(
                message, nominees)
            if shadow_hit:
                with store.transaction() as shadow_cur:
                    engine.record_event(shadow_cur,
                                        "conversation_classified", {
                                            "case_id": case_id,
                                            "mode": "shadow",
                                            "reason": shadow_why})
        except Exception:
            pass
    if mode == "conversation":
        roster = [seat for seat in (nominees or [])
                  if seat not in NON_ASSIGNABLE_SEATS]
        if len(roster) >= 2:
            return _kickoff_conversation(
                store, cur, case_id, post, roster, seat_message,
                _reason)
        mode = "work"  # defensive: no roster, no conversation
    if mode == "chat":
        _kv_set(cur, _kv_key(case_id, "orch"),
                dict({"mode": "chat"}, **_bridge_fields(post, message)))
        _register_case_root(cur, case_id, post.get("id"))
        return "chat"
    if mode == "light":
        seat = _least_loaded_seat(store)
        dispatch_id = None
        if seat is not None:
            snapshot = _dispatch_snapshot(
                resident=seat, instruction=seat_message,
                channel_id=post.get("channel_id"),
                thread_root_id=post.get("root_id") or post.get("id"),
                until_post_id=post.get("id"))
            dispatch_id = control.gated_create_dispatch(
                store, case_id=case_id, source_turn_id=post.get("id"),
                ordinal=0, target_resident=seat, instruction=seat_message,
                input_ref=snapshot, kind="intake", _cur=cur)
        _kv_set(cur, _kv_key(case_id, "orch"),
                dict({"mode": "light", "seat": seat,
                      "dispatch_id": dispatch_id},
                     **_bridge_fields(post, message)))
        _register_case_root(cur, case_id, post.get("id"))
        return "light"
    cur.execute("UPDATE cases SET phase='PLAN', updated_at=? WHERE id=?",
                (now_iso(), case_id))
    _kv_set(cur, _kv_key(case_id, "orch"), dict({
        "mode": "work", "retries": 0, "post_id": post.get("id"),
        # Seats the human nominated for this agenda (mention override):
        # the backstage planner assigns roles within this pool only.
        "nominees": [seat for seat in (nominees or [])
                     if seat not in NON_ASSIGNABLE_SEATS],
        "channel_id": post.get("channel_id"), "instruction": seat_message},
        **_bridge_fields(post, message)))
    _register_case_root(cur, case_id, post.get("id"))
    # The valve (draft/finalize) is decided in the PLAN phase:
    # Lite judges the weight there, with the 200-character rule as the
    # fallback when Lite cannot judge (user flow, 2026-12-07).
    return "work"


# ------------------------------------------------------------------- advance

def advance(store, client=None):
    """One pass over the pipeline cases (phase NOT NULL, status OPEN).

    Each case moves at most one phase per pass. Returns the number of cases
    whose state advanced; valve cases still running (or waiting) count 0.
    A failing case is recorded as an orchestrate_error event and skipped so
    one poison case cannot stop the pass.
    """
    _close_settled_light_cases(store)
    _sweep_consult_deadlines(store)
    _advance_consult_results(store)
    _advance_case_summaries(store)
    _sweep_ask_user_timeouts(store)
    cases = store.fetchall(
        "SELECT id FROM cases WHERE phase IS NOT NULL AND status='OPEN' "
        "ORDER BY created_at, id")
    advanced = 0
    for (case_id,) in cases:
        row = store.scalar("SELECT phase FROM cases WHERE id=?", (case_id,))
        if row is None:
            continue
        try:
            if _has_pending_acceptance(store, case_id) \
                    and _advance_case(store, case_id, row[0], client):
                # The operator's acceptance settles this case; the
                # stagnation sweep must not pre-empt its consumption
                # (an all-terminal case is permanently "stagnant",
                # so the block always won the race -- see
                # _has_pending_acceptance). An acceptance the phase
                # machine cannot consume falls through to the normal
                # stagnation handling below, so it still surfaces.
                advanced += 1
                continue
            if _is_stagnant(store, case_id):
                if row[0] == "CONVERSE":
                    # A stalled conversation closes (freeing its
                    # thread) instead of blocking: while it stayed
                    # open, thread replies would keep being absorbed
                    # as interjections (design sec.5.3).
                    _close_stalled_conversation(store, case_id)
                    advanced += 1
                    continue
                with store.transaction() as cur:
                    _block_case(cur, case_id, "no_progress",
                                "no dispatch activity for over 90 minutes "
                                "with no dispatch queued or running")
                continue
            if _advance_case(store, case_id, row[0], client):
                advanced += 1
        except Exception as exc:
            _record_advance_error(store, case_id, row[0], exc)
    return advanced


def _dispatch_status(store, dispatch_id):
    """Return a dispatch's status, or None when its ID is unavailable."""
    if not dispatch_id:
        return None
    row = store.scalar("SELECT status FROM dispatches WHERE id=?",
                       (dispatch_id,))
    return row[0] if row is not None else None


def _close_settled_light_cases(store):
    """Non-pipeline cases (phase NULL: light questions, chat) close
    once every dispatch they spawned is terminal (stage 2; until now
    they stayed OPEN forever in the ledger)."""
    rows = store.fetchall(
        "SELECT id FROM cases WHERE phase IS NULL AND status='OPEN'")
    for (case_id,) in rows:
        total, open_count = store.scalar(
            "SELECT COUNT(*), COALESCE(SUM(CASE WHEN status NOT IN "
            "('SUCCEEDED','FAILED','CANCELLED','DEAD') THEN 1 ELSE 0 END), 0) "
            "FROM dispatches WHERE case_id=?", (case_id,))
        if total and not open_count:
            with store.transaction() as cur:
                cur.execute(
                    "UPDATE cases SET status='DONE', updated_at=? "
                    "WHERE id=? AND status='OPEN'",
                    (now_iso(), case_id))
                engine.record_event(cur, "case_closed", {
                    "case_id": case_id, "kind": "light_settled"})


def _is_stagnant(store, case_id):
    """No-progress detection (stage 2, simple form): a pipeline case
    with nothing queued or running and no dispatch activity for over
    90 minutes is stuck in a state the phase machine cannot move --
    block it and notify instead of waiting forever. The 90 minutes
    stay clear of the longest media job (1800 s) plus slack."""
    # Bridge hold (impl plan 0-7, decision D1): while a consult
    # child is alive, the parent's silence is the consultation
    # working, not stagnation. The exclusion lasts only while the
    # child lives -- a dead-but-unreleased child lets this check
    # see the parent again, so the hold surfaces.
    if living_children(store, case_id):
        return False
    # Muse-parent cases surface through checkpoints, not the
    # stagnation block: waiting on the parent is a designed state.
    phase_row = store.scalar("SELECT phase FROM cases WHERE id=?", (case_id,))
    if phase_row and phase_row[0] == parent_orchestrator.PHASE:
        return False
    # Bridge stage 1: a conversation waiting on its promote
    # confirmation is not stagnant -- the ball is in the user's
    # court, and the confirmation deadline (not this check) is
    # what ends the wait.
    record = promote_record(store, case_id)
    if record and record.get("state") in PROMOTE_ACTIVE_STATES:
        return False
    active = store.scalar(
        "SELECT COUNT(*) FROM dispatches WHERE case_id=? "
        "AND status IN ('QUEUED','LEASED','RUNNING')", (case_id,))[0]
    if active:
        return False
    row = store.scalar(
        "SELECT MAX(updated_at) FROM dispatches WHERE case_id=?",
        (case_id,))
    last = row[0] if row else None
    # Plan v2 (design 3.6): node state transitions are progress too;
    # a PENDING node waiting on upstream is not stagnation while the
    # graph is still moving.
    node_row = store.scalar(
        "SELECT MAX(updated_at) FROM plan_nodes WHERE case_id=?",
        (case_id,))
    if node_row and node_row[0] and (last is None or node_row[0] > last):
        last = node_row[0]
    if not last:
        return False
    try:
        stamp = datetime.strptime(last, "%Y-%m-%dT%H:%M:%SZ").replace(
            tzinfo=timezone.utc)
    except (TypeError, ValueError):
        return False
    return datetime.now(timezone.utc) - stamp > timedelta(minutes=90)


def _record_advance_error(store, case_id, phase, exc):
    try:
        with store.transaction() as cur:
            engine.record_event(cur, "orchestrate_error", {
                "case_id": case_id, "phase": phase, "error": str(exc)})
    except Exception:
        pass


def _advance_case(store, case_id, phase, client):
    row = store.scalar("SELECT status FROM cases WHERE id=?", (case_id,))
    if row is None or row[0] != "OPEN":
        return False
    if phase == parent_orchestrator.PHASE:
        return parent_orchestrator.advance_case(store, case_id)
    if phase == "CONVERSE":
        return _advance_conversation(store, case_id, client)
    if phase == "PLAN":
        orch = _kv_get(store, _kv_key(case_id, "orch")) or {}
        if orch.get("root_post_pending"):
            # Bridge stage 1: a promoted case plans only once its
            # announcement post exists and is registered as the
            # case root, so thread replies can resolve to it.
            if not _reconcile_promoted_root(store, case_id):
                return False
        return _advance_plan(store, case_id, client)
    if phase == "DRAFT":
        return _advance_draft(store, case_id, client)
    if phase == "WORK":
        return _advance_work(store, case_id, client)
    if phase == "FINALIZE":
        # Nodes still running when the integrator landed finish
        # during FINALIZE; settle them so plan_nodes matches the
        # dispatches (2026-12-11: review/research showed RUNNING
        # long after SUCCEEDED).
        orch = _kv_get(store, _kv_key(case_id, "orch")) or {}
        if _plan_schema(orch) == 2:
            _advance_work_v2(store, case_id, client, orch,
                             settle_only=True)
        if _kv_get(store, _kv_key(case_id, "delivery")):
            return _advance_delivery(store, case_id, client)
        return _advance_finalize(store, case_id, client)
    return False


def _plan_summary_message(plan_record):
    """The announcement post text: Lite's sentence + the division.

    User direction (2026-12-07): the division is Lite's to SAY, in
    its own words -- the planner returns an "announce" sentence with
    the plan and that sentence leads the post. User direction
    (2026-12-08): the post must also carry the assignment table --
    Lite's prose alone ("proceed per your assignments") left the
    room unable to see who owns what, so the harness appends the
    factual list from the plan record after Lite's sentence.
    No announce (e.g. the serial fallback, where Lite never
    planned) still means no post.
    """
    announce = str(plan_record.get("announce") or "").strip()
    if not announce:
        return ""
    lines = []
    for item in plan_record.get("assignments") or []:
        if not isinstance(item, dict):
            continue
        seat = str(item.get("seat") or "").strip()
        if not seat:
            continue
        name = seat
        try:
            name = seats.get(seat)["display"]
        except Exception:
            pass
        task = str(item.get("task") or "").strip()[:100]
        scope = str(item.get("scope") or "").strip()[:100]
        line = "- %s: %s" % (name, task) if task else "- %s" % name
        if scope and scope != task:
            line += "（%s）" % scope
        lines.append(line)
    if not lines:
        return announce
    head = announce
    identity = plan_record.get("identity") or {}
    if identity.get("slug"):
        head += "\n案件: %s" % identity["slug"]
    return head + "\n\n担当:\n" + "\n".join(lines)


def _post_plan_summary(store, case_id, plan_record, fallback=None):
    """Post the planner's announcement of the division, as Lite.

    One idempotent post per plan_ref. The text is Lite's announce
    sentence plus the assignment table (see _plan_summary_message).
    """
    message = _plan_summary_message(plan_record)
    if not message:
        return
    try:
        with store.transaction() as cur:
            control._enqueue_notice(
                cur, case_id=case_id,
                render_key=("notice", case_id,
                            "plan:" + str(plan_record.get("plan_ref"))),
                message=message, resident="lite")
    except Exception:
        pass


def _close_with_clarify(store, case_id, orch, question):
    """Ask the poster what they actually want; close with no work.

    The question goes out as Lite (the backstage owns the ask),
    and the case closes DONE/CLOSED with the reason on record, so
    a content-free post can never fan out into invented work.
    """
    try:
        with store.transaction() as cur:
            control._enqueue_notice(
                cur, case_id=case_id,
                render_key=("notice", case_id, "clarify"),
                message=question, resident="lite")
    except Exception:
        pass
    with store.transaction() as cur:
        orch["note"] = "clarify_no_task"
        _kv_set(cur, _kv_key(case_id, "orch"), orch)
        engine.set_case_status(cur, case_id, "DONE")
        _bump_phase(cur, case_id, "CLOSED")
        engine.record_event(cur, "case_closed", {
            "case_id": case_id, "kind": "clarify_no_task"})
    return True


# PLAN: plan the work, store it, and open the draft valve.

def _advance_plan(store, case_id, client=None):
    from . import triage
    orch = _kv_get(store, _kv_key(case_id, "orch")) or {}
    post_id = orch.get("post_id")
    if not post_id:
        return False
    instruction = orch.get("instruction") or ""
    # Guard (user direction 2026-12-08): a content-free instruction
    # must not reach the draft valve or the division -- the planner
    # once invented a whole music project for "SUBTASK使ってくれ！".
    # Lite checks whether the text names any object of work; if
    # not, the backstage asks back and the case closes with no
    # dispatches. Fail-open: an unjudgeable check changes nothing.
    if "clarify" not in orch:
        ask = getattr(triage, "clarify_question", None)
        question = None
        # A promoted case (bridge stage 1) skips the clarify
        # guard: the user already confirmed this exact handover
        # document, which is the human check the guard exists to
        # approximate -- re-judging it as content-free would close
        # confirmed work with no dispatches.
        if ask is not None and not orch.get("promoted"):
            try:
                question = ask(instruction)
            except Exception:
                question = None
        orch["clarify"] = question or ""
        with store.transaction() as cur:
            _kv_set(cur, _kv_key(case_id, "orch"), orch)
    if orch.get("clarify"):
        return _close_with_clarify(store, case_id, orch,
                                   orch["clarify"])
    # User flow (2026-12-07): a no-mention post is addressed to the
    # backstage; Lite judges the weight first, heavy work summons
    # the valve seat for a draft, and only then does Lite divide the roles.
    # The 200-character rule survives only as the fallback when Lite
    # cannot judge.
    if "heavy" not in orch:
        # Valve tier (2026-12-13): heavy work is layered into
        # draft-only vs draft+finalize by the same Lite judgment.
        tier_judge = getattr(triage, "judge_valve_tier", None)
        tier = None
        if tier_judge is not None:
            try:
                tier = tier_judge(instruction)
            except Exception:
                tier = None
        heavy = None if tier is None else tier != "none"
        if heavy is None:
            # Fallback (Lite unjudgeable): the length rule alone
            # opened the valve for long non-deliverable posts, so
            # it now also needs the deterministic deliverable
            # signal (user direction, 2026-12-09).
            signal = getattr(triage, "deliverable_signal", None)
            heavy = len(instruction) >= 200 and bool(
                signal and signal(instruction))
            # Fallback keeps the historical full valve.
            tier = "draft_finalize" if heavy else "none"
        orch["heavy"] = bool(heavy)
        orch["valve"] = bool(heavy)
        orch["valve_tier"] = tier if tier in (
            "none", "draft", "draft_finalize") else (
            "draft_finalize" if heavy else "none")
        with store.transaction() as cur:
            _kv_set(cur, _kv_key(case_id, "orch"), orch)
    if (not _officer_abolished() and orch.get("heavy")
            and not _kv_get(store, _kv_key(case_id, "plan"))):
        if os.environ.get("GOUGI_OFFICER_SINGLE_SHOT", "0") == "1":
            pass  # single-shot valve is a host extension
        draft_instruction = _render(DRAFT_TEMPLATE, agenda=instruction)
        draft_instruction += _lite_orientation(instruction, "議題")
        with store.transaction() as cur:
            draft_id = _create_valve_dispatch(
                cur, store, case_id, orch, post_id, DRAFT_ORDINAL,
                draft_instruction, valve="draft")
            if draft_id is None:
                return True  # officer cap: case blocked inside
            _kv_set(cur, _kv_key(case_id, "draft"), draft_id)
            _bump_phase(cur, case_id, "DRAFT")
        return True
    return _divide_and_fanout(store, case_id, orch, client)


def _dispatch_result_text(store, dispatch_id):
    """A dispatch's result text, or None."""
    if not dispatch_id:
        return None
    row = store.scalar(
        "SELECT result FROM dispatches WHERE id=?", (dispatch_id,))
    if not row or not row[0]:
        return None
    result = _decode_json(row[0])
    text = result.get("text") if isinstance(result, dict) else None
    return text or None


def _draft_result_text(store, case_id):
    """The valve draft dispatch's result text, or None.

    The division is planned after the draft for heavy work; Lite
    should divide roles against what the prototype actually is
    (files saved, what is still missing), not the agenda alone.
    """
    return _dispatch_result_text(
        store, _kv_get(store, _kv_key(case_id, "draft")))


def _plan_schema(orch):
    """The case's pinned plan schema (design 0.3): 2 only when the
    plan-time pin says so; everything else is a v1 case."""
    return 2 if (orch or {}).get("schema") == 2 else 1


def _planning_inputs(store, case_id, orch):
    """Shared instruction and seat selection for either planning schema."""
    instruction = orch.get("instruction") or ""
    assignable = _assignable_seats()
    pool = [seat for seat in (orch.get("nominees") or [])
            if seat in assignable]
    seats = pool or assignable
    plan_instruction = instruction
    draft_text = _draft_result_text(store, case_id)
    if draft_text:
        plan_instruction = (
            instruction + "\n\n【先行プロトタイプ（Gemini作成）】\n"
            + draft_text[:1500])
    return instruction, pool, seats, plan_instruction


def _divide_and_fanout(store, case_id, orch, client=None):
    """Plan-time dispatcher: v2 when the flag is on (or the case is
    already pinned 2), v1 otherwise. A v2 failure before its atomic
    commit falls back to v1 for this case (pinned 1 by the v1 path);
    once a case is pinned it never switches."""
    if _plan_schema(orch) == 2:
        return _divide_and_fanout_v2(store, case_id, orch, client)
    # Single nominee: no v2 attempt either -- the v1 path dispatches
    # the only named seat directly (user direction 2026-12-09).
    assignable = _assignable_seats()
    if sum(1 for seat in (orch.get("nominees") or [])
           if seat in assignable) == 1:
        return _divide_and_fanout_v1(store, case_id, orch, client)
    if _plan_v2_mode() == "on":
        try:
            if _divide_and_fanout_v2(store, case_id, orch, client):
                return True
        except Exception as exc:
            _record_event_safe(store, "plan_v2_divide_failed", {
                "case_id": case_id,
                "error": "%s: %s" % (type(exc).__name__, exc)})
    return _divide_and_fanout_v1(store, case_id, orch, client)


def _divide_and_fanout_v1(store, case_id, orch, client=None):
    """Lite's role division, then the work fan-out.

    Runs immediately for light work, and after the valve draft for
    heavy work (the draft post is in the room, so the seats' thread
    snapshots carry it). No nominees = the post mentioned nobody: the
    division covers every seat (light review assignments included).
    """
    from . import triage
    post_id = orch.get("post_id")
    instruction, pool, seats, plan_instruction = _planning_inputs(
        store, case_id, orch)
    if len(pool) == 1:
        # Single nominee (user direction 2026-12-09): a one-seat
        # "division" is ceremony -- the planner could only hand the
        # whole instruction to the only named seat anyway, and its
        # announcement post is noise. The seat takes the original
        # instruction whole; with no announce sentence the summary
        # post stays silent too (_plan_summary_message).
        plan = {"assignments": [
                    {"seat": pool[0], "task": instruction,
                     "scope": "全体", "required": True}],
                "integrator": pool[0],
                "_fallback_note": "単席指名のため分担を省略"}
    else:
        plan = _triage_plan(triage, plan_instruction, seats,
                            all_addressed=not pool)
        if plan is None:
            if pool:
                # Nominee fallback (user decision 2026-12-09): the human
                # named these seats, so a planning failure must not
                # collapse the nomination into a single seat. Every
                # nominee receives the original instruction in parallel;
                # _ensure_integrator_eligible below moves the integrator
                # role when the first nominee cannot carry it.
                plan = {"assignments": [
                            {"seat": seat, "task": instruction,
                             "scope": "全体", "required": True}
                            for seat in pool],
                        "integrator": pool[0],
                        "_fallback_note": "Lite の計画が使えなかったため指名全席フォールバック"}
            else:
                # Serial fallback: one seat carries the whole instruction (contract).
                seat = _least_loaded_seat(store, pool=seats)
                if seat is None:
                    return False
                plan = {"assignments": [{"seat": seat, "task": instruction,
                                         "scope": "全体", "required": True}],
                        "integrator": seat,
                        "_fallback_note": "Lite の計画が使えなかったため単席フォールバック"}
    plan = _ensure_integrator_eligible(plan)
    plan_record = dict(plan)
    plan_record["plan_ref"] = "%s#1" % case_id
    # Stage 0 (v2 design): freeze the case identity -- slug plus the
    # human's own words as the brief -- with the plan; every dispatch
    # header carries it from here on.
    from . import case_identity
    plan_record["identity"] = case_identity.build_identity(
        case_id, instruction)
    _post_plan_summary(store, case_id, plan_record,
                       fallback=plan.get("_fallback_note"))
    with store.transaction() as cur:
        _kv_set(cur, _kv_key(case_id, "plan"), plan_record)
        _kv_set(cur, _kv_key(case_id, "brief"),
                plan_record["identity"])
        # Stage 1 (v2 design 0.3): pin the case's schema at plan time
        # and never change it afterwards. The v1 path pins 1; the v2
        # path (flag on) pins 2 in its own transaction.
        orch["schema"] = 1
        orch.setdefault("stage", 0)
        _kv_set(cur, _kv_key(case_id, "orch"), orch)
    _shadow_plan_v2(store, case_id, orch, plan_record, seats)
    return _fan_out_work(store, case_id, orch, post_id, client)


def _plan_v2_mode():
    return os.environ.get("GOUGI_PLAN_V2", "off").strip().lower()


def _shadow_plan_v2(store, case_id, orch, plan_record, seats):
    """Stage 1 shadow: run the v2 planner loop alongside v1 and record
    the outcome (kv plan2:<case_id> plus a metrics event). Execution
    stays v1 whatever happens here; failures land in the record, never
    in the case's path.
    """
    if _plan_v2_mode() != "shadow":
        return
    record = {"shadow": True, "recorded_at": now_iso()}
    try:
        from . import plan_v2, triage
        ctx = {
            "instruction": orch.get("instruction") or "",
            "seats": list(seats),
            "identity": plan_record.get("identity") or {},
            "plan_ref": plan_record.get("plan_ref") or "",
            "case_id": case_id,
            "fallback_seat": _least_loaded_seat(store, pool=list(seats)),
        }
        plan, log, used_fallback = plan_v2.plan_with_repair(
            ctx, triage.request_fill, triage.request_repair)
        record.update({
            "plan": plan, "validation_log": log,
            "used_fallback": used_fallback,
            "template": (plan.get("template") or {}).get("id"),
            "first_pass": not log})
    except Exception as exc:
        record["error"] = "%s: %s" % (type(exc).__name__, exc)
    with store.transaction() as cur:
        _kv_set(cur, _kv_key(case_id, "plan2"), record)
        engine.record_event(cur, "plan_v2_shadow", {
            "case_id": case_id,
            "first_pass": record.get("first_pass"),
            "used_fallback": record.get("used_fallback"),
            "template": record.get("template"),
            "error": record.get("error")})


def _post_plan_summary_v2(store, case_id, plan, orch, fallback=False):
    """The room-facing division post for a v2 plan: same render key as
    v1's summary, so a v1 fallback after a v2 attempt cannot double it.
    """
    channel_id = orch.get("channel_id")
    if not channel_id:
        return
    lines = []
    if fallback:
        lines.append("分担を決めました（計画 v2・単席フォールバック）")
    else:
        lines.append("分担を決めました（計画 v2・テンプレート: %s）"
                     % ((plan.get("template") or {}).get("id") or ""))
    identity = plan.get("identity") or {}
    if identity.get("slug"):
        lines.append("案件: %s" % identity["slug"])
    if plan.get("announce"):
        lines.append(plan["announce"])
    for node in plan["nodes"]:
        lines.append("- %s: %s（%s）— %s" % (
            node.get("name") or node["id"], node["seat"],
            "必須" if node["participation"] == "required" else "任意",
            node.get("scope") or ""))
        if node.get("role") == "integrator":
            lines[-1] += "／統合役"
    # Same render key as the v1 summary ("notice"/plan:<plan_ref>),
    # so a v1 fallback after a v2 attempt cannot double the post.
    # (Was a call to a helper that never existed -- the NameError was
    # swallowed here and v2 summaries silently never posted. Found
    # during stage 3, 2026-12-08.)
    plan_ref = plan.get("plan_ref") or "%s#%s" % (
        case_id, plan.get("plan_rev") or 1)
    try:
        with store.transaction() as cur:
            control._enqueue_notice(
                cur, case_id=case_id,
                render_key=("notice", case_id, "plan:" + str(plan_ref)),
                message="\n".join(lines), channel_id=channel_id,
                resident="lite")
    except Exception:
        pass


def _divide_and_fanout_v2(store, case_id, orch, client=None):
    """Plan v2 division (design 3.5): Lite fills a template, the
    validator gates it, nodes land in plan_nodes and the dataflow gate
    releases whatever is ready. Atomic: plan kv + orch pin + nodes +
    first dispatches + phase bump commit together, so a failure
    anywhere before the commit leaves the case untouched for the v1
    fallback in the dispatcher."""
    from . import board, case_identity, dataflow, plan_v2, triage
    post_id = orch.get("post_id")
    if not post_id:
        return False
    instruction, pool, seats, plan_instruction = _planning_inputs(
        store, case_id, orch)
    identity = case_identity.build_identity(case_id, instruction)
    ctx = {
        "instruction": plan_instruction,
        "seats": list(seats),
        "identity": identity,
        "plan_ref": "%s#1" % case_id,
        "case_id": case_id,
        "fallback_seat": _least_loaded_seat(store, pool=seats),
    }
    plan, log, used_fallback = plan_v2.plan_with_repair(
        ctx, triage.request_fill, triage.request_repair)
    template_id = (plan.get("template") or {}).get("id")
    # Nominee coverage (user direction 2026-12-17): a template whose
    # slots cannot seat every nominated resident must not silently
    # drop one. Decline to v1, whose division is bound to assign
    # every nominee (triage.validate_plan required_seats).
    node_seats = {node.get("seat") for node in plan.get("nodes") or ()}
    missing_nominees = [seat for seat in pool if seat not in node_seats]
    if _plan_schema(orch) != 2 and missing_nominees:
        _record_event_safe(store, "plan_v2_declined", {
            "case_id": case_id, "template": template_id,
            "used_fallback": used_fallback,
            "missing_nominees": missing_nominees})
        return False
    if _plan_schema(orch) != 2 and (
            used_fallback or template_id in (None, "solo")):
        # Canary gate (2026-12-09): v2 drives a case only when the
        # planner produced a real template plan. A solo outcome --
        # chosen because no template matched, or the repair loop's
        # fallback after an unusable fill -- would collapse
        # multi-seat work into a single seat, where v1's division
        # (all seats addressed / nominee-parallel) is the standing
        # rule. Decline BEFORE anything is posted or committed, so
        # the dispatcher falls back to v1 with the case untouched.
        # A case already pinned 2 keeps its schema whatever a
        # re-plan says.
        _record_event_safe(store, "plan_v2_declined", {
            "case_id": case_id, "template": template_id,
            "used_fallback": used_fallback})
        return False
    plan["plan_rev"] = 1
    plan["identity"] = identity
    _post_plan_summary_v2(store, case_id, plan, orch,
                          fallback=used_fallback)
    with store.transaction() as cur:
        _kv_set(cur, _kv_key(case_id, "plan"), dict(
            plan, validation_log=log, used_fallback=used_fallback))
        _kv_set(cur, _kv_key(case_id, "brief"), identity)
        orch["schema"] = 2
        orch.setdefault("stage", 0)
        _kv_set(cur, _kv_key(case_id, "orch"), orch)
        dataflow.insert_nodes(cur, case_id, plan)
        _release_ready_v2(cur, store, case_id, plan, orch, client)
        _bump_phase(cur, case_id, "WORK")
    board.ensure_post(store, case_id, orch)
    return True


def _input_snapshot(plan, node, live_commits):
    """Fixed input versions for one node launch (design 3.5):
    blocking inputs plus whatever optional inputs are committed."""
    artifacts = {a["id"]: a for a in plan["artifacts"]}
    snapshot = []
    for item in node["inputs"]:
        commit_row = live_commits.get(item["artifact"])
        if commit_row is None:
            continue
        artifact = artifacts[item["artifact"]]
        snapshot.append({
            "artifact": item["artifact"], "mode": item["mode"],
            "path": artifact["path"], "sha256": commit_row["sha256"],
            "stored_path": commit_row["stored_path"],
            "attempt": commit_row["attempt"],
            "committed_at": commit_row["committed_at"],
            "owner_node": artifact["owner"]})
    return snapshot


def _missing_prev(cur, case_id, node_id):
    row = cur.execute(
        "SELECT value FROM idempotency WHERE key=?",
        ("node_missing:%s" % case_id,)).fetchone()
    if not row:
        return None
    return (_decode_json(row[0], {}) or {}).get(node_id)


def _integrator_poke(plan, node):
    """(poker, context_note) for a node that ended without its
    output. The poke is backstage Lite's short turn (user
    direction 2026-12-12, superseding the 2026-12-11
    integrator-own-words rule for the poke only; the takeover
    declaration in _dispatch_poke remains the seat's own). The
    note tells the retrying worker that Lite poked in the room
    and, when there is a distinct integrator, that the
    integrator is waiting on this output."""
    integrator = next(
        (n for n in plan["nodes"] if n.get("role") == "integrator"),
        None)
    integrator_seat = (integrator or {}).get("seat")
    label = node.get("name") or node["id"]
    if integrator_seat and integrator_seat != node.get("seat"):
        try:
            integrator_name = seats.get(integrator_seat)["display"]
        except Exception:
            integrator_name = integrator_seat
        note = ("裏方の Lite が部屋で催促しています。統合役の %s は、"
                "%s の成果物が無いため統合に入れず待っています。"
                % (integrator_name, label))
    else:
        note = ("裏方の Lite が部屋で催促しています。"
                "%s の成果物がまだありません。" % label)
    return "lite", note


def _dispatch_poke(store, cur, case_id, plan, orch, ev, missing,
                   last_text, takeover=False):
    """Post a one-line poke (or takeover declaration) in the room.

    The poke is backstage Lite's turn on the handover lane (user
    direction 2026-12-12): the content is a fully specified
    one-liner with no work attached, so it does not spend a
    seat's quota. Lite must not promise acceptance terms (e.g.
    an annotated partial is fine) -- that is the integrator's
    call, not the backstage's. The takeover declaration stays
    the reassigned seat's own turn: it is a commitment to make
    the thing itself, not a nudge. Either way the turn runs in
    parallel with the worker's retry; the node's landing
    judgement does not depend on it."""
    node = ev["node"]
    try:
        worker_name = seats.get(
            ev.get("orig_seat") or node.get("seat"))["display"]
    except Exception:
        worker_name = ev.get("orig_seat") or node.get("seat") or ""
    missing_ids = [m.get("artifact") if isinstance(m, dict) else m
                   for m in (missing or [])]
    missing_ids = [m for m in missing_ids if m]
    label = node.get("name") or node["id"]
    from . import dataflow
    seq = next(i for i, n in enumerate(plan["nodes"])
               if n["id"] == node["id"])
    if takeover:
        poker = node.get("seat")  # already reassigned to integrator
        situation = (
            "%s が担当工程「%s」を %d 回試しても成果物（%s）を"
            "出せませんでした。あなたがこの工程を引き継いで、"
            "自分で作ることにしました。"
            % (worker_name, label, ev["attempt"],
               "、".join(missing_ids) or "成果物"))
        instruction = (
            "【引き継ぎの一言】\n%s\n"
            "そのことを部屋に一言で伝えてください。\n"
            "道具は使わず、この一言だけを返してください。"
            % situation)
        input_ref = _dispatch_snapshot(
            resident=poker, instruction=instruction,
            channel_id=orch.get("channel_id"),
            thread_root_id=str(orch["post_id"]), until_post_id=None)
    else:
        poker = "lite"
        integrator = next(
            (n for n in plan["nodes"]
             if n.get("role") == "integrator"), None)
        integrator_seat = (integrator or {}).get("seat")
        waiting = ""
        if integrator_seat and integrator_seat != node.get("seat"):
            try:
                integrator_name = seats.get(
                    integrator_seat)["display"]
            except Exception:
                integrator_name = integrator_seat
            waiting = ("統合役の %s は統合に入れず待っています。"
                       % integrator_name)
        situation = (
            "%s が担当工程「%s」を終えたはずなのに、成果物（%s）"
            "がありません。%s相手の最後の発言: 「%s」"
            % (worker_name, label,
               "、".join(missing_ids) or "成果物", waiting,
               (last_text or "")[:300]))
        instruction = (
            "【裏方としての一言】\n"
            "あなたは討議ルームの裏方です。%s\n"
            "相手に、仕上がっていないことを指摘して早く出すよう"
            "催促する一言を部屋に投稿してください。相手の名前で"
            "呼びかけ、1〜2文で書いてください。未確定のままで"
            "よい等の受入条件の変更は言わないでください。"
            "この一言だけを返してください。"
            % situation)
        input_ref = {
            "thread_root_id": str(orch["post_id"]),
            "until_post_id": None,
            "instruction": instruction,
            "channel_id": orch.get("channel_id"),
            "lane": "handover", "resident": "lite",
            "timeout_s": 180, "lite_timeout_s": 120,
        }
    input_ref["poke"] = True
    return control.gated_create_dispatch(
        store, case_id=case_id, source_turn_id=str(orch["post_id"]),
        ordinal=dataflow.node_ordinal(seq, ev["attempt"]) + 8,
        target_resident=poker, instruction=instruction,
        input_ref=input_ref, kind="phase", _cur=cur)

def _release_ready_v2(cur, store, case_id, plan, orch, client=None):
    """Create dispatches for every ready node, in the caller's
    transaction (design 3.5 release_ready). Deterministic ordinals
    make a repeated pass idempotent."""
    from . import dataflow
    rev = plan.get("plan_rev") or 1
    rows = dataflow.load_states(cur, case_id, rev)
    states = {nid: row["status"] for nid, row in rows.items()}
    commits = dataflow.load_live_commits(cur, case_id, rev)
    created = []
    seq_of = {node["id"]: seq for seq, node in enumerate(plan["nodes"])}
    until = _latest_thread_post_id(
        client, orch["post_id"], orch.get("channel_id"))
    for node_id in dataflow.ready_nodes(plan, states, commits):
        node = next(n for n in plan["nodes"] if n["id"] == node_id)
        attempt = rows[node_id]["attempt"] + 1
        snapshot = _input_snapshot(plan, node, commits)
        missing_prev = _missing_prev(cur, case_id, node_id)
        reason = rows[node_id].get("reason") or ""
        takeover_from = (reason.split(":", 1)[1]
                         if reason.startswith("takeover:") else None)
        instruction = dataflow.render_instruction(
            plan, node, snapshot, attempt,
            missing_prev=missing_prev,
            violations=_node_violations(cur, case_id).get(node_id),
            takeover_from=takeover_from,
            poke=(_integrator_poke(plan, node)[1]
                  if attempt > 1 and missing_prev
                  and not takeover_from else None))
        input_ref = _dispatch_snapshot(
            resident=node["seat"], instruction=instruction,
            channel_id=orch.get("channel_id"),
            thread_root_id=str(orch["post_id"]), until_post_id=until,
            effort_tier="max")
        input_ref["node_id"] = node_id
        input_ref["attempt"] = attempt
        dispatch_id = control.gated_create_dispatch(
            store, case_id=case_id, source_turn_id=str(orch["post_id"]),
            ordinal=dataflow.node_ordinal(seq_of[node_id], attempt),
            target_resident=node["seat"], instruction=instruction,
            input_ref=input_ref,
            kind="phase", _cur=cur)
        if dispatch_id is None:
            continue  # gate refused (case state): node stays PENDING
        dataflow.mark(cur, case_id, rev, node_id, "RUNNING",
                      attempt=attempt, dispatch_id=dispatch_id,
                      snapshot=snapshot)
        created.append(dispatch_id)
    if created:
        _kv_append(cur, _kv_key(case_id, "work"), created)
    return created


def _triage_plan(triage, instruction, seats, all_addressed=False):
    """triage.plan behind the contract's validity gate; None when unusable.

    Nominee coverage is re-checked here (2026-12-17) so no planner
    path can drop a nominated seat: a missing nominee makes the plan
    unusable and the caller dispatches every nominee in parallel."""
    try:
        plan = triage.plan(instruction, seats, all_addressed=all_addressed)
    except Exception:
        return None
    if not isinstance(plan, dict) or not plan.get("assignments"):
        return None
    try:
        ok, _errors = triage.validate_plan(
            plan, seats, max_assignments=len(seats),
            required_seats=None if all_addressed else list(seats))
    except Exception:
        ok = False
    return plan if ok else None


def _plan_summary(plan):
    lines = []
    for assignment in plan.get("assignments") or []:
        lines.append("- %s: %s (scope: %s)%s" % (
            assignment.get("seat"), assignment.get("task"),
            assignment.get("scope"),
            "" if assignment.get("required") else " (optional)"))
    lines.append("integrator: %s" % plan.get("integrator"))
    return "\n".join(lines)


# DRAFT: wait on the valve, retry it, or fan the plan out to the seats.

def _advance_draft(store, case_id, client):
    orch = _kv_get(store, _kv_key(case_id, "orch")) or {}
    post_id = orch.get("post_id")
    if not post_id:
        return False
    draft_id = _kv_get(store, _kv_key(case_id, "draft"))
    status = _dispatch_status(store, draft_id)
    if status is None:
        return False
    accepted = draft_id in _accepted_ids(store, case_id)
    if accepted or status == "SUCCEEDED":
        if not _kv_get(store, _kv_key(case_id, "plan")):
            return _divide_and_fanout(store, case_id, orch, client)
        return _fan_out_work(store, case_id, orch, post_id, client)
    if status in ("FAILED", "DEAD"):
        return _retry_or_block_valve(store, case_id, orch, post_id,
                                     valve="draft", ordinal=DRAFT_ORDINAL,
                                     source_suffix="draft",
                                     reason="draft_failed",
                                     max_retries=MAX_DRAFT_RETRIES)
    return False  # QUEUED / RUNNING / LEASED: the valve is still turning


# Dispatch-side chunking for slow, per-generation-capped seats
# (a thin shaping layer before dispatch)
# に投げ、結果を統合して返す"). The caller asks normally; when a
# chunk_dispatch seat's assignment carries an enumeration of >=3
# items, the fan-out splits it into groups of up to _CHUNK_GROUP
# items and dispatches them in parallel under the same case; the
# existing WORK barrier and integration step merge the results.
# Non-enumerated prose is never split (it cannot be cut safely).
_CHUNK_ORDINAL_BASE = 200
_CHUNK_GROUP = 5
_CHUNK_MAX = 20
_ITEM_LINE = re.compile(
    r"^\s*(?:\d{1,3}[.、．)]|[（(]\d{1,3}[)）]|[-・*●]\s)\s*")


def _split_enumerated(task):
    """(preamble, items) when the text enumerates >=3 items, else None."""
    lines = (task or "").split("\n")
    starts = [i for i, ln in enumerate(lines) if _ITEM_LINE.match(ln)]
    if len(starts) < 3:
        return None
    preamble = "\n".join(lines[:starts[0]]).strip()
    items, cur = [], None
    for ln in lines[starts[0]:]:
        if _ITEM_LINE.match(ln):
            if cur is not None:
                items.append(cur)
            cur = ln
        elif cur is not None:
            cur += "\n" + ln
    if cur is not None:
        items.append(cur)
    if len(items) < 3:
        return None
    return preamble, items


def _chunk_assignment_texts(assignment):
    """Per-chunk task texts for a chunk_dispatch seat, or None."""
    seat = assignment.get("seat")
    if not seat or not seats.chunk_dispatch(seat):
        return None
    split = _split_enumerated(assignment.get("task") or "")
    if not split:
        return None
    preamble, items = split
    groups = [items[i:i + _CHUNK_GROUP]
              for i in range(0, len(items), _CHUNK_GROUP)]
    if len(groups) < 2 or len(groups) > _CHUNK_MAX:
        return None
    texts = []
    for k, group in enumerate(groups, 1):
        head = (preamble + "\n") if preamble else ""
        texts.append("%s（分割 %d/%d: 次の項目だけを担当してください）\n%s"
                     % (head, k, len(groups), "\n".join(group)))
    return texts


def _fan_out_work(store, case_id, orch, post_id, client):
    plan = _kv_get(store, _kv_key(case_id, "plan")) or {}
    assignments = plan.get("assignments") or []
    plan_ref = plan.get("plan_ref") or ("%s#1" % case_id)
    from . import case_identity
    case_header = case_identity.header(plan.get("identity"), plan_ref)
    until_post_id = _latest_thread_post_id(client, str(post_id),
                                           orch.get("channel_id"))
    with store.transaction() as cur:
        created = []
        created_groups = []
        for offset, assignment in enumerate(assignments):
            seat = assignment.get("seat")
            chunk_texts = _chunk_assignment_texts(assignment)
            if chunk_texts:
                variants = [
                    (text, _CHUNK_ORDINAL_BASE + offset * _CHUNK_MAX + j)
                    for j, text in enumerate(chunk_texts)]
            else:
                variants = [(assignment.get("task") or "",
                             WORK_ORDINAL_BASE + offset)]
            group = []
            for task_text, ordinal in variants:
                instruction = case_header + "%s\nscope: %s\nplan_ref: %s" % (
                    task_text, assignment.get("scope") or "", plan_ref)
                instruction += SAVE_ANCHOR
                if len(assignments) >= 2:
                    others = [a.get("seat") for a in assignments
                              if a.get("seat") != seat]
                    instruction += (
                        "\n相談: 作業中に他の担当席へ相談・追加依頼ができます。"
                        "返答の最後に {\"dispatches\": [{\"target_resident\": "
                        "\"<席id>\", \"instruction\": \"<内容>\"}]} という"
                        "JSONを1つ付けると、その席への派遣になります。"
                        "相談できる相手: %s" % ", ".join(others))
                dispatch_id = control.gated_create_dispatch(
                    store, case_id=case_id, source_turn_id=str(post_id),
                    ordinal=ordinal, target_resident=seat,
                    instruction=instruction,
                    input_ref=_dispatch_snapshot(
                        resident=seat, instruction=instruction,
                        channel_id=orch.get("channel_id"),
                        thread_root_id=str(post_id),
                        until_post_id=until_post_id, effort_tier="max"),
                    kind="phase", _cur=cur)
                created.append(dispatch_id)
                group.append(dispatch_id)
            created_groups.append(group)
        # The creation ordinals (10+i) live in the idempotency keys only;
        # the kv row keeps the assignment order for the WORK phase. A
        # chunk_dispatch assignment creates several dispatches, so the
        # flat "work" list can be longer than the assignment list; the
        # per-assignment grouping is kept alongside it (audit #19).
        _kv_set(cur, _kv_key(case_id, "work"), created)
        _kv_set(cur, _kv_key(case_id, "work_groups"), created_groups)
        _bump_phase(cur, case_id, "WORK")
    return True


# WORK: wait for the seat dispatches, then open the finalize valve.

def _advance_work(store, case_id, client):
    orch = _kv_get(store, _kv_key(case_id, "orch")) or {}
    if _plan_schema(orch) == 2:
        return _advance_work_v2(store, case_id, client, orch)
    return _advance_work_v1(store, case_id, client)


def _node_outcome_lines(store, case_id, plan):
    from . import dataflow
    with store.transaction() as cur:
        rows = dataflow.load_states(cur, case_id, plan.get("plan_rev") or 1)
    lines = []
    for node in plan["nodes"]:
        row = rows.get(node["id"]) or {}
        lines.append("- %s: %s %s" % (
            node.get("name") or node["id"], node["seat"],
            row.get("status") or ""))
    return lines


def _node_violations(cur, case_id):
    raw = cur.execute(
        "SELECT value FROM idempotency WHERE key=?",
        ("node_violations:%s" % case_id,)).fetchone()
    if not raw:
        return {}
    return _decode_json(raw[0], {}) or {}


def _settle_node_v2(cur, case_id, plan, ev, result, rows):
    """Commit an ended node's outputs and run the stage-2 audit
    (scope scan + stale-input check). Returns "done", or "violation"
    when enforcement is on and a high-severity event routes the node
    back through the repair path instead of DONE (design 5.4 C)."""
    from . import audit, dataflow
    rev = plan.get("plan_rev") or 1
    dataflow.commit(cur, case_id, rev, ev["attempt"], result.commits)
    audit.scan_scope(cur, case_id, plan, ev, rows)
    audit.check_stale_inputs(cur, case_id, plan, ev["node_id"],
                             result.commits, ev["attempt"])
    if audit.enforce_mode() == "high":
        highs = audit.high_violations(
            cur, case_id, ev["node_id"], ev["dispatch_id"])
        if highs:
            vmap = _node_violations(cur, case_id)
            vmap[ev["node_id"]] = highs
            _kv_set(cur, "node_violations:%s" % case_id, vmap)
            if ev["attempt"] < dataflow.MAX_NODE_ATTEMPTS:
                dataflow.mark(cur, case_id, rev, ev["node_id"],
                              "PENDING", reason="scope_violation")
            else:
                dataflow.mark(cur, case_id, rev, ev["node_id"],
                              "BLOCKED", reason="scope_violation")
            return "violation"
    dataflow.mark(cur, case_id, rev, ev["node_id"], "DONE")
    return "done"


def _close_check_v2(store, case_id, plan, orch):
    """Stage 3 close check: when a v2 case leaves WORK (integrated,
    blocked or stalled), replay its ledger against the invariants
    and record every violation into audit_events, with one summary
    notice to the room. Verification only -- it never changes the
    outcome. Best-effort: a checker failure is recorded as an event
    and swallowed so it cannot wedge the pipeline."""
    from . import invariants
    try:
        with store.transaction() as cur:
            violations = invariants.check_case(cur, case_id)
            if violations:
                invariants.record_violations(
                    cur, case_id, plan.get("plan_rev") or 1, violations)
            engine.record_event(cur, "invariant_check", {
                "case_id": case_id,
                "violations": [v.code for v in violations]})
    except Exception as exc:
        _record_event_safe(store, "invariant_check_failed",
                           {"case_id": case_id,
                            "error": str(exc)[:200]})
        return
    if not violations:
        return
    counts = {}
    for v in violations:
        counts[v.code] = counts.get(v.code, 0) + 1
    summary = "、".join("%s %d件" % (code, counts[code])
                         for code in sorted(counts))
    channel_id = orch.get("channel_id")
    if not channel_id:
        return
    try:
        with store.transaction() as cur:
            control._enqueue_notice(
                cur, case_id=case_id,
                render_key=("notice", case_id, "invariants"),
                message="事後検証で不変条件の違反を検出しました"
                        "（%s）。詳細は監査記録に残しています。"
                        % summary,
                channel_id=channel_id, resident="lite")
    except Exception:
        pass


# Seats never picked for an idle takeover (host-configured).
_TAKEOVER_EXCLUDED = settings.NON_ASSIGNABLE_SEATS


def _takeover_seat(cur, plan, node, integrator):
    """Who takes over an exhausted required node (2026-12-11).

    Prefer a seat with free hands over the integrator: not the
    failed seat, not already carrying a node in this plan (the
    integrator included -- it should not end up writing the draft
    and integrating it), no RUNNING plan node anywhere, and not in
    lane cooldown. Registry order keeps the choice deterministic;
    availability, not a fixed role, decides. Falls back to the
    integrator when no idle seat qualifies.
    """
    plan_seats = {n.get("seat") for n in plan.get("nodes", [])}
    try:
        busy = {r[0] for r in cur.execute(
            "SELECT DISTINCT seat FROM plan_nodes "
            "WHERE status='RUNNING'")}
    except Exception:
        busy = set()
    try:
        cooling = {r[0] for r in cur.execute(
            "SELECT lane_name FROM lane_runtime WHERE "
            "cooldown_until IS NOT NULL AND cooldown_until > "
            "strftime('%Y-%m-%dT%H:%M:%SZ','now')")}
    except Exception:
        cooling = set()
    for seat in seats.seat_ids():
        if seat in _TAKEOVER_EXCLUDED or seat in plan_seats:
            continue
        if seat in busy or seat in cooling:
            continue
        if not seats.integrator_eligible(seat):
            continue
        return seat
    return (integrator or {}).get("seat")


def _advance_work_v2(store, case_id, client, orch,
                     settle_only=False):
    """WORK for plan v2 cases (design 3.5): collect ended nodes, judge
    their output commits, propagate upstream blocks, release newly
    ready nodes, and exit through finalize/delivery once the
    integrator is DONE. A required node's failure blocks the case
    with the resume command in the notice."""
    from . import audit, dataflow
    post_id = orch.get("post_id")
    if not post_id:
        return False
    plan = _kv_get(store, _kv_key(case_id, "plan"))
    if not plan or not plan.get("nodes"):
        return False
    rev = plan.get("plan_rev") or 1
    rows = [{
        "id": r[0], "name": r[1], "sha256": r[2], "kind": r[3],
        "seat": r[4], "dispatch_id": r[5], "job_id": r[6],
        "spec_hash": r[7], "provenance": r[8], "size_bytes": r[9],
        "stored_path": r[10], "created_at": r[11]} for r in store.fetchall(
            "SELECT id, name, sha256, kind, seat, dispatch_id, job_id, "
            "spec_hash, provenance, size_bytes, stored_path, created_at "
            "FROM registry WHERE dispatch_id IN "
            "(SELECT id FROM dispatches WHERE case_id=?) "
            "OR (dispatch_id IS NULL AND seat='journal' AND name IN (%s))"
            % ",".join("?" * len(plan.get("artifacts") or [])),
            (case_id,) + tuple(
                "auto/journal/" + a["path"]
                for a in (plan.get("artifacts") or [])))]
    changed = False
    outcome = ("running", {})
    with store.transaction() as cur:
        # Late-commit recheck: a node parked as output_missing may
        # have its sweep rows land after the first judgement; commit
        # them instead of spending the retry.
        states = dataflow.load_states(cur, case_id, rev)
        for node in plan["nodes"]:
            row = states.get(node["id"]) or {}
            if (row.get("status") != "PENDING"
                    or row.get("reason") != "output_missing"
                    or not row.get("dispatch_id")):
                continue
            status, ended_at, owner_ids = dataflow.dispatch_family(
                cur, case_id, row["dispatch_id"])
            if status != "SUCCEEDED":
                continue
            started_row = cur.execute(
                "SELECT created_at FROM dispatches WHERE id=?",
                (row["dispatch_id"],)).fetchone()
            ev = {"node_id": node["id"], "node": node,
                  "attempt": row["attempt"],
                  "dispatch_id": row["dispatch_id"],
                  "owner_ids": owner_ids, "ended_at": ended_at,
                  "started_at": started_row[0] if started_row else None,
                  "input_snapshot": json.loads(
                      row.get("input_snapshot") or "[]")}
            result = audit.check_outputs(cur, case_id, plan, ev, rows)
            if result.ok:
                _settle_node_v2(cur, case_id, plan, ev, result, rows)
                changed = True
        for ev in dataflow.collect_ended(cur, case_id, plan):
            changed = True
            if ev["dispatch_status"] in ("FAILED", "DEAD", "CANCELLED"):
                dataflow.mark(cur, case_id, rev, ev["node_id"], "FAILED",
                              reason=ev["dispatch_status"].lower())
                continue
            result = audit.check_outputs(cur, case_id, plan, ev, rows)
            if result.ok:
                _settle_node_v2(cur, case_id, plan, ev, result, rows)
                continue
            missing = result.missing
            raw = cur.execute(
                "SELECT value FROM idempotency WHERE key=?",
                ("node_missing:%s" % case_id,)).fetchone()
            missing_map = {}
            if raw:
                missing_map = _decode_json(raw[0], {}) or {}
            missing_map[ev["node_id"]] = missing
            _kv_set(cur, "node_missing:%s" % case_id, missing_map)
            integrator = next(
                (n for n in plan["nodes"]
                 if n.get("role") == "integrator"), None)
            takeover_seat = _takeover_seat(
                cur, plan, ev["node"], integrator)
            takeover = (
                not settle_only
                and ev["attempt"] >= dataflow.MAX_NODE_ATTEMPTS
                and takeover_seat
                and takeover_seat != ev["node"].get("seat")
                and ev["node"].get("participation") == "required")
            if ev["attempt"] < dataflow.MAX_NODE_ATTEMPTS:
                dataflow.mark(cur, case_id, rev, ev["node_id"], "PENDING",
                              reason="output_missing")
            elif takeover:
                # An idle seat (or, failing that, the integrator)
                # makes it instead of blocking the case on a human
                # (user direction 2026-12-11): the node is
                # reassigned for one more attempt.
                try:
                    orig_seat = seats.get(
                        ev["node"].get("seat"))["display"]
                except Exception:
                    orig_seat = ev["node"].get("seat")
                ev["orig_seat"] = ev["node"].get("seat")
                ev["node"]["seat"] = takeover_seat
                _kv_set(cur, _kv_key(case_id, "plan"), plan)
                cur.execute(
                    "UPDATE plan_nodes SET seat=? WHERE case_id=? "
                    "AND plan_rev=? AND node_id=?",
                    (takeover_seat, case_id, rev, ev["node_id"]))
                dataflow.mark(
                    cur, case_id, rev, ev["node_id"], "PENDING",
                    reason="takeover:%s" % orig_seat)
                _dispatch_poke(store, cur, case_id, plan, orch, ev,
                               missing, "", takeover=True)
                continue
            else:
                dataflow.mark(cur, case_id, rev, ev["node_id"], "BLOCKED",
                              reason="output_missing")
            last_row = cur.execute(
                "SELECT result FROM dispatches WHERE id=?",
                (ev["dispatch_id"],)).fetchone()
            last_text = ""
            if last_row and last_row[0]:
                try:
                    last_text = json.loads(last_row[0]).get("text") or ""
                except (TypeError, ValueError):
                    last_text = last_row[0]
            if not settle_only:
                _dispatch_poke(store, cur, case_id, plan, orch, ev,
                               missing, last_text)
        dataflow.propagate_blocked(cur, case_id, plan)
        if settle_only:
            return changed
        if _release_ready_v2(cur, store, case_id, plan, orch, client):
            changed = True
        outcome = dataflow.case_outcome(cur, case_id, plan)
        if outcome[0] == "blocked":
            detail = outcome[1]
            _block_case(
                cur, case_id, "node_blocked",
                "ノード %s が %s（理由: %s）で停止しました。再開するには "
                "/harness resume-node %s %s を投稿してください。"
                % (detail.get("node_id"), detail.get("status"),
                   detail.get("reason"), case_id, detail.get("node_id")))
        elif outcome[0] == "stalled":
            _block_case(
                cur, case_id, "stalled",
                "進められるノードが無くなりました（%s）。状況を確認し、"
                "必要なら /harness resume-node %s <ノード> で再開して"
                "ください。" % (outcome[1].get("reason"), case_id))
    if outcome[0] in ("blocked", "stalled", "integrated"):
        _close_check_v2(store, case_id, plan, orch)
    if outcome[0] == "integrated":
        lines = _node_outcome_lines(store, case_id, plan)
        if (not _officer_abolished() and orch.get("valve") and orch.get(
                "valve_tier", "draft_finalize") == "draft_finalize"):
            paths = [a["path"] for a in plan.get("artifacts") or []
                     if a.get("final") or a.get("kind") == "deliverable"]
            return _open_finalize(store, case_id, orch, post_id, lines,
                                  deliverable_paths=paths)
        # _open_delivery expects the integrator SEAT in plan's
        # "integrator" slot; a v2 plan carries the node id there.
        integrator_node = next(
            (n for n in plan["nodes"] if n.get("role") == "integrator"),
            None)
        delivery_plan = dict(
            plan, integrator=(integrator_node or {}).get("seat"))
        return _open_delivery(
            store, case_id, orch, post_id, delivery_plan, lines)
    return changed


def _work_groups(store, case_id, assignments, work_ids):
    """Dispatch ids grouped per assignment (chunk_dispatch aware).

    Prefers the grouping recorded at fan-out; for cases fanned out
    before it existed, recomputes the chunk counts from the plan.
    A residual mismatch (e.g. chunk config changed mid-case) puts
    the surplus ids in the last group rather than deadlocking the
    WORK barrier on a length check (audit #19).
    """
    stored = _kv_get(store, _kv_key(case_id, "work_groups"))
    if isinstance(stored, list) and len(stored) == len(assignments):
        groups = [[item for item in group if isinstance(item, str)]
                  if isinstance(group, list) else []
                  for group in stored]
        if [item for group in groups for item in group] == list(work_ids):
            return groups
    counts = [len(_chunk_assignment_texts(assignment) or (None,))
              for assignment in assignments]
    if sum(counts) != len(work_ids):
        counts = [1] * len(assignments)
        counts[-1] += len(work_ids) - len(assignments)
    groups, pos = [], 0
    for count in counts:
        groups.append(list(work_ids[pos:pos + count]))
        pos += count
    return groups


def _advance_work_v1(store, case_id, client):
    orch = _kv_get(store, _kv_key(case_id, "orch")) or {}
    post_id = orch.get("post_id")
    if not post_id:
        return False
    repair_id = orch.get("repair_id")
    if repair_id:
        status = _dispatch_status(store, repair_id)
        if status is None or status not in TERMINAL_DISPATCH_STATUSES:
            return False  # the repair is still in flight: wait
        with store.transaction() as cur:
            orch.pop("repair_id", None)
            _kv_set(cur, _kv_key(case_id, "orch"), orch)
        if status != "SUCCEEDED" or _gate_failures(orch):
            return _block_deliverable(store, case_id, orch)
        # Repaired: fall through to the normal exit below.
    work_ids = _kv_get(store, _kv_key(case_id, "work")) or []
    plan = _kv_get(store, _kv_key(case_id, "plan")) or {}
    assignments = plan.get("assignments") or []
    # Chunked assignments create more dispatches than assignments;
    # only a shortage (a missing dispatch) cannot advance (#19).
    if not work_ids or not assignments or len(work_ids) < len(assignments):
        return False
    placeholders = ",".join("?" * len(work_ids))
    status_by_id = dict(store.fetchall(
        "SELECT id, status FROM dispatches WHERE id IN (%s)" % placeholders,
        work_ids))
    if any(status_by_id.get(dispatch_id) not in TERMINAL_DISPATCH_STATUSES
           for dispatch_id in work_ids):
        return False  # a dispatch is still in flight: wait
    outcome_lines = []
    for assignment, group in zip(
            assignments,
            _work_groups(store, case_id, assignments, work_ids)):
        statuses = [status_by_id[dispatch_id] for dispatch_id in group]
        outcome_lines.append("- %s: %s (scope: %s) -> %s%s" % (
            assignment.get("seat"), assignment.get("task"),
            assignment.get("scope"), ", ".join(statuses),
            "" if assignment.get("required") else " (optional)"))
        if assignment.get("required") and any(
                status in ("FAILED", "DEAD")
                and dispatch_id not in _accepted_ids(store, case_id)
                for dispatch_id, status in zip(group, statuses)):
            return _block_work_failure(store, case_id, orch)
    integration = _advance_integration(store, case_id, orch, post_id,
                                       plan, work_ids, outcome_lines)
    if integration is not None:
        return integration
    missing = _gate_failures(orch)
    if missing and _accepted_ids(store, case_id).intersection(work_ids):
        with store.transaction() as cur:
            engine.record_event(cur, "deliverable_gate_waived", {
                "case_id": case_id, "missing": missing})
        missing = []
    if missing:
        return _repair_or_block(store, case_id, orch, post_id, plan,
                                missing)
    if (_officer_abolished() or not orch.get("valve", True) or orch.get(
            "valve_tier", "draft_finalize") != "draft_finalize"):
        # No mechanical completion (user, 2026-12-07): a light case
        # closes only when its last assignee -- the plan's
        # integrator -- has looked at the deliverables and judges
        # them done. Heavy cases go to the valve seat instead.
        return _open_delivery(store, case_id, orch, post_id, plan,
                              outcome_lines)
    return _open_finalize(store, case_id, orch, post_id, outcome_lines)


def _published_artifact_lines(store, work_ids):
    from . import registry
    lines = []
    seen = set()
    for dispatch_id in work_ids:
        # Credit comes from the change journal (registry.credited_rows),
        # the same source the completion posts use: the old registry
        # rows were written by whichever dispatch's sweep ran first,
        # so this list once showed one case's deliverable under
        # another case (and missed the real owner's entirely).
        seat = ""
        row = store.scalar(
            "SELECT input_ref FROM dispatches WHERE id=?",
            (dispatch_id,))
        if row and row[0]:
            seat = _decode_json(row[0], {}).get("resident") or ""
        labeled = [(credited["display_path"], seat) for credited in
                   registry.credited_rows(
                       store, dispatch_id=dispatch_id,
                       workspace_dir=WORKSPACE_DIR)]
        # Union in this dispatch's own registry rows (every
        # provenance, as before the journal): a row exists only
        # because this dispatch published the file itself, so it is
        # the seat's own claim -- and it covers files the journal
        # has not observed (e.g. written before the journal's
        # baseline). Nothing writes rows under another dispatch any
        # more, so the old sweep theft cannot recur through here.
        labeled += [(registry.display_path(row, WORKSPACE_DIR),
                     row.get("seat") or seat) for row in
                    registry.list_for_dispatch(store, dispatch_id)]
        for path, label in labeled:
            if not path or path in seen:
                continue
            seen.add(path)
            lines.append("- %s（%s）" % (path, label))
    return lines


def _advance_integration(store, case_id, orch, post_id, plan, work_ids,
                         outcome_lines):
    """Stage 0 (v2 design): the integrator's post-barrier dispatch.

    Once every assignment is terminal, the plan's integrator gets ONE
    extra dispatch (INTEGRATE_ORDINAL) to merge the seats' published
    artifacts into a single case result, before the deliverable gate
    and the delivery/finalize exit. Returns True/False when this cycle
    is consumed by the integration step (created / still in flight),
    or None when the caller proceeds with the normal exit --
    integration already done, not applicable, or just finished (a
    failure is folded into outcome_lines). A failed integration never
    blocks the case: the deliverable gate still guards the exit.
    """
    integration_id = orch.get("integration_id")
    if integration_id:
        status = _dispatch_status(store, integration_id)
        if status is None or status not in TERMINAL_DISPATCH_STATUSES:
            return False  # still in flight: wait
        with store.transaction() as cur:
            orch.pop("integration_id", None)
            orch["integration_done"] = True
            _kv_set(cur, _kv_key(case_id, "orch"), orch)
            engine.record_event(cur, "integration_finished", {
                "case_id": case_id, "integration": integration_id,
                "status": status})
        if status != "SUCCEEDED":
            outcome_lines.append("- 統合: %s（統合なしで続行）" % status)
        return None
    if orch.get("integration_done"):
        return None
    assignments = plan.get("assignments") or []
    integrator = plan.get("integrator") or (
        assignments[-1].get("seat") if assignments else None)
    if not plan.get("identity") or len(assignments) < 2 or not integrator:
        # Not applicable: a pre-stage-0 plan (no frozen identity), a
        # single-seat plan (nothing to integrate), or no integrator.
        with store.transaction() as cur:
            orch["integration_done"] = True
            _kv_set(cur, _kv_key(case_id, "orch"), orch)
        return None
    from . import case_identity
    artifacts = _published_artifact_lines(store, work_ids)
    instruction = case_identity.header(
        plan.get("identity"),
        plan.get("plan_ref")) + INTEGRATION_TEMPLATE.format(
        ws=WORKSPACE_DIR, outcomes="\n".join(outcome_lines),
        artifacts="\n".join(artifacts) if artifacts else "（なし）",
        instruction=orch.get("instruction") or "") + SAVE_ANCHOR
    with store.transaction() as cur:
        integration_id = control.gated_create_dispatch(
            store, case_id=case_id, source_turn_id=str(post_id),
            ordinal=INTEGRATE_ORDINAL, target_resident=integrator,
            instruction=instruction,
            input_ref=_dispatch_snapshot(
                resident=integrator, instruction=instruction,
                channel_id=orch.get("channel_id"),
                thread_root_id=str(post_id),
                until_post_id=str(post_id), effort_tier="max"),
            kind="phase", _cur=cur)
        if integration_id is None:
            orch["integration_done"] = True
            _kv_set(cur, _kv_key(case_id, "orch"), orch)
            engine.record_event(cur, "integration_unavailable", {
                "case_id": case_id})
            return None
        orch["integration_id"] = integration_id
        _kv_set(cur, _kv_key(case_id, "orch"), orch)
        engine.record_event(cur, "integration_dispatched", {
            "case_id": case_id, "integration": integration_id,
            "integrator": integrator})
    return True


def _repair_or_block(store, case_id, orch, post_id, plan, missing):
    """Deliverable-existence gate (2026-12-07): the agenda named files
    that are not in the shared workspace although every seat reported
    success (the menu drill closed DONE with no file; the vibe and
    codebuddy lanes run in scratch directories, so a bare filename
    never reaches the shared tree). One repair dispatch to the plan's
    integrator; if the gate refuses or no integrator exists, BLOCKED.
    """
    assignments = plan.get("assignments") or []
    integrator = plan.get("integrator") or (
        assignments[0].get("seat") if assignments else None)
    if orch.get("repairs", 0) >= 1 or not integrator:
        return _block_deliverable(store, case_id, orch)
    from . import case_identity
    instruction = case_identity.header(
        plan.get("identity"),
        plan.get("plan_ref")) + REPAIR_TEMPLATE.format(
        names=", ".join(missing), ws=WORKSPACE_DIR,
        instruction=orch.get("instruction") or "")
    with store.transaction() as cur:
        repair_id = control.gated_create_dispatch(
            store, case_id=case_id, source_turn_id=str(post_id),
            ordinal=92, target_resident=integrator,
            instruction=instruction,
            input_ref=_dispatch_snapshot(
                resident=integrator, instruction=instruction,
                channel_id=orch.get("channel_id"),
                thread_root_id=str(post_id),
                until_post_id=str(post_id), effort_tier="max"),
            kind="phase", _cur=cur)
        if repair_id is None:
            _block_case(cur, case_id, "deliverable_missing",
                        "named deliverables were not written: "
                        + ", ".join(missing))
            return True
        orch["repairs"] = orch.get("repairs", 0) + 1
        orch["repair_id"] = repair_id
        _kv_set(cur, _kv_key(case_id, "orch"), orch)
        engine.record_event(cur, "deliverable_repair", {
            "case_id": case_id, "missing": missing,
            "repair": repair_id})
    return True


def _block_deliverable(store, case_id, orch):
    missing = _gate_failures(orch)
    with store.transaction() as cur:
        orch["note"] = "deliverable_missing"
        _kv_set(cur, _kv_key(case_id, "orch"), orch)
        _block_case(cur, case_id, "deliverable_missing",
                    "named deliverables were not written: "
                    + ", ".join(missing or ["(repair failed)"]))
    return True


def _block_work_failure(store, case_id, orch):
    with store.transaction() as cur:
        orch["note"] = "required_failed"
        _kv_set(cur, _kv_key(case_id, "orch"), orch)
        _block_case(cur, case_id, "required_failed",
                    "a required seat assignment failed")
    return True


def _open_delivery(store, case_id, orch, post_id, plan, outcome_lines):
    """Open the resident-judged delivery turn for a no-valve case.

    The plan's integrator (or the last assignment's seat) receives
    every seat's outcome and decides: deliver (report headed with
    the delivery marker) or declare the work incomplete (headed
    with the incomplete marker), in which case the case blocks
    with that judgement on record instead of pretending to be done.
    """
    assignments = plan.get("assignments") or []
    integrator = plan.get("integrator") or (
        assignments[-1].get("seat") if assignments else None)
    if not integrator:
        with store.transaction() as cur:
            cur.execute(
                "UPDATE cases SET status='DONE', phase='CLOSED', "
                "updated_at=? WHERE id=?", (now_iso(), case_id))
            engine.record_event(cur, "case_closed", {
                "case_id": case_id, "kind": "work_no_assignments"})
        return True
    instruction = _render(
        DELIVERY_TEMPLATE, agenda=orch.get("instruction") or "",
        assignments="\n".join(outcome_lines))
    with store.transaction() as cur:
        delivery_id = control.gated_create_dispatch(
            store, case_id=case_id, source_turn_id=str(post_id),
            ordinal=DELIVERY_ORDINAL, target_resident=integrator,
            instruction=instruction,
            input_ref=_dispatch_snapshot(
                resident=integrator, instruction=instruction,
                channel_id=orch.get("channel_id"),
                thread_root_id=str(post_id),
                until_post_id=str(post_id), effort_tier="max"),
            kind="phase", _cur=cur)
        if delivery_id is None:
            _block_case(cur, case_id, "delivery_failed",
                        "the delivery dispatch could not be created")
            return True
        _kv_set(cur, _kv_key(case_id, "delivery"), delivery_id)
        _bump_phase(cur, case_id, "FINALIZE")
    return True


def _advance_delivery(store, case_id, client):
    orch = _kv_get(store, _kv_key(case_id, "orch")) or {}
    delivery_id = _kv_get(store, _kv_key(case_id, "delivery"))
    status = _dispatch_status(store, delivery_id)
    if status is None:
        return False
    if delivery_id in _accepted_ids(store, case_id):
        with store.transaction() as cur:
            orch["note"] = "delivery_accepted"
            _kv_set(cur, _kv_key(case_id, "orch"), orch)
            engine.set_case_status(cur, case_id, "DONE")
            _bump_phase(cur, case_id, "CLOSED")
        return True
    if status == "SUCCEEDED":
        text = _dispatch_result_text(store, delivery_id) or ""
        # Announcement-only delivery must not close the case
        # (a production case, 2026-12-13: send-back turn ended with
        # "残作業を実施中です…開始します" + a file list, no
        # 【未完成】, and the case closed DONE with the Unity
        # placement/capture still missing). Strip the file list;
        # if what remains only announces future work, block as
        # delivery_incomplete so the operator can send back again.
        body = text.split("作成・編集したファイル:")[0]
        if ("【未完成】" in text or (
                any(m in body for m in ("実施中です", "開始します",
                                        "これから", "実行します"))
                and not any(m in body for m in
                            ("完了", "納品", "できました", "確認済み")))):
            with store.transaction() as cur:
                orch["note"] = "delivery_incomplete"
                _kv_set(cur, _kv_key(case_id, "orch"), orch)
                _block_case(cur, case_id, "delivery_incomplete",
                            "the delivery assignee judged the work "
                            "incomplete")
            return True
        with store.transaction() as cur:
            engine.set_case_status(cur, case_id, "DONE")
            _bump_phase(cur, case_id, "CLOSED")
        return True
    if status in ("FAILED", "DEAD"):
        with store.transaction() as cur:
            orch["note"] = "delivery_failed"
            _kv_set(cur, _kv_key(case_id, "orch"), orch)
            _block_case(cur, case_id, "delivery_failed",
                        "the delivery dispatch failed")
        return True
    return False


def _lite_orientation(text, what):
    """One-paragraph Lite summary as orientation for a valve
    valve turn, only when the material is long enough to burden
    it. The original stays available; the summary never replaces
    it (a finalize judgement on a summary could miss defects).
    Returns "" on any failure."""
    if not text or len(text) < 2000:
        return ""
    if os.environ.get("GOUGI_LITE_SUMMARY", "1") == "0":
        return ""
    try:
        lite = hooks.get("lite_text")
        if lite is None:
            return ""
        summary, _model = lite(
            "次の%sを、作業担当が全体像を掴むための要約として"
            "5行以内でまとめてください。要約だけを出力する。\n\n%s"
            % (what, text[:12000]), timeout_s=30)
        summary = summary.strip()
        if summary:
            return "\n\n【Liteによる要約（全体像の把握用）】\n" + summary
    except Exception:
        pass
    return ""

_OFFICER_FINALIZE_LOG = os.environ.get(
    "GOUGI_FINALIZE_LOG", "gougi-finalize.jsonl")


def _finalize_log(row):
    """One line per single-shot finalize exit, written before the
    outcome is acted on (external review 2026-12-11: the old code
    logged only after a successful call, so every failure was
    silent and the log file never appeared)."""
    try:
        row = dict(row)
        row.setdefault("ts", datetime.now(timezone.utc).isoformat())
        with open(_OFFICER_FINALIZE_LOG, "a", encoding="utf-8") as f:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")
    except Exception:
        pass



def _finalize_wait(store, case_id, orch, wait):
    with store.transaction() as cur:
        orch["finalize_wait"] = wait
        _kv_set(cur, _kv_key(case_id, "orch"), orch)
        _bump_phase(cur, case_id, "FINALIZE")
    return True


def _quota_until(record, attempts):
    """Retry time for a failed officer call: Retry-After wins,
    else 2/5/15 minute backoff (external review 2026-12-11)."""
    ra = (record or {}).get("retry_after")
    try:
        secs = float(ra)
        if secs > 0:
            import random as _random
            return datetime.now(timezone.utc) + timedelta(
                seconds=secs + 15 + _random.uniform(0, 10))
    except (TypeError, ValueError):
        pass
    delay = (120, 300, 900)[min(attempts, 2)]
    return datetime.now(timezone.utc) + timedelta(seconds=delay)


def _rework_tickets(verdict, meta):
    """Tickets from a validated verdict: unmet requirements and
    blocker findings only, no officer thinking text."""
    sources = {s["id"]: s["text"] for s in meta.get("sources") or []}
    tickets = []
    for req in (verdict or {}).get("requirements") or []:
        if req.get("status") != "unmet":
            continue
        ev = (req.get("evidence") or [{}])[0]
        tickets.append({
            "req_id": req.get("id"),
            "source_ids": list(req.get("source_ids") or []),
            "source": " / ".join(sources.get(i, i)
                                 for i in req.get("source_ids") or []),
            "path": ev.get("path") or "",
            "anchor": ev.get("text") or "",
            "gap": req.get("gap") or "（gap未記入）",
            "fix": req.get("fix") or ""})
    for f in (verdict or {}).get("other_findings") or []:
        if f.get("severity") == "blocker":
            tickets.append({
                "req_id": "blocker", "source": "",
                "path": f.get("path") or "",
                "anchor": f.get("quote") or "",
                "gap": f.get("fix") or "（gap未記入）", "fix": ""})
    return tickets


def _single_shot_finalize(store, case_id, orch, deliverable_paths):
    """Single entry for every finalize attempt (tick, manual
    redrive, valve retry): claim in kv compare-and-set before the
    call, TTL 15 min (> call_officer timeout 600s), released in
    finally. A second entrant logs claim_busy and does nothing
    (measured 2026-12-11: manual redrive + tick double-called)."""
    import uuid as _uuid
    attempt_id = _uuid.uuid4().hex[:12]
    now = datetime.now(timezone.utc)
    with store.transaction() as cur:
        fresh = _kv_get(store, _kv_key(case_id, "orch")) or {}
        claim = fresh.get("finalize_claim") or {}
        try:
            claimed_at = datetime.fromisoformat(
                str(claim.get("ts")).replace("Z", "+00:00"))
        except ValueError:
            claimed_at = None
        if claimed_at and now - claimed_at < timedelta(minutes=15):
            _finalize_log({"case_id": case_id, "attempt_id": attempt_id, "reason": "claim_busy",
                           "attempt_id": attempt_id,
                           "holder": claim.get("attempt_id")})
            return True
        fresh["finalize_claim"] = {
            "attempt_id": attempt_id, "ts": now.isoformat()}
        _kv_set(cur, _kv_key(case_id, "orch"), fresh)
        orch = fresh
    try:
        return _single_shot_finalize_inner(
            store, case_id, orch, deliverable_paths,
            attempt_id=attempt_id)
    finally:
        with store.transaction() as cur:
            fresh = _kv_get(store, _kv_key(case_id, "orch")) or {}
            if (fresh.get("finalize_claim") or {}).get(
                    "attempt_id") == attempt_id:
                fresh.pop("finalize_claim", None)
                _kv_set(cur, _kv_key(case_id, "orch"), fresh)


def _single_shot_finalize_inner(store, case_id, orch, deliverable_paths,
                                attempt_id=None):
    """Flagged FINALIZE: evidence bundle + one officer call + code
    verdict. Returns True when handled (DONE recorded), False to
    fall through to the agent valve. Every exit logs one line with
    a reason (flag_off / no_files / call_failed / outcome)."""
    if os.environ.get("GOUGI_OFFICER_SINGLE_SHOT", "0") != "1":
        _finalize_log({"case_id": case_id, "attempt_id": attempt_id, "reason": "flag_off"})
        return False
    # Judge the deliverable, not every intermediate: manuscript +
    # research + review duplicated the deliverable 4x (58k chars,
    # measured 2026-12-11) and burned quota for no judgment value.
    paths = list(deliverable_paths or [])
    finals = [p for p in paths if p.endswith("deliverable.md")]
    if finals:
        paths = finals
    files, checks = [], []
    seen_hashes = set()
    for path in paths:
        try:
            text = pathlib.Path(path).read_text(
                encoding="utf-8", errors="replace")
            import hashlib as _hl
            digest = _hl.sha256(text.encode()).hexdigest()
            if digest in seen_hashes:
                continue
            seen_hashes.add(digest)
            files.append((path, text))
            checks.append(("nonempty:%s" % path,
                           "pass" if text.strip() else "fail"))
        except Exception as e:
            checks.append(("readable:%s" % path, "fail"))
            _finalize_log({"case_id": case_id, "attempt_id": attempt_id, "reason": "unreadable",
                           "path": path, "error": str(e)[:200]})
    if not files:
        _finalize_log({"case_id": case_id, "attempt_id": attempt_id, "reason": "no_files",
                       "paths": list(deliverable_paths or [])})
        return False
    try:
        of = hooks.get("finalize_bundle")
        ob = hooks.get("finalize_bounded")
        if of is None or ob is None:
            raise ImportError("finalize hooks not registered")
    except Exception as e:
        _finalize_log({"case_id": case_id, "attempt_id": attempt_id, "reason": "import_error",
                       "error": str(e)[:300]})
        return False
    # Mechanical gate first: a failed check is REWORK without
    # spending an officer call.
    bundle, meta = of.build_bundle(
        orch.get("instruction") or "", files, checks=checks)
    held = of.gate(meta)
    if held == "REWORK":
        _finalize_log({"case_id": case_id, "attempt_id": attempt_id, "reason": "check_rework",
                       "checks": dict(checks)})
        return False
    if not hooks.budget_ledger().allowed(store, case_id, "finalize_gen"):
        _finalize_log({"case_id": case_id, "attempt_id": attempt_id, "reason": "officer_cap",
                       "ledger": hooks.budget_ledger().load(store, case_id)})
        with store.transaction() as cur:
            _block_case(cur, case_id, "officer_cap",
                        "finalize officer ledger cap reached; "
                        "human decision needed")
        return True
    sandbox = os.path.join(
        os.environ.get("GOUGI_SHARED_WORKSPACE", "."), case_id)
    degraded = False
    try:
        outcome, reasons, rounds, verdict, record = ob.run_bounded(
            orch.get("instruction") or "", files, sandbox,
            checks=checks)
    except Exception as e:
        rec = getattr(e, "record", None) or {}
        _finalize_log({"case_id": case_id, "attempt_id": attempt_id, "reason": "call_failed",
                       "error": str(e)[:500], "record": rec})
        if rec.get("cause") == "invalid_json":
            # One retry on the same bundle, then human.
            try:
                outcome, reasons, rounds, verdict, record = \
                    ob.run_bounded(orch.get("instruction") or "",
                                   files, sandbox, checks=checks)
            except Exception as e2:
                _finalize_log({"case_id": case_id, "attempt_id": attempt_id,
                               "reason": "invalid_twice",
                               "error": str(e2)[:500],
                               "record": getattr(e2, "record", None)})
                with store.transaction() as cur:
                    _block_case(cur, case_id, "finalize_invalid",
                                "officer verdict invalid twice; "
                                "human decision needed")
                return True
        else:
            # Degraded judgment only when the wait is long: a short
            # cooldown likely hits the same shim (review 2026-12-11).
            _ra = rec.get("retry_after")
            try:
                _short = _ra is not None and float(_ra) <= 600
            except (TypeError, ValueError):
                _short = False
            try:
                if _short:
                    raise RuntimeError("short cooldown: wait only")
                outcome, reasons, rounds, verdict, record = \
                    ob.run_bounded(orch.get("instruction") or "",
                                   files, sandbox, checks=checks,
                                   model="gemini-3.8-flash")
                degraded = True
                if outcome == "REWORK":
                    # A weak model's unmet has no verbatim check in
                    # validate; accept only when an anchor verifies
                    # in code (absent truly absent, quote present,
                    # or a failed mechanical check).
                    texts = {path: text for path, text in files}
                    verified = any(v == "fail"
                                   for _n, v in checks)
                    for req in (verdict or {}).get("requirements") or []:
                        if req.get("status") != "unmet":
                            continue
                        for ev in req.get("evidence") or []:
                            body = texts.get(ev.get("path") or "", "")
                            needle = ev.get("text") or ""
                            if not needle:
                                continue
                            if ev.get("type") == "absent" \
                                    and needle not in body:
                                verified = True
                            if ev.get("type") == "quote" \
                                    and needle in body:
                                verified = True
                    if not verified:
                        raise RuntimeError(
                            "degraded REWORK unverified")
                if outcome == "DONE" and any(
                        r.get("status") == "unverifiable"
                        for r in (verdict or {}).get("requirements")
                        or []):
                    outcome = "ESCALATE"
            except Exception:
                wait = dict(orch.get("finalize_wait") or {})
                # Minute-scale 429 is congestion, not failure: it
                # counts against a separate cooldown budget (10),
                # not the 5-attempt failure budget.
                if rec.get("cause") == "429":
                    cooldowns = int(wait.get("cooldowns") or 0) + 1
                    attempts = int(wait.get("attempts") or 0)
                    if cooldowns > 10:
                        with store.transaction() as cur:
                            _block_case(
                                cur, case_id,
                                "waiting_quota_exhausted",
                                "officer cooldown wait budget "
                                "exhausted (10); human needed")
                        return True
                else:
                    cooldowns = int(wait.get("cooldowns") or 0)
                    attempts = int(wait.get("attempts") or 0) + 1
                if (attempts > 2 or cooldowns > 3) and all(
                        v == "pass" for _n, v in checks):
                    # Judgment is optional (user 2026-12-11): if
                    # it keeps failing, skip it and deliver
                    # rather than burn quota or block the case.
                    _finalize_log({"case_id": case_id,
                                   "attempt_id": attempt_id,
                                   "reason": "finalize_skipped",
                                   "attempts": attempts,
                                   "cooldowns": cooldowns})
                    with store.transaction() as cur:
                        orch["note"] = "finalize_skipped"
                        orch.pop("finalize_wait", None)
                        _kv_set(cur, _kv_key(case_id, "orch"), orch)
                        engine.set_case_status(cur, case_id, "DONE")
                        _bump_phase(cur, case_id, "CLOSED")
                    return True
                until = _quota_until(rec, attempts - 1)
                _finalize_log({"case_id": case_id, "attempt_id": attempt_id,
                               "reason": "waiting_quota",
                               "until": until.isoformat(),
                               "attempts": attempts,
                               "cause": rec.get("cause")})
                return _finalize_wait(store, case_id, orch, {
                    "kind": "quota", "until": until.isoformat(),
                    "cause": rec.get("cause"), "attempts": attempts,
                    "cooldowns": cooldowns,
                    "paths": list(deliverable_paths or [])})
    # Count only calls that actually produced a verdict: failed
    # calls must not burn the ledger cap during quota waits.
    hooks.budget_ledger().record(store, case_id, "finalize_gen")
    _finalize_log({"case_id": case_id, "attempt_id": attempt_id, "reason": outcome.lower(),
                   "meta": meta, "verdict": verdict,
                   "record": record, "outcome": outcome,
                   "reasons": reasons, "rounds": rounds})
    if outcome == "DONE":
        with store.transaction() as cur:
            orch["note"] = ("finalize_single_shot_done_degraded"
                            if degraded else
                            "finalize_single_shot_done")
            orch.pop("finalize_wait", None)
            _kv_set(cur, _kv_key(case_id, "orch"), orch)
            engine.set_case_status(cur, case_id, "DONE")
            _bump_phase(cur, case_id, "CLOSED")
        return True
    if outcome == "REWORK":
        tickets = _rework_tickets(verdict, meta)
        shas = {f["path"]: f["sha256"] for f in meta.get("files") or []}
        prev = orch.get("rework_seen") or {}
        rework_rounds = int(orch.get("rework_rounds") or 0) + 1
        # Stable key: R numbers are reassigned per call, S numbers
        # are deterministic (external review 2026-12-11).
        def _stall_key(t):
            return "%s|%s" % (",".join(sorted(t.get("source_ids")
                                              or [])), t["path"])
        stalled = any(prev.get(_stall_key(t)) == shas.get(t["path"])
                      and t["path"] for t in tickets)
        if stalled or rework_rounds > 2:
            _finalize_log({"case_id": case_id, "attempt_id": attempt_id,
                           "reason": "rework_stalled",
                           "rounds": rework_rounds, "tickets": tickets})
            with store.transaction() as cur:
                _block_case(cur, case_id, "finalize_rework_stalled",
                            "rework made no progress or exceeded "
                            "2 rounds; human decision needed")
            return True
        plan = _kv_get(store, _kv_key(case_id, "plan")) or {}
        # Plan v2 stores the integrator NODE id in plan["integrator"]
        # (plan_v2.py), not a seat; resolve it to the node's seat
        # before dispatching, as _advance_work_v2 does for delivery
        # (audit #21).
        integrator_node = next(
            (n for n in plan.get("nodes") or []
             if n.get("role") == "integrator"
             or n.get("id") == plan.get("integrator")),
            None)
        integrator = ((integrator_node or {}).get("seat")
                      or plan.get("integrator") or settings.VALVE_SEAT)
        lines = ["【差し戻しチケット】最終判定で不足が見つかりました。"
                 "以下を直して保存してください。"]
        for t in tickets:
            lines.append("- %s %s: %s（指示: %s）" % (
                t["req_id"], t["path"], t["gap"], t["source"]))
        post_id = orch.get("post_id")
        with store.transaction() as cur:
            dispatch_id = control.gated_create_dispatch(
                store, case_id=case_id,
                source_turn_id="%s:rework:%d" % (post_id, rework_rounds),
                ordinal=FINALIZE_ORDINAL + rework_rounds,
                target_resident=integrator,
                instruction="\n".join(lines),
                input_ref=_dispatch_snapshot(
                    resident=integrator,
                    instruction="\n".join(lines),
                    channel_id=orch.get("channel_id"),
                    thread_root_id=str(post_id),
                    until_post_id=str(post_id)),
                kind="phase", _cur=cur)
            orch["rework_rounds"] = rework_rounds
            orch["rework_seen"] = {
                _stall_key(t): shas.get(t["path"]) for t in tickets}
            orch["finalize_wait"] = {
                "kind": "rework", "dispatch_id": dispatch_id,
                "paths": list(deliverable_paths or [])}
            _kv_set(cur, _kv_key(case_id, "orch"), orch)
            _bump_phase(cur, case_id, "FINALIZE")
        _finalize_log({"case_id": case_id, "attempt_id": attempt_id, "reason": "rework_ticket",
                       "integrator": integrator,
                       "tickets": tickets})
        return True
    if outcome == "INVALID":
        with store.transaction() as cur:
            _block_case(cur, case_id, "finalize_invalid",
                        "officer verdict invalid; human decision "
                        "needed: %s" % (reasons,))
        return True
    # ESCALATE -> human (external review 2026-12-11): falling to
    # the agent valve recreates the original accident -- the
    # officer explores to fill unverifiable gaps and burns quota.
    with store.transaction() as cur:
        _block_case(cur, case_id, "finalize_escalate",
                    "officer judgment escalated (%s); human "
                    "decision needed" % (reasons,))
    return True


def _open_finalize(store, case_id, orch, post_id, outcome_lines,
                   deliverable_paths=None):
    if deliverable_paths:
        orch["deliverable_paths"] = list(deliverable_paths)
        with store.transaction() as cur:
            _kv_set(cur, _kv_key(case_id, "orch"), orch)
    if _single_shot_finalize(store, case_id, orch, deliverable_paths):
        return True
    deliverables = ("\n".join("- " + path
                               for path in deliverable_paths or [])
                    or "\n".join(outcome_lines))
    instruction = _render(FINALIZE_TEMPLATE,
                          agenda=orch.get("instruction") or "",
                          deliverables=deliverables)
    # The Lite summary is of the agenda, not the deliverable
    # (user correction 2026-12-11).
    instruction += _lite_orientation(
        orch.get("instruction") or "", "議題")
    with store.transaction() as cur:
        finalize_id = _create_valve_dispatch(
            cur, store, case_id, orch, post_id, FINALIZE_ORDINAL,
            instruction, valve="finalize")
        if finalize_id is None:
            return True  # officer cap: case blocked inside
        _kv_set(cur, _kv_key(case_id, "finalize"), finalize_id)
        # The retry budget is per valve: finalize starts fresh (contract:
        # "FAILED -> retries<2 recreate" for both valves independently).
        orch["retries"] = 0
        _kv_set(cur, _kv_key(case_id, "orch"), orch)
        _bump_phase(cur, case_id, "FINALIZE")
    return True


# FINALIZE: close the case, retry the valve, or give up.

def _advance_finalize(store, case_id, client):
    orch = _kv_get(store, _kv_key(case_id, "orch")) or {}
    post_id = orch.get("post_id")
    wait = orch.get("finalize_wait") or {}
    if wait.get("kind") == "quota":
        try:
            until = datetime.fromisoformat(
                str(wait.get("until")).replace("Z", "+00:00"))
        except ValueError:
            until = None
        if until and datetime.now(timezone.utc) < until:
            return False
        # Claim the wait so a double tick cannot double-call.
        with store.transaction() as cur:
            fresh = _kv_get(store, _kv_key(case_id, "orch")) or {}
            if (fresh.get("finalize_wait") or {}).get("until") \
                    != wait.get("until"):
                return False
            fresh["finalize_wait"] = dict(wait, claimed=True)
            _kv_set(cur, _kv_key(case_id, "orch"), fresh)
            orch = fresh
        # Re-enter single-shot only; never the agent valve, and
        # without resetting retries/phase (review 2026-12-11).
        return _single_shot_finalize(
            store, case_id, orch, wait.get("paths"))
    if wait.get("kind") == "rework":
        st = _dispatch_status(store, wait.get("dispatch_id"))
        if st == "SUCCEEDED":
            orch.pop("finalize_wait", None)
            with store.transaction() as cur:
                _kv_set(cur, _kv_key(case_id, "orch"), orch)
            return _single_shot_finalize(
                store, case_id, orch, wait.get("paths"))
        if st in ("FAILED", "DEAD"):
            with store.transaction() as cur:
                _block_case(cur, case_id, "finalize_rework_failed",
                            "rework dispatch failed; human "
                            "decision needed")
            return True
        return False
    finalize_id = _kv_get(store, _kv_key(case_id, "finalize"))
    status = _dispatch_status(store, finalize_id)
    if status is None:
        return False
    if finalize_id in _accepted_ids(store, case_id):
        with store.transaction() as cur:
            orch["note"] = "finalize_accepted"
            _kv_set(cur, _kv_key(case_id, "orch"), orch)
            engine.set_case_status(cur, case_id, "DONE")
            _bump_phase(cur, case_id, "CLOSED")
        return True
    if status == "SUCCEEDED":
        with store.transaction() as cur:
            engine.set_case_status(cur, case_id, "DONE")
            _bump_phase(cur, case_id, "CLOSED")
        return True
    if status in ("FAILED", "DEAD") and post_id:
        return _retry_or_block_valve(store, case_id, orch, post_id,
                                     valve="finalize",
                                     ordinal=FINALIZE_ORDINAL,
                                     source_suffix="final",
                                     reason="finalize_failed")
    return False


# ------------------------------------------------------------- valve retries

def _retry_or_block_valve(store, case_id, orch, post_id, *, valve, ordinal,
                          source_suffix, reason,
                          max_retries=MAX_VALVE_RETRIES):
    """Recreate a failed valve dispatch, or BLOCKED after the retry budget.

    The retry reuses the failed dispatch's instruction (its input_ref
    snapshot is canonical) under a fresh source key, so each attempt has its
    own idempotency slot (contract: source suffix ":draft:"/":final:" + retry).
    """
    if valve == "finalize" and orch.get("deliverable_paths"):
        # Retries must not bypass single-shot judgment and recreate
        # the exploring agent valve (measured 2026-12-11: cosmo-sim
        # finalize retries never touched the single-shot path).
        if _single_shot_finalize(
                store, case_id, orch, orch.get("deliverable_paths")):
            return True
        # False (e.g. single-shot flag off): fall through to the
        # normal retry/block handling below instead of stalling
        # the case with neither (audit #21).
    if valve == "draft" and not orch.get("draft_failure_signaled"):
        # Early signal (user decision 2026-12-08): the first draft
        # failure is recorded at once, not only when the case finally
        # BLOCKs hours later, so the owner can act early -- accepting
        # the failed draft in the Console proceeds without one. The
        # harness posts no room notices (2026-12-07 direction); the
        # audit event is the notification, as for blocked cases.
        orch["draft_failure_signaled"] = True
        with store.transaction() as cur:
            _kv_set(cur, _kv_key(case_id, "orch"), orch)
            engine.record_event(cur, "draft_valve_failed", {
                "case_id": case_id,
                "detail": ("草案バルブ（Gemini）が失敗しました。"
                           "自動再試行を最大約3時間続けます。"
                           "Console で失敗した草案を承認すると、"
                           "草案なしで作業に進みます。")})
    retries = int(orch.get("retries", 0) or 0)
    valve_id = _kv_get(store, _kv_key(case_id, valve))
    if retries < max_retries and not _officer_gate_open(
            store, case_id, valve):
        # Valve stage 0: the ledger caps (generation / supply) stop
        # the recreation loop deterministically, across restarts --
        # the failure-3 shape (429 + generation failure churning for
        # hours) ends here instead of at the retry budget.
        with store.transaction() as cur:
            orch["note"] = "officer_cap"
            _kv_set(cur, _kv_key(case_id, "orch"), orch)
            _block_case(cur, case_id, "officer_cap",
                        "%s valve stopped by the officer ledger caps "
                        "(ledger: %s); reopening the case is the "
                        "operator's call"
                        % (valve, hooks.budget_ledger().load(store, case_id)))
        return True
    if retries < max_retries:
        row = (store.scalar(
            "SELECT updated_at FROM dispatches WHERE id=?", (valve_id,))
            if valve_id else None)
        if row and row[0]:
            try:
                failed_at = datetime.fromisoformat(
                    str(row[0]).replace("Z", "+00:00"))
            except ValueError:
                failed_at = None
            if (failed_at is not None
                    and datetime.now(timezone.utc) - failed_at
                    < VALVE_RETRY_DELAY):
                return False
        instruction = _dispatch_instruction(store, valve_id)
        if not instruction:
            return False
        with store.transaction() as cur:
            new_id = control.gated_create_dispatch(
                store, case_id=case_id,
                source_turn_id="%s:%s:%d" % (post_id, source_suffix, retries),
                ordinal=ordinal, target_resident=VALVE_SEAT,
                instruction=instruction,
                input_ref=_stamp_officer_snapshot(
                    store, case_id, valve,
                    _dispatch_snapshot(
                        resident=VALVE_SEAT, instruction=instruction,
                        channel_id=orch.get("channel_id"),
                        thread_root_id=str(post_id),
                        until_post_id=str(post_id))),
                kind="phase", _cur=cur)
            _kv_set(cur, _kv_key(case_id, valve), new_id)
            orch["retries"] = retries + 1
            _kv_set(cur, _kv_key(case_id, "orch"), orch)
        return True
    with store.transaction() as cur:
        orch["note"] = reason
        _kv_set(cur, _kv_key(case_id, "orch"), orch)
        _block_case(cur, case_id, reason,
                    "%s dispatch failed after %d attempt(s)"
                    % (valve, retries + 1))
    return True


def _dispatch_instruction(store, dispatch_id):
    """The snapshot instruction of a dispatch (None when unavailable)."""
    if not dispatch_id:
        return None
    row = store.scalar("SELECT input_ref FROM dispatches WHERE id=?",
                       (dispatch_id,))
    if row is None:
        return None
    instruction = _decode_json(row[0], {}).get("instruction")
    return instruction if isinstance(instruction, str) and instruction else None


def _block_case(cur, case_id, reason, detail):
    """BLOCKED via control's path: blocked_from kept, one owner notice."""
    if control._set_case_blocked(cur, case_id, reason):
        control._notify_blocked(cur, case_id, reason, detail)


# ---------------------------------------------------------------- thread read

def _latest_thread_post_id(client, root_post_id, channel_id):
    """Latest post id of the origin thread, or the root post id itself.

    The read client exposes channel reads only, so the thread is filtered
    out of recent channel posts; any failure falls back to the root post id
    (contract: "via client if available else the origin post id").
    """
    if client is None or not root_post_id:
        return root_post_id
    try:
        posts = client.recent_posts(channel_id, 100)
    except Exception:
        return root_post_id
    thread = [post for post in posts or []
              if post.get("root_id") == root_post_id
              or post.get("id") == root_post_id]
    if not thread:
        return root_post_id

    def _timestamp(post):
        try:
            return int(post.get("create_at", 0) or 0)
        except (TypeError, ValueError):
            return 0

    return max(thread, key=_timestamp).get("id") or root_post_id


def ask_pending_for(store, case_id, seat):
    """Host hook: True when an ask to this seat is already pending."""
    fn = hooks.get("ask_pending_for")
    return bool(fn(store, case_id, seat)) if fn is not None else False


def promote_record(store, case_id):
    """Host hook: consult-promotion record, or None when unregistered."""
    fn = hooks.get("promote_record")
    return fn(store, case_id) if fn is not None else None


def promote_record_from_cur(cur, case_id):
    fn = hooks.get("promote_record_from_cur")
    return fn(cur, case_id) if fn is not None else None


def attach_case_feeds(store, case_id, instruction, *args, **kwargs):
    """Host hook: enrich an instruction with case feeds (identity default)."""
    fn = hooks.get("attach_case_feeds")
    return fn(store, case_id, instruction, *args, **kwargs) \
        if fn is not None else instruction


def _advance_consult_results(store):
    fn = hooks.get("advance_consult_results")
    return fn(store) if fn is not None else None


_SUMMARY_ORDINAL_BASE = 950


def _advance_case_summaries(store):
    """One summary per freshly DONE case, via the summary seat.

    History before the first pass (the epoch) is skipped. A failed
    summary regenerates once, then stays silent. Hosts may replace
    this wholesale with the advance_case_summaries hook.
    """
    fn = hooks.get("advance_case_summaries")
    if fn is not None:
        return fn(store)
    epoch = _kv_get(store, "summary:epoch")
    if epoch is None:
        with store.transaction() as cur:
            _kv_set(cur, "summary:epoch", now_iso())
        return None
    summary_seat = os.environ.get("GOUGI_SUMMARY_SEAT", "lite")
    lite_available = summary_seat in transport.resident_users() \
        or seats.is_seat(summary_seat)
    rows = store.fetchall(
        "SELECT id, updated_at FROM cases WHERE status='DONE'")
    for case_id, updated_at in rows:
        state = _kv_get(store, "summary:" + case_id) or {}
        if state.get("state") in ("ready", "skipped", "failed"):
            continue
        if (updated_at or "") < epoch or not lite_available:
            with store.transaction() as cur:
                _kv_set(cur, "summary:" + case_id, {"state": "skipped"})
            continue
        attempts = int(state.get("attempts") or 0)
        dispatch_id = state.get("dispatch_id")
        if dispatch_id:
            row = store.scalar(
                "SELECT status, result FROM dispatches WHERE id=?",
                (dispatch_id,))
            status = row[0] if row else None
            if status == "SUCCEEDED":
                text = (_decode_json(row[1]) or {}).get("text", "")
                with store.transaction() as cur:
                    _kv_set(cur, "summary:" + case_id,
                            {"state": "ready", "text": text})
                continue
            if status in ("FAILED", "DEAD", "CANCELLED"):
                if attempts >= 2:
                    with store.transaction() as cur:
                        _kv_set(cur, "summary:" + case_id,
                                {"state": "failed"})
                    continue
            else:
                continue
        material = []
        for (result,) in store.fetchall(
                "SELECT result FROM dispatches WHERE case_id=? "
                "AND status='SUCCEEDED'", (case_id,)):
            text = (_decode_json(result) or {}).get("text")
            if text:
                material.append(text)
        orch = _kv_get(store, _kv_key(case_id, "orch")) or {}
        instruction = "次の案件を要約してください。\n" + "\n".join(material)
        from . import dispatch as _dispatch
        new_id = _dispatch.create_dispatch(
            store, case_id=case_id,
            source_turn_id="summary:%s:%d" % (case_id, attempts),
            ordinal=_SUMMARY_ORDINAL_BASE + attempts,
            target_resident=summary_seat, instruction=instruction,
            input_ref={"resident": summary_seat, "internal": True,
                       "instruction": instruction,
                       "channel_id": orch.get("channel_id", ""),
                       "thread_root_id": orch.get("root_post_id", ""),
                       "until_post_id": orch.get("post_id", "")})
        with store.transaction() as cur:
            _kv_set(cur, "summary:" + case_id,
                    {"state": "pending", "attempts": attempts + 1,
                     "dispatch_id": new_id})
    return None


def _sweep_ask_user_timeouts(store):
    fn = hooks.get("sweep_ask_user_timeouts")
    return fn(store) if fn is not None else None
