# SPDX-License-Identifier: Apache-2.0
"""Dataflow gate for plan v2 (orchestration design section 3).

Step 2 rewrite (contract-compatible with harness.dataflow):
- Preserves all public symbols, Commit/Missing NamedTuples, integrator quorum,
  journal-row ownership in judge_commit(), operator actions (resume_node /
  skip_node), and section-4 instruction rendering.
- Fixes:
  1. Cycle guard in _dispatch_descendant_levels() (prevents infinite loops on
     cyclic source_turn_id references).
  2. Single-pass in-memory propagation in propagate_blocked() and resume_node()
     instead of repeated load_states() DB round-trips per DAG hop.
  3. Atomic temp-file + os.replace() blob copy in commit() (no truncated blobs).
  4. Bounded file preload in _render_input_sections() (caps reads at 128 KiB
     so large artifacts never spike RSS on the 7.8 GB VM).
  5. Batch dispatch-status lookup in rederive() (eliminates N+1 SELECTs).
"""
from datetime import datetime, timedelta, timezone
import json
import os
import posixpath
import shutil
from typing import NamedTuple
import unicodedata
import uuid

from . import engine
from .store import now_iso

MAX_NODE_ATTEMPTS = 2          # initial run + one automatic retry
NODE_ORDINAL_BASE = 100
NODE_ORDINAL_STRIDE = 16
SWEEP_GRACE_SECONDS = 300

TERMINAL_DISPATCH = ("SUCCEEDED", "FAILED", "DEAD", "CANCELLED")
NODE_TERMINAL = ("DONE", "FAILED", "BLOCKED", "SKIPPED")
UPSTREAM_DEAD = ("FAILED", "BLOCKED", "SKIPPED")

_INLINE_PRELOAD_CHARS = 8000
_EXCERPT_INPUT_CHARS = 40000
_MAX_PRELOAD_READ_BYTES = 160 * 1024  # ~40k UTF-8 Japanese chars max

# Optional excerpt summarizer: callable(text) -> str, set by the host.
_summarizer = None


class Commit(NamedTuple):
    artifact_id: str
    registry_id: str
    sha256: str
    path: str
    stored_path: str


class Missing(NamedTuple):
    artifact_id: str
    reason: str                # not_found | wrong_owner | empty


def canonical_key(path):
    """NFC + posix-normalised + casefolded path key (design 3.3)."""
    text = unicodedata.normalize("NFC", str(path or ""))
    text = text.replace("\\", "/")
    text = posixpath.normpath(text).casefold()
    return text.lstrip("./")


def node_ordinal(seq, attempt):
    return NODE_ORDINAL_BASE + seq * NODE_ORDINAL_STRIDE + attempt


def _plan_rev(plan):
    if plan.get("plan_rev"):
        return int(plan["plan_rev"])
    ref = str(plan.get("plan_ref") or "")
    if "#" in ref:
        try:
            return int(ref.rsplit("#", 1)[1])
        except ValueError:
            pass
    return 1


def _node_by_id(plan, node_id):
    for node in plan["nodes"]:
        if node["id"] == node_id:
            return node
    raise KeyError(node_id)


def _parse_ts(text):
    return datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ").replace(
        tzinfo=timezone.utc
    )


# ------------------------------------------------------------------ tables

def insert_nodes(cur, case_id, plan):
    """Insert all plan nodes as PENDING rows (design 3.5)."""
    rev = _plan_rev(plan)
    now = now_iso()
    cur.executemany(
        "INSERT INTO plan_nodes (case_id, plan_rev, node_id, seq, "
        "seat, participation, status, attempt, updated_at) "
        "VALUES (?,?,?,?,?,?, 'PENDING', 0, ?)",
        [
            (case_id, rev, node["id"], seq, node["seat"], node["participation"], now)
            for seq, node in enumerate(plan["nodes"])
        ],
    )


def load_states(cur, case_id, plan_rev):
    """{node_id: row dict} for one plan revision."""
    rows = cur.execute(
        "SELECT node_id, seq, seat, participation, status, attempt, "
        "dispatch_id, input_snapshot, reason, updated_at FROM plan_nodes "
        "WHERE case_id=? AND plan_rev=?",
        (case_id, plan_rev),
    ).fetchall()
    return {
        node_id: {
            "node_id": node_id,
            "seq": seq,
            "seat": seat,
            "participation": participation,
            "status": status,
            "attempt": attempt,
            "dispatch_id": dispatch_id,
            "input_snapshot": snapshot,
            "reason": reason,
            "updated_at": updated_at,
        }
        for (node_id, seq, seat, participation, status, attempt,
             dispatch_id, snapshot, reason, updated_at) in rows
    }


def load_live_commits(cur, case_id, plan_rev):
    """{artifact_id: commit row dict} for non-superseded commits."""
    rows = cur.execute(
        "SELECT artifact_id, attempt, registry_id, sha256, path, "
        "stored_path, committed_at FROM artifact_commits "
        "WHERE case_id=? AND plan_rev=? AND superseded=0",
        (case_id, plan_rev),
    ).fetchall()
    return {
        row[0]: {
            "artifact_id": row[0],
            "attempt": row[1],
            "registry_id": row[2],
            "sha256": row[3],
            "path": row[4],
            "stored_path": row[5],
            "committed_at": row[6],
        }
        for row in rows
    }


def mark(cur, case_id, plan_rev, node_id, status, *, reason=None,
         attempt=None, dispatch_id=None, snapshot=None):
    now = now_iso()
    sets = ["status=?", "reason=?", "updated_at=?"]
    args = [status, reason, now]
    if attempt is not None:
        sets.append("attempt=?")
        args.append(attempt)
    if dispatch_id is not None:
        sets.append("dispatch_id=?")
        args.append(dispatch_id)
    if snapshot is not None:
        sets.append("input_snapshot=?")
        args.append(json.dumps(snapshot, ensure_ascii=False))
    if status == "RUNNING":
        sets.append("started_at=?")
        args.append(now)
    if status in NODE_TERMINAL:
        sets.append("ended_at=?")
        args.append(now)
    args += [case_id, plan_rev, node_id]
    cur.execute(
        "UPDATE plan_nodes SET %s WHERE case_id=? AND plan_rev=? AND node_id=?"
        % ", ".join(sets),
        args,
    )


# ------------------------------------------------------------- pure checks

def _blocking_inputs(node):
    return (item for item in node["inputs"] if item["mode"] == "blocking")


def ready_nodes(plan, states, live_commits):
    """PENDING nodes whose blocking inputs all have live commits (or integrator quorum)."""
    ready = []
    for node in plan["nodes"]:
        if states.get(node["id"]) != "PENDING":
            continue
        inputs = list(_blocking_inputs(node))
        if all(item["artifact"] in live_commits for item in inputs):
            ready.append(node["id"])
        elif node.get("role") == "integrator" and inputs:
            done = sum(1 for i in inputs if i["artifact"] in live_commits)
            if done * 2 > len(inputs):
                ready.append(node["id"])
    return ready


def blocked_by_upstream(plan, states):
    """{node_id: upstream_node_id} for PENDING nodes cut off by a dead upstream."""
    owner = {a["id"]: a["owner"] for a in plan["artifacts"]}
    blocked = {}
    for node in plan["nodes"]:
        if states.get(node["id"]) != "PENDING":
            continue
        for item in _blocking_inputs(node):
            upstream = owner.get(item["artifact"])
            if upstream and states.get(upstream) in UPSTREAM_DEAD:
                blocked[node["id"]] = upstream
                break
    return blocked


def _rel_path(row):
    name = row.get("name") or ""
    if row.get("provenance") == "auto" and name.startswith("auto/"):
        parts = name.split("/", 2)
        if len(parts) == 3:
            return parts[2]
    return name


def _matches_path(row, key):
    return canonical_key(_rel_path(row)) == key


def _why_missing(artifact, rows):
    key = canonical_key(artifact["path"])
    same_path = [row for row in rows if _matches_path(row, key)]
    if any(not r.get("sha256") or not (r.get("size_bytes") or 0) for r in same_path):
        return "empty"
    if same_path:
        return "wrong_owner"
    return "not_found"


def judge_commit(artifact, owner_dispatch_ids, dispatch_ended_at, rows,
                 dispatch_started_at=None):
    """Commit or Missing for one artifact (design 3.3, pure)."""
    owners = set(owner_dispatch_ids)
    key = canonical_key(artifact["path"])
    grace = timedelta(seconds=SWEEP_GRACE_SECONDS)
    limit = _parse_ts(dispatch_ended_at) + grace
    started = None
    if dispatch_started_at is not None:
        try:
            started = _parse_ts(dispatch_started_at) - grace
        except (TypeError, ValueError):
            started = None

    in_window = []
    parsed_created = {}
    for idx, row in enumerate(rows):
        try:
            created = _parse_ts(row["created_at"])
        except (KeyError, TypeError, ValueError):
            continue
        if created <= limit:
            in_window.append((idx, row, created))
            parsed_created[idx] = created

    def _owned(row, created):
        if row.get("dispatch_id") in owners:
            return True
        if row.get("dispatch_id") or row.get("seat") != "journal":
            return False
        return started is not None and created >= started

    cands = [
        row
        for _idx, row, created in in_window
        if _matches_path(row, key)
        and _owned(row, created)
        and row.get("sha256")
        and (row.get("size_bytes") or 0) > 0
    ]
    if not cands:
        return Missing(
            artifact["id"],
            _why_missing(artifact, [row for _i, row, _c in in_window]),
        )
    best = max(cands, key=lambda r: (r["created_at"], r["id"]))
    return Commit(
        artifact["id"],
        best["id"],
        best["sha256"],
        artifact["path"],
        best.get("stored_path"),
    )


def path_owner(plan, path):
    """(node_id, artifact_id) owning a workspace path, or None."""
    key = canonical_key(path)
    for artifact in plan["artifacts"]:
        if canonical_key(artifact["path"]) == key:
            return artifact["owner"], artifact["id"]
    return None


# ------------------------------------------------------------ state changes

def _ensure_stored_copy(source, dest):
    """Atomically copy source into content-addressed dest if absent."""
    if os.path.exists(dest):
        return
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    tmp_path = dest + ".tmp-" + uuid.uuid4().hex
    try:
        shutil.copyfile(source, tmp_path)
        os.replace(tmp_path, dest)
    except BaseException:
        try:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)
        except OSError:
            pass
        raise


def commit(cur, case_id, plan_rev, node_attempt, commits,
           workspace_dir=None, store_dir=None):
    """Record commits, superseding older live versions (design 3.3)."""
    if workspace_dir:
        from . import registry as _registry
        base_store = store_dir or _registry._STORE_DIR
        fixed = []
        for item in commits:
            if item.stored_path:
                fixed.append(item)
                continue
            source = os.path.join(workspace_dir, item.path)
            if os.path.isfile(source):
                dest = _registry._stored_path(
                    base_store, item.sha256, os.path.splitext(item.path)[1]
                )
                _ensure_stored_copy(source, dest)
                item = item._replace(stored_path=dest)
            fixed.append(item)
        commits = fixed

    now = now_iso()
    for item in commits:
        cur.execute(
            "UPDATE artifact_commits SET superseded=1 WHERE case_id=? "
            "AND plan_rev=? AND artifact_id=? AND superseded=0",
            (case_id, plan_rev, item.artifact_id),
        )
        cur.execute(
            "INSERT INTO artifact_commits (case_id, plan_rev, "
            "artifact_id, attempt, registry_id, sha256, path, "
            "stored_path, committed_at, superseded) "
            "VALUES (?,?,?,?,?,?,?,?,?,0)",
            (case_id, plan_rev, item.artifact_id, node_attempt,
             item.registry_id, item.sha256, item.path, item.stored_path, now),
        )


def propagate_blocked(cur, case_id, plan):
    """PENDING nodes cut off by a dead upstream become BLOCKED transitively."""
    rev = _plan_rev(plan)
    rows = load_states(cur, case_id, rev)
    states = {nid: row["status"] for nid, row in rows.items()}
    changed = []
    while True:
        newly = blocked_by_upstream(plan, states)
        if not newly:
            return changed
        for node_id, upstream in newly.items():
            mark(cur, case_id, rev, node_id, "BLOCKED",
                 reason="upstream:%s" % upstream)
            states[node_id] = "BLOCKED"
            changed.append(node_id)


def _dispatch_children(cur, case_id, parent_ids):
    marks = ",".join("?" * len(parent_ids))
    return cur.execute(
        "SELECT id, status FROM dispatches WHERE case_id=? "
        "AND source_turn_id IN (%s)" % marks,
        [case_id] + parent_ids,
    ).fetchall()


def _dispatch_descendant_levels(cur, case_id, root_ids):
    seen = set(root_ids)
    frontier = list(root_ids)
    while frontier:
        children = [
            (cid, st)
            for cid, st in _dispatch_children(cur, case_id, frontier)
            if cid not in seen
        ]
        if not children:
            return
        seen.update(cid for cid, _ in children)
        yield children
        frontier = [cid for cid, _ in children]


def collect_ended(cur, case_id, plan):
    """RUNNING nodes whose dispatch and consultation descendants are all terminal."""
    rev = _plan_rev(plan)
    rows = load_states(cur, case_id, rev)
    ended = []
    for node_id, row in rows.items():
        if row["status"] != "RUNNING" or not row["dispatch_id"]:
            continue
        dispatch = cur.execute(
            "SELECT status, created_at, updated_at FROM dispatches WHERE id=?",
            (row["dispatch_id"],),
        ).fetchone()
        if dispatch is None or dispatch[0] not in TERMINAL_DISPATCH:
            continue
        owner_ids = [row["dispatch_id"]]
        pending = False
        for children in _dispatch_descendant_levels(
            cur, case_id, [row["dispatch_id"]]
        ):
            owner_ids.extend(child_id for child_id, _ in children)
            if any(st not in TERMINAL_DISPATCH for _, st in children):
                pending = True
                break
        if pending:
            continue
        try:
            snapshot = json.loads(row["input_snapshot"] or "[]")
        except (TypeError, ValueError):
            snapshot = []
        ended.append({
            "node_id": node_id,
            "node": _node_by_id(plan, node_id),
            "attempt": row["attempt"],
            "dispatch_id": row["dispatch_id"],
            "dispatch_status": dispatch[0],
            "started_at": dispatch[1],
            "ended_at": dispatch[2],
            "input_snapshot": snapshot,
            "owner_ids": owner_ids,
        })
    return ended


def case_outcome(cur, case_id, plan):
    """(kind, detail): integrated | blocked | stalled | running."""
    rev = _plan_rev(plan)
    rows = load_states(cur, case_id, rev)
    states = {nid: row["status"] for nid, row in rows.items()}
    integrator = next(
        (n for n in plan["nodes"] if n.get("role") == "integrator"), None
    )
    if integrator is not None and states.get(integrator["id"]) == "DONE":
        return "integrated", {}
    for node in plan["nodes"]:
        if node["participation"] != "required":
            continue
        status = states.get(node["id"])
        if status in ("FAILED", "BLOCKED"):
            return "blocked", {
                "node_id": node["id"],
                "status": status,
                "reason": rows[node["id"]]["reason"],
            }
    if any(status == "RUNNING" for status in states.values()):
        return "running", {}
    commits = load_live_commits(cur, case_id, rev)
    if ready_nodes(plan, states, commits):
        return "running", {}
    if any(status == "PENDING" for status in states.values()):
        return "stalled", {"reason": "no releasable node remains"}
    return "stalled", {"reason": "all nodes terminal, integrator not DONE"}


def rederive(cur, case_id, plan):
    """Recompute node statuses from dispatches / commits alone."""
    rev = _plan_rev(plan)
    rows = load_states(cur, case_id, rev)
    commits = load_live_commits(cur, case_id, rev)

    dispatch_ids = sorted({
        r["dispatch_id"] for r in rows.values() if r.get("dispatch_id")
    })
    dispatch_status = {}
    if dispatch_ids:
        marks = ",".join("?" * len(dispatch_ids))
        for did, st in cur.execute(
            "SELECT id, status FROM dispatches WHERE id IN (%s)" % marks,
            dispatch_ids,
        ).fetchall():
            dispatch_status[did] = st

    derived = {}
    for node in plan["nodes"]:
        node_id = node["id"]
        current = rows.get(node_id, {})
        if current.get("status") == "SKIPPED":
            derived[node_id] = "SKIPPED"
            continue
        if node["outputs"] and all(aid in commits for aid in node["outputs"]):
            derived[node_id] = "DONE"
            continue
        status = dispatch_status.get(current.get("dispatch_id"))
        if status in ("QUEUED", "LEASED", "RUNNING"):
            derived[node_id] = "RUNNING"
        elif status in ("FAILED", "DEAD", "CANCELLED"):
            derived[node_id] = "FAILED"
        elif status == "SUCCEEDED":
            derived[node_id] = (
                "BLOCKED"
                if (current.get("attempt") or 0) >= MAX_NODE_ATTEMPTS
                else "PENDING"
            )
        else:
            derived[node_id] = "PENDING"

    for node_id in blocked_by_upstream(plan, dict(derived)):
        if derived[node_id] == "PENDING":
            derived[node_id] = "BLOCKED"
    return derived


# --------------------------------------------------------- operator actions

def _load_plan(store, case_id):
    row = store.scalar(
        "SELECT value FROM idempotency WHERE key=?", ("plan:%s" % case_id,)
    )
    if row is None:
        return None
    try:
        return json.loads(row[0])
    except (TypeError, ValueError):
        return None


def _reopen_case(cur, case_id):
    cur.execute(
        "UPDATE cases SET status='OPEN', state_reason=NULL WHERE id=? "
        "AND status='BLOCKED'",
        (case_id,),
    )


def resume_node(store, case_id, node_id):
    """Operator decision: BLOCKED/FAILED node (and upstream-blocked descendants) -> PENDING."""
    plan = _load_plan(store, case_id)
    if plan is None:
        return False, "no plan v2 for case %s" % case_id
    rev = _plan_rev(plan)
    with store.transaction() as cur:
        states = load_states(cur, case_id, rev)
        target = states.get(node_id)
        if target is None:
            return False, "no such node: %s" % node_id
        prev_status = target["status"]
        if prev_status not in ("BLOCKED", "FAILED"):
            return False, "node %s is %s, not resumable" % (node_id, prev_status)

        mark(cur, case_id, rev, node_id, "PENDING", reason=None)
        target["status"] = "PENDING"
        target["reason"] = None

        while True:
            revived = False
            for nid, nrow in states.items():
                reason = nrow["reason"] or ""
                if nrow["status"] == "BLOCKED" and reason.startswith("upstream:"):
                    upstream = reason.split(":", 1)[1]
                    if states.get(upstream, {}).get("status") in (
                        "PENDING", "RUNNING", "DONE"
                    ):
                        mark(cur, case_id, rev, nid, "PENDING", reason=None)
                        nrow["status"] = "PENDING"
                        nrow["reason"] = None
                        revived = True
            if not revived:
                break

        _reopen_case(cur, case_id)
        engine.record_event(cur, "node_resumed", {
            "case_id": case_id, "node_id": node_id, "from": prev_status,
        })
    return True, "node %s resumed" % node_id


def skip_node(store, case_id, node_id):
    """Operator decision: PENDING optional node -> SKIPPED."""
    plan = _load_plan(store, case_id)
    if plan is None:
        return False, "no plan v2 for case %s" % case_id
    rev = _plan_rev(plan)
    with store.transaction() as cur:
        row = cur.execute(
            "SELECT status, participation FROM plan_nodes WHERE "
            "case_id=? AND plan_rev=? AND node_id=?",
            (case_id, rev, node_id),
        ).fetchone()
        if row is None:
            return False, "no such node: %s" % node_id
        if row[1] != "optional":
            return False, (
                "node %s is required; only optional nodes can be skipped" % node_id
            )
        if row[0] != "PENDING":
            return False, "node %s is %s, not PENDING" % (node_id, row[0])
        mark(cur, case_id, rev, node_id, "SKIPPED", reason="operator_skip")
        _reopen_case(cur, case_id)
        engine.record_event(cur, "node_skipped", {
            "case_id": case_id, "node_id": node_id,
        })
    return True, "node %s skipped" % node_id


# ------------------------------------------------------------- instructions

def _short_sha(sha):
    text = str(sha or "")
    return "%s...%s" % (text[:4], text[-3:]) if len(text) > 8 else text


def _hhmm(iso_text):
    try:
        return _parse_ts(iso_text).strftime("%H:%M")
    except (TypeError, ValueError):
        return ""


def _read_bounded_text(stored_path):
    """Read up to _MAX_PRELOAD_READ_BYTES so huge blobs never spike RSS."""
    if not stored_path:
        return None, 0
    try:
        total_bytes = os.path.getsize(stored_path)
        with open(stored_path, "rb") as f:
            raw = f.read(_MAX_PRELOAD_READ_BYTES)
    except OSError:
        return None, 0
    text = raw.decode("utf-8", errors="replace")
    return text, total_bytes


def _render_input_lines(entries, nodes):
    out = []
    for entry in entries:
        owner = nodes.get(entry["owner_node"]) or {}
        out.append("- %s: %s" % (entry["artifact"], entry["path"]))
        out.append(
            "  sha256: %s ／ 作成: %s（%s）attempt %d ／ 確定 %s"
            % (
                _short_sha(entry["sha256"]),
                entry["owner_node"],
                owner.get("seat") or "",
                entry["attempt"],
                _hhmm(entry["committed_at"]),
            )
        )
        if entry.get("stored_path"):
            out.append(
                "  ワークスペース上の内容が上の sha256 と違う場合は、"
                "正本 %s を使うこと。" % entry["stored_path"]
            )
    return out


def _render_case_and_node(plan, node, attempt):
    brief = plan.get("brief") or {}
    case_info = plan.get("case") or {}
    lines = [
        "【案件】%s（plan_ref: %s / node: %s / attempt: %d）"
        % (
            case_info.get("slug") or "",
            plan.get("plan_ref") or "",
            node["id"],
            attempt,
        ),
        "【確定 brief】sha256:%s" % _short_sha(case_info.get("brief_sha256")),
    ]
    if brief.get("title"):
        lines.append("題名: %s" % brief["title"])
    if brief.get("deliverable"):
        lines.append("納品物: %s" % brief["deliverable"])
    if brief.get("constraints"):
        lines.append("条件: %s" % " / ".join(brief["constraints"]))
    if brief.get("source_quote"):
        lines.append("依頼原文: 「%s」" % brief["source_quote"])
    lines.append("※ brief に無い題材・条件を足さないこと。")
    lines.append("")
    lines.append("【あなたの工程】%s" % (node.get("name") or node["id"]))
    lines.append("範囲: %s" % (node.get("scope") or ""))
    return lines


def _render_repair_notes(missing_prev, violations, poke=None, takeover_from=None):
    lines = []
    if missing_prev:
        lines.append("")
        lines.append("【前回の不足（修理）】")
        for item in missing_prev:
            lines.append(
                "- 前回 attempt で欠けていた出力: %s（理由: %s）"
                % (item.get("artifact"), item.get("why"))
            )
    if takeover_from:
        lines.append("")
        lines.append("【引き継ぎ】")
        lines.append(
            "%s が仕上げられなかったため、統合役であるあなたがこの工程を"
            "自分で作ることになりました。欠けている成果物を完成させて保存してください。"
            % takeover_from
        )
    if poke:
        lines.append("")
        lines.append("【催促】")
        lines.append(poke)
        lines.append(
            "まず短く応答してから、成果物を完成させて保存してください。"
            "告知だけで終わらないこと。"
        )
    if violations:
        lines.append("")
        lines.append("【前回の監査違反（修理）】")
        lines.append(
            "前回の作業で次の違反が記録されました。宣言された出力と自分の工程の"
            "範囲だけを書き、他工程の成果物や入力には触れないでください。"
        )
        for item in violations:
            lines.append("- %s: %s" % (item.get("kind"), item.get("path")))
    return lines


def _render_input_sections(snapshot, nodes):
    blocking = [e for e in snapshot if e["mode"] == "blocking"]
    optional = [e for e in snapshot if e["mode"] != "blocking"]
    lines = ["", "【入力（確定済み。この版を使うこと）】"]
    lines += _render_input_lines(blocking, nodes) or ["（なし）"]
    lines.append("")
    lines.append("【任意入力】")
    lines += _render_input_lines(optional, nodes) or ["なし"]

    for entry in blocking + optional:
        text, total_bytes = _read_bounded_text(entry.get("stored_path") or "")
        if not text or not text.strip():
            continue
        truncated = total_bytes > _MAX_PRELOAD_READ_BYTES
        if not truncated and len(text) <= _INLINE_PRELOAD_CHARS:
            lines += ["", "【入力本文: %s】" % entry.get("path", ""), text]
            continue
        excerpt = ""
        excerpt = ""
        if _summarizer is not None:
            try:
                excerpt = (_summarizer(text[:_EXCERPT_INPUT_CHARS])
                           or "").strip()
            except Exception:
                excerpt = ""
        size_label = "%dバイト超" % total_bytes if truncated else "全文 %d字" % len(text)
        if excerpt:
            lines += [
                "",
                "【入力抜粋(Lite): %s（%s、必要ならパスから読むこと）】"
                % (entry.get("path", ""), size_label),
                excerpt,
            ]
        else:
            lines += [
                "",
                "【入力: %s（%s、パスから読むこと）】"
                % (entry.get("path", ""), size_label),
            ]
    return lines


def _render_output_section(plan, node, artifacts):
    case_info = plan.get("case") or {}
    lines = ["", "【あなたが作る出力（このパス・このファイル名で保存）】"]
    outputs = {}
    for artifact_id in node["outputs"]:
        artifact = artifacts[artifact_id]
        outputs[artifact_id] = artifact["path"]
        lines.append(
            "- %s: %s（種別: %s）"
            % (artifact_id, artifact["path"], artifact.get("kind") or "")
        )
    lines.append(
        "作業メモが必要なら work/%s/%s/_scratch/ に置くこと。"
        % (case_info.get("slug") or "", node["id"])
    )
    lines.append("")
    lines.append("【してはいけないこと】")
    lines.append("- 上記の出力パス・_scratch 以外に新しいファイルを作らない。")
    lines.append("- 入力ファイルを編集・上書きしない。")
    lines.append(
        "- 上流工程を自分でやり直したり代わりに作ったりしない。"
        "入力に不備があれば作業を止め、結果に \"input_problem\" "
        "を書いて終了すること。"
    )
    lines.append("")
    lines.append("【完了の条件】")
    lines.append("上記の出力をすべて保存したうえで、結果 JSON に次を含める:")
    lines.append(json.dumps({"outputs": outputs}, ensure_ascii=False))
    if len(plan["nodes"]) >= 2:
        others = sorted({
            n["seat"] for n in plan["nodes"] if n["seat"] != node["seat"]
        })
        lines.append("")
        lines.append("【相談】")
        lines.append(
            "相談先はこの案件の担当席に限ります: %s。結果 JSON の "
            "\"dispatches\" に {\"target_resident\": \"<席>\", "
            "\"instruction\": \"<相談内容>\"} を入れると、その席へ相談"
            "として渡されます。" % "、".join(others)
        )
    return lines


def render_instruction(plan, node, snapshot, attempt, missing_prev=None,
                       violations=None, poke=None, takeover_from=None):
    """The section-4 dispatch instruction for one node attempt (pure)."""
    artifacts = {a["id"]: a for a in plan["artifacts"]}
    nodes = {n["id"]: n for n in plan["nodes"]}
    lines = _render_case_and_node(plan, node, attempt)
    lines += _render_repair_notes(missing_prev, violations, poke, takeover_from)
    lines += _render_input_sections(snapshot, nodes)
    lines += _render_output_section(plan, node, artifacts)
    return "\n".join(lines)


def dispatch_family(cur, case_id, dispatch_id):
    """(status, updated_at, [dispatch_id + descendant ids]) for one dispatch."""
    row = cur.execute(
        "SELECT status, updated_at FROM dispatches WHERE id=?", (dispatch_id,)
    ).fetchone()
    if row is None:
        return None, None, []
    owner_ids = [dispatch_id]
    for children in _dispatch_descendant_levels(cur, case_id, [dispatch_id]):
        owner_ids.extend(child_id for child_id, _ in children)
    return row[0], row[1], owner_ids


def path_owner_db(cur, case_id, rel_path):
    """(node_id, current dispatch_id) owning a workspace path, or None."""
    row = cur.execute(
        "SELECT value FROM idempotency WHERE key=?", ("plan:%s" % case_id,)
    ).fetchone()
    if not row:
        return None
    try:
        plan = json.loads(row[0])
    except (TypeError, ValueError):
        return None
    owned = path_owner(plan, rel_path)
    if owned is None:
        return None
    node_id = owned[0]
    state = cur.execute(
        "SELECT dispatch_id FROM plan_nodes WHERE case_id=? AND "
        "plan_rev=? AND node_id=?",
        (case_id, _plan_rev(plan), node_id),
    ).fetchone()
    return (node_id, state[0] if state else None)

