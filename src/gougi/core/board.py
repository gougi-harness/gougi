# SPDX-License-Identifier: Apache-2.0
"""Case board (design stage 3): a pure projection of one case's
plan execution, rendered as one room post that is edited in place
as nodes move.

The projection reads plan_nodes / artifact_commits / audit_events /
dispatches only -- it never derives state of its own, so the board
can be rebuilt at any time and can never disagree with the ledger
for longer than one sweep. The board post itself is an ordinary
outbox row (render_key ("board", case_id, 1), resident lite);
sweep() rewrites its message and edits the delivered Mattermost
post, the same pattern the turn placeholders use.
"""

import json

from . import control, dataflow

_MARKS = {
    "DONE": "✅", "RUNNING": "🔄", "PENDING": "⏳",
    "FAILED": "❌", "BLOCKED": "⛔", "SKIPPED": "⏭",
    "SUCCEEDED": "✅", "QUEUED": "⏳", "CANCELLED": "⏭",
    "DEAD": "❌", "LEASED": "🔄",
}


def _decode_json(value, fallback):
    try:
        return json.loads(value)
    except (TypeError, ValueError):
        return fallback


def _plan(cur, case_id):
    row = cur.execute(
        "SELECT value FROM idempotency WHERE key=?",
        ("plan:%s" % case_id,)).fetchone()
    if not row:
        return None
    return _decode_json(row[0], None)


def _project_node(node, states, artifacts, commits):
    state = states.get(node["id"]) or {}
    outputs = []
    for artifact_id in node.get("outputs") or []:
        artifact = artifacts.get(artifact_id) or {}
        commit = commits.get(artifact_id)
        outputs.append({
            "artifact": artifact_id,
            "path": artifact.get("path"),
            "kind": artifact.get("kind"),
            "final": bool(artifact.get("final")),
            "committed": commit is not None,
            "attempt": (commit or {}).get("attempt"),
        })
    return {
        "id": node["id"],
        "name": node.get("name") or node["id"],
        "seat": node.get("seat"),
        "participation": node.get("participation"),
        "integrator": node.get("role") == "integrator",
        "status": state.get("status") or "PENDING",
        "attempt": state.get("attempt") or 0,
        "reason": state.get("reason"),
        "outputs": outputs,
    }


def project(cur, case_id):
    """The board data for one case, or None when the case has no
    v2 plan (v1 and light cases get no board)."""
    case = cur.execute(
        "SELECT status, phase FROM cases WHERE id=?",
        (case_id,)).fetchone()
    if not case:
        return None
    plan = _plan(cur, case_id)
    if not plan or not plan.get("nodes"):
        return None
    rev = plan.get("plan_rev") or 1
    states = dataflow.load_states(cur, case_id, rev)
    commits = dataflow.load_live_commits(cur, case_id, rev)
    artifacts = {a["id"]: a for a in plan.get("artifacts") or []}
    nodes = [_project_node(node, states, artifacts, commits)
             for node in plan["nodes"]]
    audit_rows = cur.execute(
        "SELECT kind, severity, count(*) FROM audit_events "
        "WHERE case_id=? GROUP BY kind, severity",
        (case_id,)).fetchall()
    audit = [{"kind": k, "severity": s, "count": n}
             for (k, s, n) in audit_rows]
    identity = plan.get("identity") or {}
    return {
        "case_id": case_id,
        "slug": (identity.get("slug")
                 or (plan.get("case") or {}).get("slug")
                 or plan.get("slug")),
        "status": case[0],
        "phase": case[1],
        "template": (plan.get("template") or {}).get("id"),
        "nodes": nodes,
        "audit": audit,
    }


def render_text(proj):
    """Compact Markdown for the room. Node lines first (plan
    order), then the audit tally when anything was recorded."""
    lines = ["案件ボード: %s" % (proj.get("slug") or proj["case_id"])]
    lines.append("状態: %s／%s" % (proj.get("status") or "?",
                                   proj.get("phase") or "-"))
    for node in proj["nodes"]:
        mark = _MARKS.get(node["status"], "・")
        head = "%s %s（%s）" % (mark, node["name"], node["seat"])
        if node["integrator"]:
            head += "／統合役"
        if node["attempt"]:
            head += " attempt %d" % node["attempt"]
        if node["status"] in ("BLOCKED", "FAILED") and node["reason"]:
            head += " — %s" % node["reason"]
        lines.append(head)
        for out in node["outputs"]:
            lines.append("　- %s %s" % (
                out["path"] or out["artifact"],
                "✓" if out["committed"] else "…"))
    audit = proj.get("audit") or []
    if audit:
        parts = ["%s(%s) %d件" % (a["kind"], a["severity"], a["count"])
                 for a in audit]
        lines.append("監査: " + "、".join(parts))
    return "\n".join(lines)


def ensure_post(store, case_id, orch):
    """Create the board post for a freshly divided v2 case (once;
    the render key dedupes). Best-effort: a board failure must
    never break the division."""
    channel_id = orch.get("channel_id")
    if not channel_id:
        return
    try:
        with store.transaction() as cur:
            proj = project(cur, case_id)
            if proj is None:
                return
            control._enqueue_notice(
                cur, case_id=case_id,
                render_key=("board", case_id, 1),
                message=render_text(proj), channel_id=channel_id,
                resident="lite")
    except Exception:
        pass


def sweep(store, client_for):
    """Refresh every live board post whose projection moved.

    Called by the runner each cycle (the backstage-sweep pattern).
    Updates the outbox row's message first, then edits the
    delivered post when its id is on record; a board whose post
    has not been flushed yet simply delivers the latest text.
    Returns the number of boards updated."""
    rows = store.fetchall(
        "SELECT id, case_id, message, props FROM outbox "
        "WHERE record_type='board' AND case_id IS NOT NULL")
    updated = 0
    for (row_id, case_id, message, encoded) in rows:
        try:
            with store.transaction() as cur:
                proj = project(cur, case_id)
            if proj is None:
                continue
            text = render_text(proj)
            if text == message:
                continue
            props = _decode_json(encoded or "{}", {})
            resident = props.get("_harness_resident") or "lite"
            post_row = store.scalar(
                "SELECT value FROM idempotency WHERE key=?",
                ("outbox_post:%s" % row_id,))
            post_id = post_row[0] if post_row else None
            if post_id and client_for is not None:
                client = client_for(resident)
                edit = getattr(client, "edit_message", None)
                if callable(edit):
                    edit(post_id, text)
            with store.transaction() as cur:
                cur.execute(
                    "UPDATE outbox SET message=? WHERE id=?",
                    (text, row_id))
            updated += 1
        except Exception:
            continue
    return updated
