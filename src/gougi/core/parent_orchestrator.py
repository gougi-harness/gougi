# SPDX-License-Identifier: Apache-2.0
"""Muse-parent orchestrator for heavy Console cases.

Step 6 rewrite (contract-compatible with harness.parent_orchestrator):
- Preserves schema ``parent-orch/v1``, phase ``ORCHESTRATE``, all public
  functions (assignable_seats, validate_plan, load_record, list_records,
  public_record, create_case, submit_plan, apply_action, verify_files,
  advance_case, overview, main), and CLI subcommands.
- Fixes:
  1. Unifies file verification onto harness.deliverable_gate (SPEC-INVENTORY #2):
     handles dropped '~' paths and enforces os.path.realpath() confinement
     under WORKSPACE_ROOT to prevent symlink escapes.
  2. Eliminates N+1 SQLite queries in public_record() and overview() by
     batch-fetching case rows and dispatch statuses with WHERE id IN (...).
  3. Cancels non-terminal nodes on action='cancel' so overview() does not
     report stale running_nodes counts after case cancellation.
  4. Prevents node id collision in _ensure_integrator() when a plan already
     contains a non-integrator node named 'integrate'.
  5. Replaces O(N^2) queue.pop(0) with collections.deque in DAG validation
     and splits validate_plan() / apply_action() / advance_case() into
     focused helpers.
"""
import argparse
from collections import deque
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
import re
import sys
import uuid

from . import settings, control, deliverable_gate, engine, seats
from .store import Store, now_iso

SCHEMA = "parent-orch/v1"
PHASE = "ORCHESTRATE"
NON_ASSIGNABLE_SEATS = settings.NON_ASSIGNABLE_SEATS
WORKSPACE_DIR = deliverable_gate.WORKSPACE_DIR
WORKSPACE_ROOT = deliverable_gate.WORKSPACE_ROOT
MAX_NODES = 24
MAX_NODES_PER_SEAT = 6
MAX_DEPTH = 8
TERMINAL_DISPATCH = {"SUCCEEDED", "FAILED", "DEAD", "CANCELLED"}
NODE_DONE = {"SUCCEEDED", "SKIPPED"}
_ID_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")
_CASE_RE = re.compile(r"^case-[A-Za-z0-9][A-Za-z0-9_-]{0,127}$")


# --------------------------------------------------------------- primitives

def assignable_seats():
    return [s for s in seats.seat_ids() if s not in NON_ASSIGNABLE_SEATS]


def _key(case_id):
    return "parent_orch:" + str(case_id)


def _now_dt():
    return datetime.now(timezone.utc)


def _parse_iso(value):
    try:
        return datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(
            tzinfo=timezone.utc
        )
    except (TypeError, ValueError):
        return None


def _clean_text(value, limit=20000):
    return str(value or "").strip()[:limit]


def _clean_list(value, limit=32, item_limit=1000):
    if value is None:
        return []
    if isinstance(value, str):
        value = [value]
    if not isinstance(value, list):
        raise ValueError("expected a list")
    out = []
    for item in value[:limit]:
        text = _clean_text(item, item_limit)
        if text and text not in out:
            out.append(text)
    return out


def _resolve_seat(value):
    seat = seats.resolve(str(value or "").strip().lower())
    return seat if seat in assignable_seats() else None


def _resolve_seat_list(values, label):
    out = []
    for value in values or []:
        seat = _resolve_seat(value)
        if seat is None:
            raise ValueError("%s seat is not assignable: %s" % (label, value))
        if seat not in out:
            out.append(seat)
    return out


# ----------------------------------------------------------- plan validation

def _normalize_node(raw, index, seen, seat_counts):
    if not isinstance(raw, dict):
        raise ValueError("node %d must be an object" % index)
    node_id = str(raw.get("id") or "node-%d" % (index + 1)).strip().lower()
    if not _ID_RE.match(node_id):
        raise ValueError("invalid node id: %s" % node_id)
    if node_id in seen:
        raise ValueError("duplicate node id: %s" % node_id)
    seen.add(node_id)

    seat = _resolve_seat(raw.get("seat"))
    if seat is None:
        raise ValueError(
            "node %s seat is not assignable: %s" % (node_id, raw.get("seat"))
        )
    seat_counts[seat] = seat_counts.get(seat, 0) + 1
    if seat_counts[seat] > MAX_NODES_PER_SEAT:
        raise ValueError(
            "seat %s has more than %d nodes" % (seat, MAX_NODES_PER_SEAT)
        )

    task = _clean_text(raw.get("task") or raw.get("instruction"), 12000)
    if not task:
        raise ValueError("node %s task is empty" % node_id)
    role = str(raw.get("role") or "worker").strip().lower()
    if role not in ("worker", "reviewer", "integrator"):
        raise ValueError("node %s role is invalid: %s" % (node_id, role))

    return {
        "id": node_id,
        "title": _clean_text(raw.get("title") or node_id, 160),
        "seat": seat,
        "role": role,
        "task": task,
        "scope": _clean_text(raw.get("scope"), 1000),
        "depends_on": _clean_list(raw.get("depends_on"), 16, 80),
        "required_files": _clean_list(raw.get("required_files"), 32, 500),
        "acceptance": _clean_list(raw.get("acceptance"), 32, 1000),
        "required": bool(raw.get("required", True)),
        "status": "PENDING",
        "attempts": 0,
        "dispatch_ids": [],
        "current_dispatch_id": None,
        "result_summary": "",
        "model_used": None,
        "tokens_in": 0,
        "tokens_out": 0,
        "verification": None,
        "repair_reason": "",
        "updated_at": now_iso(),
    }


def _check_dag(normalized):
    by_id = {n["id"]: n for n in normalized}
    for node in normalized:
        for dep in node["depends_on"]:
            if dep not in by_id:
                raise ValueError(
                    "node %s depends on unknown node %s" % (node["id"], dep)
                )
            if dep == node["id"]:
                raise ValueError("node %s depends on itself" % node["id"])

    indegree = {n["id"]: len(n["depends_on"]) for n in normalized}
    downstream = {n["id"]: [] for n in normalized}
    for node in normalized:
        for dep in node["depends_on"]:
            downstream[dep].append(node["id"])

    depth = {n["id"]: 0 for n in normalized}
    ready_q = deque(nid for nid, deg in indegree.items() if deg == 0)
    visited = 0
    while ready_q:
        current = ready_q.popleft()
        visited += 1
        for nxt in downstream[current]:
            depth[nxt] = max(depth[nxt], depth[current] + 1)
            indegree[nxt] -= 1
            if indegree[nxt] == 0:
                ready_q.append(nxt)
    if visited != len(normalized):
        raise ValueError("plan dependencies are cyclic")
    if depth and max(depth.values()) + 1 > MAX_DEPTH:
        raise ValueError("plan dependency depth exceeds %d" % MAX_DEPTH)


def validate_plan(nodes, required_seats=None, integrator_seat=None):
    """Normalize and validate a parent plan. Raises ValueError."""
    if not isinstance(nodes, list) or not nodes:
        raise ValueError("plan nodes must be a non-empty list")
    if len(nodes) > MAX_NODES:
        raise ValueError("plan has more than %d nodes" % MAX_NODES)

    required = _resolve_seat_list(required_seats, "required")
    integrator = None
    if integrator_seat:
        integrator = _resolve_seat(integrator_seat)
        if integrator is None:
            raise ValueError(
                "integrator seat is not assignable: %s" % integrator_seat
            )

    normalized = []
    seen = set()
    seat_counts = {}
    for index, raw in enumerate(nodes):
        normalized.append(_normalize_node(raw, index, seen, seat_counts))

    _check_dag(normalized)

    assigned = {n["seat"] for n in normalized}
    if integrator:
        assigned.add(integrator)
    missing = [s for s in required if s not in assigned]
    if missing:
        raise ValueError("plan drops required seats: %s" % ", ".join(missing))
    if not any(n["required"] for n in normalized):
        raise ValueError("plan needs at least one required node")
    return normalized


# --------------------------------------------------------------- persistence

def _record_from_payload(payload, case_id, origin):
    instruction = _clean_text(
        payload.get("instruction")
        or payload.get("goal")
        or payload.get("message"),
        40000,
    )
    if not instruction:
        raise ValueError("instruction is empty")
    title = (
        _clean_text(payload.get("title"), 180)
        or instruction.splitlines()[0][:120]
    )
    required = _resolve_seat_list(payload.get("required_seats"), "required")
    integrator = payload.get("integrator_seat")
    if integrator:
        integrator = _resolve_seat(integrator)
        if integrator is None:
            raise ValueError("integrator seat is not assignable")

    plan = payload.get("plan") if isinstance(payload.get("plan"), dict) else {}
    raw_nodes = payload.get("nodes") or plan.get("nodes")
    nodes = validate_plan(raw_nodes, required, integrator) if raw_nodes else []

    try:
        max_repairs = int(payload.get("max_repairs", 2))
    except (TypeError, ValueError):
        max_repairs = 2
    max_repairs = max(0, min(5, max_repairs))

    delay = payload.get("auto_plan_delay_s", None)
    auto_plan_at = None
    if delay is not None and not nodes:
        try:
            delay_s = max(0, min(86400, int(delay)))
        except (TypeError, ValueError):
            raise ValueError("auto_plan_delay_s must be an integer or null")
        auto_plan_at = (_now_dt() + timedelta(seconds=delay_s)).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )

    now = now_iso()
    return {
        "schema": SCHEMA,
        "case_id": case_id,
        "parent": "operator",
        "origin": origin,
        "title": title,
        "instruction": instruction,
        "channel_id": payload.get("channel_id"),
        "required_seats": required,
        "integrator_seat": integrator,
        "final_required_files": _clean_list(
            payload.get("final_required_files"), 32, 500
        ),
        "acceptance": _clean_list(payload.get("acceptance"), 32, 1000),
        "max_repairs": max_repairs,
        "auto_close": bool(payload.get("auto_close", False)),
        "auto_plan_at": auto_plan_at,
        "plan_source": "parent" if nodes else None,
        "status": "RUNNING" if nodes else "WAITING_PLAN",
        "checkpoint": None if nodes else {
            "kind": "PLAN_REQUIRED",
            "reason": "Muse parent plan has not been submitted",
            "created_at": now,
        },
        "nodes": nodes,
        "history": [{"ts": now, "event": "created", "actor": origin}],
        "created_at": now,
        "updated_at": now,
    }


def _save(cur, record):
    record["updated_at"] = now_iso()
    cur.execute(
        "INSERT INTO idempotency (key,value) VALUES (?,?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (
            _key(record["case_id"]),
            json.dumps(record, ensure_ascii=False, separators=(",", ":")),
        ),
    )
    cur.execute(
        "UPDATE cases SET updated_at=? WHERE id=?",
        (record["updated_at"], record["case_id"]),
    )


def load_record(store, case_id):
    row = store.scalar(
        "SELECT value FROM idempotency WHERE key=?", (_key(case_id),)
    )
    if not row:
        return None
    try:
        record = json.loads(row[0])
    except (TypeError, ValueError):
        return None
    return record if isinstance(record, dict) else None


def list_records(store, limit=50):
    try:
        limit = max(1, min(200, int(limit)))
    except (TypeError, ValueError):
        limit = 50
    rows = store.fetchall(
        "SELECT value FROM idempotency WHERE key LIKE 'parent_orch:%'"
    )
    records = []
    for (value,) in rows:
        try:
            record = json.loads(value)
        except (TypeError, ValueError):
            continue
        if isinstance(record, dict):
            records.append(record)
    records.sort(key=lambda r: r.get("updated_at") or "", reverse=True)
    return records[:limit]


def _batch_fetch_dispatches(store, dispatch_ids):
    ids = list(dict.fromkeys(d for d in dispatch_ids if d))
    if not ids:
        return {}
    placeholders = ",".join("?" for _ in ids)
    rows = store.fetchall(
        "SELECT id,status,updated_at FROM dispatches WHERE id IN (%s)"
        % placeholders,
        tuple(ids),
    )
    return {row[0]: (row[1], row[2]) for row in rows}


def _batch_fetch_cases(store, case_ids):
    ids = list(dict.fromkeys(c for c in case_ids if c))
    if not ids:
        return {}
    placeholders = ",".join("?" for _ in ids)
    rows = store.fetchall(
        "SELECT id,status,phase,state_reason,created_at,updated_at "
        "FROM cases WHERE id IN (%s)" % placeholders,
        tuple(ids),
    )
    return {row[0]: row[1:] for row in rows}


def _hydrate_public_record(record, case_row, dispatch_map):
    out = dict(record)
    if case_row:
        out["case_status"], out["phase"], out["state_reason"] = case_row[:3]
        out["case_created_at"], out["case_updated_at"] = case_row[3:]
    nodes = []
    for node in record.get("nodes") or []:
        item = dict(node)
        drow = dispatch_map.get(item.get("current_dispatch_id"))
        if drow:
            item["dispatch_status"], item["dispatch_updated_at"] = drow
        nodes.append(item)
    out["nodes"] = nodes
    return out


def public_record(store, record):
    case_row = store.scalar(
        "SELECT status,phase,state_reason,created_at,updated_at "
        "FROM cases WHERE id=?",
        (record["case_id"],),
    )
    dispatch_ids = [
        n.get("current_dispatch_id") for n in record.get("nodes") or []
    ]
    dispatch_map = _batch_fetch_dispatches(store, dispatch_ids)
    return _hydrate_public_record(record, case_row, dispatch_map)


# ------------------------------------------------------------ case mutations

def create_case(store, payload, origin="operator", owner_user_id=None):
    if not isinstance(payload, dict):
        raise ValueError("payload must be an object")
    case_id = str(payload.get("case_id") or "").strip()
    if case_id and not _CASE_RE.match(case_id):
        raise ValueError("invalid case_id")
    if not case_id and payload.get("idempotency_key"):
        case_id = "case-orch-" + hashlib.sha256(
            str(payload["idempotency_key"]).encode("utf-8")
        ).hexdigest()[:32]
    if not case_id:
        seed = "%s\0%s\0%s" % (
            origin, payload.get("title") or "", payload.get("instruction") or ""
        )
        case_id = (
            "case-orch-"
            + hashlib.sha256(seed.encode("utf-8")).hexdigest()[:24]
            + "-"
            + uuid.uuid4().hex[:8]
        )
    existing = load_record(store, case_id)
    if existing:
        return public_record(store, existing)
    if store.scalar("SELECT 1 FROM cases WHERE id=?", (case_id,)):
        raise ValueError("case already exists without a parent record")
    if not payload.get("channel_id"):
        try:
            payload = dict(payload)
            payload["channel_id"] = settings.channel_ids().get("main")
        except Exception:
            pass
    record = _record_from_payload(payload, case_id, origin)
    now = now_iso()
    with store.transaction() as cur:
        cur.execute(
            "INSERT INTO cases (id,root_id,owner_user_id,status,phase,"
            "created_at,updated_at) VALUES (?,?,?,?,?,?,?)",
            (case_id, case_id, owner_user_id or origin, "OPEN", PHASE,
             now, now),
        )
        cur.execute(
            "INSERT INTO idempotency (key,value) VALUES (?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (
                "orch:" + case_id,
                json.dumps({
                    "mode": "muse_parent",
                    "post_id": None,
                    "channel_id": record.get("channel_id"),
                    "instruction": record["instruction"],
                    "nominees": record["required_seats"],
                }, ensure_ascii=False, separators=(",", ":")),
            ),
        )
        _save(cur, record)
        engine.record_event(cur, "parent_orch_created", {
            "case_id": case_id, "origin": origin,
            "status": record["status"], "nodes": len(record["nodes"]),
        })
    return public_record(store, record)


def submit_plan(store, case_id, payload, actor="operator"):
    record = load_record(store, case_id)
    if record is None:
        raise KeyError(case_id)
    if any(n.get("dispatch_ids") for n in record.get("nodes") or []):
        raise ValueError("plan cannot be replaced after dispatch")
    plan = payload.get("plan") if isinstance(payload, dict) else None
    raw_nodes = None
    integrator = record.get("integrator_seat")
    if isinstance(plan, dict):
        raw_nodes = plan.get("nodes")
        integrator = plan.get("integrator_seat") or integrator
    if isinstance(payload, dict):
        raw_nodes = payload.get("nodes") or raw_nodes
        integrator = payload.get("integrator_seat") or integrator
        if payload.get("final_required_files") is not None:
            record["final_required_files"] = _clean_list(
                payload.get("final_required_files"), 32, 500
            )
        if payload.get("acceptance") is not None:
            record["acceptance"] = _clean_list(
                payload.get("acceptance"), 32, 1000
            )
    nodes = validate_plan(raw_nodes, record.get("required_seats"), integrator)
    record["nodes"] = nodes
    record["integrator_seat"] = _resolve_seat(integrator) if integrator else None
    record["plan_source"] = actor
    record["status"] = "RUNNING"
    record["checkpoint"] = None
    record["auto_plan_at"] = None
    record.setdefault("history", []).append({
        "ts": now_iso(), "event": "plan_submitted", "actor": actor,
        "nodes": len(nodes),
    })
    with store.transaction() as cur:
        cur.execute(
            "UPDATE cases SET status='OPEN',phase=?,state_reason=NULL,"
            "updated_at=? WHERE id=?",
            (PHASE, now_iso(), case_id),
        )
        _save(cur, record)
        engine.record_event(cur, "parent_orch_plan", {
            "case_id": case_id, "actor": actor, "nodes": len(nodes),
        })
    return public_record(store, record)


def _node(record, node_id):
    for node in record.get("nodes") or []:
        if node.get("id") == node_id:
            return node
    raise ValueError("unknown node: %s" % node_id)


def _apply_node_action(record, action, payload, now):
    node = _node(record, str(payload.get("node_id") or ""))
    if node.get("status") in ("QUEUED", "RUNNING"):
        raise ValueError("node is still running")
    if action == "skip_node":
        if node.get("required") and not payload.get("force"):
            raise ValueError("required node needs force=true to skip")
        node["status"] = "SKIPPED"
        node["repair_reason"] = _clean_text(
            payload.get("reason") or "skipped by parent", 1000
        )
    else:
        if action == "reassign_node":
            seat = _resolve_seat(payload.get("seat"))
            if seat is None:
                raise ValueError("seat is not assignable")
            node["seat"] = seat
        instruction = _clean_text(payload.get("instruction"), 12000)
        if instruction:
            node["task"] = instruction
        node["status"] = "PENDING"
        node["repair_base"] = int(node.get("attempts") or 0)
        node["current_dispatch_id"] = None
        node["repair_reason"] = _clean_text(
            payload.get("reason") or "repair requested by parent", 2000
        )
    node["updated_at"] = now
    record["status"] = "RUNNING"
    if (record.get("checkpoint") or {}).get("node_id") == node["id"]:
        record["checkpoint"] = None


def apply_action(store, case_id, payload, actor="operator"):
    if not isinstance(payload, dict):
        raise ValueError("action payload must be an object")
    action = str(payload.get("action") or "").strip()
    if action == "submit_plan":
        return submit_plan(store, case_id, payload, actor=actor)
    record = load_record(store, case_id)
    if record is None:
        raise KeyError(case_id)
    now = now_iso()
    case_status = None
    phase = PHASE

    if action == "approve_final":
        checkpoint = record.get("checkpoint") or {}
        if (
            checkpoint.get("kind") not in ("FINAL_REVIEW", "FINAL_FILES_MISSING")
            and record.get("status") != "WAITING_FINAL"
        ):
            raise ValueError("case is not waiting for final approval")
        record["status"] = "DONE"
        record["checkpoint"] = None
        case_status, phase = "DONE", "CLOSED"
    elif action == "cancel":
        record["status"] = "CANCELLED"
        record["checkpoint"] = None
        for node in record.get("nodes") or []:
            if node.get("status") not in NODE_DONE and node.get("status") != "FAILED":
                node["status"] = "CANCELLED"
                node["updated_at"] = now
        case_status, phase = "CANCELLED", "CLOSED"
    elif action in ("repair_node", "reassign_node", "skip_node"):
        _apply_node_action(record, action, payload, now)
    elif action == "auto_plan_now":
        if record.get("status") != "WAITING_PLAN":
            raise ValueError("case is not waiting for a plan")
        record["auto_plan_at"] = (
            _now_dt() - timedelta(seconds=1)
        ).strftime("%Y-%m-%dT%H:%M:%SZ")
    elif action == "add_node":
        raw = payload.get("node")
        if not isinstance(raw, dict):
            raise ValueError("node must be an object")
        existing = record.get("nodes") or []
        merged = validate_plan(
            existing + [raw], record.get("required_seats"),
            record.get("integrator_seat"),
        )
        old = {n["id"]: n for n in existing}
        record["nodes"] = [old.get(n["id"], n) for n in merged]
        record["status"] = "RUNNING"
        record["checkpoint"] = None
    elif action == "request_integration":
        seat = _resolve_seat(
            payload.get("seat") or record.get("integrator_seat")
        )
        if seat is None:
            raise ValueError("integrator seat is not assignable")
        record["integrator_seat"] = seat
        for node in record.get("nodes") or []:
            if node.get("role") == "integrator" and node.get("status") not in NODE_DONE:
                node["status"] = "PENDING"
                node["repair_base"] = int(node.get("attempts") or 0)
                node["current_dispatch_id"] = None
        record["status"] = "RUNNING"
        record["checkpoint"] = None
    else:
        raise ValueError("unknown action: %s" % action)

    record.setdefault("history", []).append({
        "ts": now, "event": action, "actor": actor,
        "node_id": payload.get("node_id"),
    })
    with store.transaction() as cur:
        if case_status:
            cur.execute(
                "UPDATE cases SET status=?,phase=?,updated_at=? WHERE id=?",
                (case_status, phase, now, case_id),
            )
        else:
            cur.execute(
                "UPDATE cases SET status='OPEN',phase=?,state_reason=NULL,"
                "updated_at=? WHERE id=?",
                (PHASE, now, case_id),
            )
        _save(cur, record)
        engine.record_event(cur, "parent_orch_action", {
            "case_id": case_id, "action": action, "actor": actor,
        })
    return public_record(store, record)


# --------------------------------------------------------- file verification

def _resolve_file(path):
    return deliverable_gate.resolve_workspace_file(
        path, workspace_dir=WORKSPACE_DIR, workspace_root=WORKSPACE_ROOT,
    )


def verify_files(paths):
    return deliverable_gate.verify_required_files(
        paths, workspace_dir=WORKSPACE_DIR, workspace_root=WORKSPACE_ROOT,
    )


# --------------------------------------------------------- dispatch & advance

def _dispatch_row(store, dispatch_id):
    if not dispatch_id:
        return None
    row = store.scalar(
        "SELECT status,result,updated_at FROM dispatches WHERE id=?",
        (dispatch_id,),
    )
    if not row:
        return None
    try:
        result = json.loads(row[1] or "{}")
    except (TypeError, ValueError):
        result = {}
    return {"status": row[0], "result": result, "updated_at": row[2]}


def _node_instruction(record, node):
    by_id = {n["id"]: n for n in record.get("nodes") or []}
    upstream = []
    for dep_id in node.get("depends_on") or []:
        dep = by_id.get(dep_id) or {}
        upstream.append("- %s (%s): %s" % (
            dep_id, dep.get("seat") or "?",
            (dep.get("result_summary") or "")[:600],
        ))
    lines = [
        "【Muse親 Orchestrator 案件】",
        "案件: %s" % record.get("title"),
        "全体目標: %s" % record.get("instruction"),
        "",
        "【あなたの担当ノード】",
        "node: %s / seat: %s / role: %s" % (
            node["id"], node["seat"], node.get("role") or "worker",
        ),
        "task: %s" % node["task"],
    ]
    if node.get("scope"):
        lines.append("scope: %s" % node["scope"])
    if upstream:
        lines += ["", "【上流ノードの要約】"] + upstream
    if node.get("acceptance"):
        lines += ["", "【受入条件】"] + ["- " + item for item in node["acceptance"]]
    if node.get("required_files"):
        lines += ["", "【必須成果物ファイル】"] + [
            "- " + item for item in node["required_files"]
        ]
        lines.append(
            "相対パスは共有ワークスペース %s 配下として保存してください。"
            % WORKSPACE_DIR
        )
    if node.get("repair_reason"):
        lines += ["", "【再発注理由】", node["repair_reason"]]
    lines += [
        "",
        "【返却契約】",
        "- 担当範囲だけを完了し、他のノードの成果物を壊さないこと。",
        "- 最終回答は短く、実施内容、保存ファイル、検証結果、残課題だけを書くこと。",
        "- 個人情報や私的な素材を新たに取り込まないこと。",
        "- できていないことを完了と言わないこと。",
    ]
    return "\n".join(lines)


def _create_node_dispatch(cur, store, record, node):
    instruction = _node_instruction(record, node)
    snapshot = {
        "thread_root_id": record["case_id"],
        "until_post_id": record["case_id"],
        "instruction": instruction,
        "channel_id": record.get("channel_id"),
        "internal": True,
        "effort_tier": "max",
        "parent_orch": {
            "case_id": record["case_id"],
            "node_id": node["id"],
            "attempt": node["attempts"] + 1,
        },
    }
    snapshot = seats.dispatch_snapshot(snapshot, node["seat"])
    snapshot.setdefault("resident", node["seat"])
    source = "parent-orch:%s:%s:%d" % (
        record["case_id"], node["id"], node["attempts"] + 1,
    )
    return control.gated_create_dispatch(
        store, case_id=record["case_id"], source_turn_id=source,
        ordinal=0, target_resident=node["seat"],
        instruction=instruction, input_ref=snapshot,
        kind="phase", _cur=cur,
    )


def _fallback_nodes(record, required):
    seats = assignable_seats()
    fallback = required or [settings.VALVE_SEAT
                            if settings.VALVE_SEAT in seats else seats[0]]
    return [{
        "id": "node-%d" % (index + 1),
        "title": "全体担当",
        "seat": seat,
        "task": record["instruction"],
        "scope": "全体",
        "required": True,
    } for index, seat in enumerate(fallback)], fallback[0]


def _auto_plan(store, record):
    from . import triage
    required = record.get("required_seats") or []
    seats = required or assignable_seats()
    try:
        plan = triage.plan(
            record["instruction"], seats, all_addressed=not required
        )
    except Exception:
        plan = None

    nodes = []
    integrator = record.get("integrator_seat")
    if isinstance(plan, dict) and plan.get("assignments"):
        for index, item in enumerate(plan["assignments"]):
            if not isinstance(item, dict):
                continue
            nodes.append({
                "id": "node-%d" % (index + 1),
                "title": item.get("scope") or item.get("task") or "node",
                "seat": item.get("seat"),
                "task": item.get("task") or record["instruction"],
                "scope": item.get("scope") or "",
                "required": bool(item.get("required", True)),
            })
        integrator = integrator or plan.get("integrator")

    if not nodes:
        nodes, fb_integrator = _fallback_nodes(record, required)
        integrator = integrator or fb_integrator
    try:
        record["nodes"] = validate_plan(nodes, required, integrator)
    except ValueError:
        fb_nodes, fb_integrator = _fallback_nodes(record, required)
        record["nodes"] = validate_plan(fb_nodes, required, fb_integrator)
        integrator = fb_integrator

    record["integrator_seat"] = _resolve_seat(integrator) if integrator else None
    record["plan_source"] = "lite-auto"
    record["status"] = "RUNNING"
    record["checkpoint"] = None
    record["auto_plan_at"] = None
    record.setdefault("history", []).append({
        "ts": now_iso(), "event": "auto_plan", "actor": "lite",
        "nodes": len(record["nodes"]),
    })


def _settle_node(store, record, node):
    row = _dispatch_row(store, node.get("current_dispatch_id"))
    if row is None:
        return False
    status = row["status"]
    if status not in TERMINAL_DISPATCH:
        mapped = "RUNNING" if status == "RUNNING" else "QUEUED"
        if node.get("status") != mapped:
            node["status"] = mapped
            node["updated_at"] = now_iso()
            return True
        return False

    result = row["result"] if isinstance(row["result"], dict) else {}
    text = str(result.get("text") or "").strip()
    node["result_summary"] = text[:1600]
    node["model_used"] = result.get("model_used")
    node["tokens_in"] = int(result.get("tokens_in") or 0)
    node["tokens_out"] = int(result.get("tokens_out") or 0)
    node["updated_at"] = now_iso()

    if status == "SUCCEEDED" and text:
        verification = verify_files(node.get("required_files"))
        node["verification"] = verification
        if verification["ok"]:
            node["status"] = "SUCCEEDED"
            node["repair_reason"] = ""
            return True
        reason = "必須成果物が見つかりません: %s" % ", ".join(
            verification["missing"]
        )
    elif status == "SUCCEEDED":
        node["verification"] = {
            "ok": False, "present": [], "missing": [],
            "checked_at": now_iso(), "error": "empty result",
        }
        reason = "結果本文が空です"
    else:
        node["verification"] = {
            "ok": False, "present": [],
            "missing": list(node.get("required_files") or []),
            "checked_at": now_iso(), "error": status,
        }
        reason = "dispatch が %s で終了しました" % status

    if (int(node.get("attempts") or 0)
            - int(node.get("repair_base") or 0)
            <= int(record.get("max_repairs", 2))):
        node["status"] = "PENDING"
        node["current_dispatch_id"] = None
        node["repair_reason"] = reason
    elif node.get("required"):
        node["status"] = "FAILED"
        node["repair_reason"] = reason
        record["status"] = "WAITING_PARENT"
        record["checkpoint"] = {
            "kind": "NODE_FAILED",
            "node_id": node["id"],
            "reason": reason,
            "created_at": now_iso(),
        }
    else:
        node["status"] = "FAILED"
        node["repair_reason"] = reason
    return True


def _ready_nodes(record):
    by_id = {n["id"]: n for n in record.get("nodes") or []}
    ready = []
    for node in record.get("nodes") or []:
        if node.get("status") != "PENDING":
            continue
        deps = [by_id.get(dep) for dep in node.get("depends_on") or []]
        if all(dep and dep.get("status") in NODE_DONE for dep in deps):
            ready.append(node)
    return ready


def _ensure_integrator(record):
    nodes = record.get("nodes") or []
    if any(n.get("role") == "integrator" for n in nodes):
        return False
    seat = record.get("integrator_seat")
    if not seat:
        return False
    required_nodes = [n for n in nodes if n.get("required")]
    if not required_nodes or not all(
        n.get("status") in NODE_DONE for n in required_nodes
    ):
        return False

    existing_ids = {n.get("id") for n in nodes}
    node_id = "integrate"
    if node_id in existing_ids:
        node_id = "integrate-final"
        suffix = 2
        while node_id in existing_ids:
            node_id = "integrate-final-%d" % suffix
            suffix += 1

    node = validate_plan([{
        "id": node_id,
        "title": "統合と最終検証",
        "seat": seat,
        "role": "integrator",
        "task": (
            "各ノードの成果物を統合し、全体目標と受入条件を満たす最終形に"
            "してください。重複や食い違いは正式版を決めて解消し、"
            "検証結果と残課題を短く報告してください。"
        ),
        "scope": "最終成果物",
        "depends_on": [],
        "required_files": record.get("final_required_files") or [],
        "acceptance": record.get("acceptance") or [],
        "required": True,
    }], [], seat)[0]
    node["depends_on"] = [n["id"] for n in required_nodes]
    record["nodes"] = nodes + [node]
    record.setdefault("history", []).append({
        "ts": now_iso(), "event": "integrator_added", "actor": "harness",
        "seat": seat,
    })
    return True


def _propagate_failed_deps(record):
    by_id = {n["id"]: n for n in record.get("nodes") or []}
    changed = False
    for node in record.get("nodes") or []:
        if node.get("status") != "PENDING":
            continue
        failed = [
            dep for dep in node.get("depends_on") or []
            if (by_id.get(dep) or {}).get("status") == "FAILED"
        ]
        if not failed:
            continue
        if node.get("required"):
            record["status"] = "WAITING_PARENT"
            record["checkpoint"] = {
                "kind": "NODE_FAILED",
                "node_id": failed[0],
                "reason": "依存ノード %s が失敗しました" % failed[0],
                "created_at": now_iso(),
            }
            return True, True
        node["status"] = "SKIPPED"
        node["repair_reason"] = "依存ノード失敗のためskip"
        changed = True
    return changed, False


def advance_case(store, case_id):
    record = load_record(store, case_id)
    if record is None:
        return False
    row = store.scalar("SELECT status,phase FROM cases WHERE id=?", (case_id,))
    if not row or row[0] != "OPEN" or row[1] != PHASE:
        return False

    changed = False
    if record.get("status") == "WAITING_PLAN":
        due = _parse_iso(record.get("auto_plan_at"))
        if due is None or _now_dt() < due:
            return False
        _auto_plan(store, record)
        changed = True

    if record.get("checkpoint") and record.get("status") in (
        "WAITING_PARENT", "WAITING_FINAL"
    ):
        if changed:
            with store.transaction() as cur:
                _save(cur, record)
        return changed

    for node in record.get("nodes") or []:
        if node.get("current_dispatch_id") and node.get("status") in (
            "QUEUED", "RUNNING", "PENDING"
        ):
            if _settle_node(store, record, node):
                changed = True
    if record.get("checkpoint"):
        with store.transaction() as cur:
            _save(cur, record)
        return True

    dep_changed, blocked = _propagate_failed_deps(record)
    if blocked:
        with store.transaction() as cur:
            _save(cur, record)
        return True
    if dep_changed:
        changed = True

    if _ensure_integrator(record):
        changed = True

    ready = _ready_nodes(record)
    if ready:
        with store.transaction() as cur:
            for node in ready:
                dispatch_id = _create_node_dispatch(cur, store, record, node)
                if dispatch_id:
                    node["attempts"] = int(node.get("attempts") or 0) + 1
                    node["dispatch_ids"] = list(
                        node.get("dispatch_ids") or []
                    ) + [dispatch_id]
                    node["current_dispatch_id"] = dispatch_id
                    node["status"] = "QUEUED"
                    node["updated_at"] = now_iso()
                    changed = True
                else:
                    node["repair_reason"] = (
                        "dispatch gate refused creation; waiting"
                    )
            record["status"] = "RUNNING"
            _save(cur, record)
            engine.record_event(cur, "parent_orch_dispatch", {
                "case_id": case_id, "nodes": [n["id"] for n in ready],
            })
        return True

    nodes = record.get("nodes") or []
    required = [n for n in nodes if n.get("required")]
    active = [
        n for n in nodes if n.get("status") in ("PENDING", "QUEUED", "RUNNING")
    ]
    if (
        required
        and all(n.get("status") in NODE_DONE for n in required)
        and not active
    ):
        verification = verify_files(record.get("final_required_files"))
        record["final_verification"] = verification
        if record.get("auto_close") and verification["ok"]:
            record["status"] = "DONE"
            record["checkpoint"] = None
            with store.transaction() as cur:
                cur.execute(
                    "UPDATE cases SET status='DONE',phase='CLOSED',"
                    "updated_at=? WHERE id=?",
                    (now_iso(), case_id),
                )
                _save(cur, record)
                engine.record_event(cur, "parent_orch_done", {
                    "case_id": case_id, "auto_close": True,
                })
            return True
        record["status"] = "WAITING_FINAL"
        record["checkpoint"] = {
            "kind": (
                "FINAL_REVIEW" if verification["ok"] else "FINAL_FILES_MISSING"
            ),
            "reason": (
                "最終成果物の親判定待ち"
                if verification["ok"]
                else "最終必須ファイルが不足: %s"
                % ", ".join(verification["missing"])
            ),
            "created_at": now_iso(),
        }
        changed = True

    if changed:
        with store.transaction() as cur:
            _save(cur, record)
    return changed


# ------------------------------------------------------------------ overview

def overview(store, limit=50):
    raw_records = list_records(store, limit)
    case_map = _batch_fetch_cases(
        store, [r["case_id"] for r in raw_records]
    )
    all_dispatch_ids = [
        n.get("current_dispatch_id")
        for r in raw_records
        for n in (r.get("nodes") or [])
    ]
    dispatch_map = _batch_fetch_dispatches(store, all_dispatch_ids)
    records = [
        _hydrate_public_record(r, case_map.get(r["case_id"]), dispatch_map)
        for r in raw_records
    ]
    checkpoints = [r for r in records if r.get("checkpoint")]
    return {
        "schema": SCHEMA,
        "parent": "operator",
        "assignable_seats": assignable_seats(),
        "counts": {
            "cases": len(records),
            "open": sum(
                1 for r in records if r.get("case_status") == "OPEN"
            ),
            "checkpoints": len(checkpoints),
            "running_nodes": sum(
                1 for r in records for n in (r.get("nodes") or [])
                if n.get("status") in ("QUEUED", "RUNNING")
            ),
        },
        "cases": records,
    }


def _load_json_arg(value):
    if not value:
        return {}
    if value == "-":
        return json.load(sys.stdin)
    if os.path.isfile(value):
        with open(value, encoding="utf-8") as fh:
            return json.load(fh)
    return json.loads(value)


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Muse-parent orchestrator for Console seats"
    )
    parser.add_argument("--db", default=settings.DB_PATH)
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("create")
    p.add_argument("json", help="JSON object, file path, or - for stdin")
    p.add_argument("--origin", default="operator")
    p = sub.add_parser("list")
    p.add_argument("--limit", type=int, default=50)
    p = sub.add_parser("status")
    p.add_argument("case_id")
    p = sub.add_parser("plan")
    p.add_argument("case_id")
    p.add_argument("json")
    p = sub.add_parser("action")
    p.add_argument("case_id")
    p.add_argument("json")
    args = parser.parse_args(argv)
    store = Store(args.db)
    try:
        if args.command == "create":
            out = create_case(
                store, _load_json_arg(args.json), origin=args.origin
            )
        elif args.command == "list":
            out = overview(store, args.limit)
        elif args.command == "status":
            record = load_record(store, args.case_id)
            if record is None:
                raise KeyError(args.case_id)
            out = public_record(store, record)
        elif args.command == "plan":
            out = submit_plan(store, args.case_id, _load_json_arg(args.json))
        else:
            out = apply_action(store, args.case_id, _load_json_arg(args.json))
    except (ValueError, KeyError) as exc:
        print(json.dumps({"error": str(exc)}, ensure_ascii=False))
        return 2
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

