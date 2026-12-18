# SPDX-License-Identifier: Apache-2.0
"""Completion checks and scope audit for plan v2 (design section 5).

check_outputs is the stage-2 form of the commit judgement: the
registry decides (the seat's own "outputs" claim is only cross-checked
and a mismatch is recorded, never trusted). scan_scope classifies
everything a node's dispatch family touched beyond its declared
outputs and _scratch, attributing by path ownership first (design
5.3) so a concurrent sibling's files are not charged to the wrong
node. Everything is recorded to audit_events; enforcement is staged
(GOUGI_AUDIT_ENFORCE=off records only; =high routes high-severity
nodes through the same repair path as output_missing).
"""
import json
import os
import uuid
from typing import NamedTuple

from . import dataflow
from .store import now_iso

MAX_OUTPUT_BYTES = 100 * 1024 * 1024

KIND_EXTS = {
    "doc": {".md", ".txt"},
    "text": {".md", ".txt"},
    "midi": {".mid", ".midi"},
    "audio": {".mp3", ".wav", ".flac", ".ogg", ".m4a"},
    "image": {".png", ".jpg", ".jpeg", ".webp", ".gif"},
    "video": {".mp4", ".webm", ".mov"},
}
TEXT_KINDS = {"doc", "text"}


class OutputResult(NamedTuple):
    ok: bool
    commits: list              # dataflow.Commit
    missing: list              # [{"artifact": id, "why": reason}]


def enforce_mode():
    return os.environ.get("GOUGI_AUDIT_ENFORCE", "off").strip().lower()


def record(cur, case_id, plan_rev, node_id, dispatch_id, attempt, kind,
           severity, path=None, sha256=None, registry_id=None,
           detail=None):
    """Append one audit event, de-duplicated on the natural key so a
    re-run of the same judgement never doubles the record."""
    existing = cur.execute(
        "SELECT 1 FROM audit_events WHERE case_id=? AND node_id IS ? "
        "AND dispatch_id IS ? AND kind=? AND path IS ? AND "
        "registry_id IS ?",
        (case_id, node_id, dispatch_id, kind, path, registry_id)
    ).fetchone()
    if existing:
        return False
    cur.execute(
        "INSERT INTO audit_events (id, case_id, plan_rev, node_id, "
        "dispatch_id, attempt, kind, severity, path, sha256, "
        "registry_id, detail, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (uuid.uuid4().hex, case_id, plan_rev, node_id, dispatch_id,
         attempt, kind, severity, path, sha256, registry_id,
         json.dumps(detail or {}, ensure_ascii=False), now_iso()))
    return True


def _format_problem(artifact, commit_row):
    """Extension / size / UTF-8 checks for one committed artifact.
    Returns a short problem string or None. Quality is not judged."""
    kind = (artifact.get("kind") or "").lower()
    exts = KIND_EXTS.get(kind)
    if exts is not None:
        ext = os.path.splitext(artifact["path"])[1].lower()
        if ext not in exts:
            return "format:ext %s not in %s for kind %s" % (
                ext, "/".join(sorted(exts)), kind)
    stored = commit_row.stored_path
    if stored and os.path.isfile(stored):
        try:
            size = os.path.getsize(stored)
        except OSError:
            size = None
        if size is not None and size > MAX_OUTPUT_BYTES:
            return "format:oversize %d bytes" % size
        if kind in TEXT_KINDS:
            try:
                with open(stored, "rb") as handle:
                    handle.read().decode("utf-8")
            except (OSError, UnicodeDecodeError):
                return "format:not utf-8 text"
    return None


def _claimed_outputs(cur, dispatch_id):
    """The seat's own {"outputs": {...}} claim from its result text,
    or None. Reference information only (design 5.1)."""
    row = cur.execute(
        "SELECT result FROM dispatches WHERE id=?",
        (dispatch_id,)).fetchone()
    if not row or not row[0]:
        return None
    try:
        payload = json.loads(row[0])
        text = payload.get("text") or ""
    except (TypeError, ValueError):
        text = row[0]
    start = text.find("{")
    while start >= 0:
        depth = 0
        for idx in range(start, len(text)):
            if text[idx] == "{":
                depth += 1
            elif text[idx] == "}":
                depth -= 1
                if depth == 0:
                    try:
                        obj = json.loads(text[start:idx + 1])
                    except ValueError:
                        obj = None
                    if isinstance(obj, dict) and isinstance(
                            obj.get("outputs"), dict):
                        return obj["outputs"]
                    break
        start = text.find("{", start + 1)
    return None


def check_outputs(cur, case_id, plan, ev, rows):
    """Judge every declared output of an ended node (design 5.1)."""
    rev = dataflow._plan_rev(plan)
    artifacts = {a["id"]: a for a in plan["artifacts"]}
    commits, missing = [], []
    for artifact_id in ev["node"]["outputs"]:
        artifact = artifacts[artifact_id]
        result = dataflow.judge_commit(
            artifact, ev["owner_ids"], ev["ended_at"], rows,
            dispatch_started_at=ev.get("started_at"))
        if isinstance(result, dataflow.Missing):
            missing.append({"artifact": artifact_id,
                            "why": result.reason})
            continue
        problem = _format_problem(artifact, result)
        if problem:
            missing.append({"artifact": artifact_id, "why": problem})
            continue
        commits.append(result)
    claimed = _claimed_outputs(cur, ev["dispatch_id"])
    if claimed:
        for artifact_id, claimed_path in claimed.items():
            artifact = artifacts.get(artifact_id)
            if artifact is None or dataflow.canonical_key(
                    claimed_path) != dataflow.canonical_key(
                        artifact["path"]):
                record(cur, case_id, rev, ev["node_id"],
                       ev["dispatch_id"], ev["attempt"],
                       "claim_mismatch", "low",
                       path=str(claimed_path),
                       detail={"artifact": artifact_id,
                               "declared": (artifact or {}).get("path")})
    return OutputResult(ok=not missing, commits=commits, missing=missing)


def _overlaps(a_start, a_end, b_start, b_end):
    return a_start <= b_end and b_start <= a_end


def scan_scope(cur, case_id, plan, ev, rows):
    """Classify this node's undeclared touches (design 5.2/5.3).

    Returns the list of audit event dicts recorded. Rows are the
    case's registry rows; a row is in scope when the node's dispatch
    family observed it OR its path belongs to this node.
    """
    rev = dataflow._plan_rev(plan)
    node = ev["node"]
    slug = (plan.get("case") or {}).get("slug") or ""
    case_prefix = "work/%s/" % slug if slug else None
    own_prefix = "work/%s/%s/" % (slug, ev["node_id"]) if slug else None
    declared = {dataflow.canonical_key(a["path"])
                for a in plan["artifacts"]
                if a["id"] in node["outputs"]}
    declared_owner = {}
    for artifact in plan["artifacts"]:
        declared_owner[dataflow.canonical_key(artifact["path"])] = \
            artifact["owner"]
    snapshot_sha = {}
    for entry in ev.get("input_snapshot") or []:
        artifact = next((a for a in plan["artifacts"]
                         if a["id"] == entry.get("artifact")), None)
        if artifact is not None:
            snapshot_sha[dataflow.canonical_key(artifact["path"])] = \
                entry.get("sha256")
    windows = cur.execute(
        "SELECT id, created_at, updated_at FROM dispatches "
        "WHERE id != ?", (ev["dispatch_id"],)).fetchall()
    other_windows = [(r[0], r[1], r[2]) for r in windows]
    recorded = []
    for row in rows:
        rel = dataflow._rel_path(row)
        if rel is None:
            continue
        key = dataflow.canonical_key(rel)
        if key in declared:
            continue
        if own_prefix and key.startswith(own_prefix + "_scratch/"):
            continue
        owner_pair = dataflow.path_owner(plan, rel)
        owner = owner_pair[0] if owner_pair else None
        if row["dispatch_id"] not in ev["owner_ids"] and \
                owner != ev["node_id"]:
            continue
        kind = severity = None
        if key in snapshot_sha:
            # An input artifact is always another node's output too;
            # the input reading wins (design 5.2 lists it separately).
            if row["sha256"] == snapshot_sha[key]:
                continue  # the input itself, unchanged
            kind, severity = "input_modified", "high"
        elif key in declared_owner and \
                declared_owner[key] != ev["node_id"]:
            kind, severity = "foreign_output", "high"
        elif case_prefix and key.startswith(case_prefix):
            kind, severity = "undeclared", "medium"
        else:
            kind, severity = "outside_case", "medium"
        if kind in ("undeclared", "outside_case"):
            created = row["created_at"]
            for other_id, o_start, o_end in other_windows:
                if other_id in ev["owner_ids"]:
                    continue
                if o_start <= created <= o_end and _overlaps(
                        ev.get("started_at") or ev["ended_at"],
                        ev["ended_at"], o_start, o_end):
                    kind, severity = "ambiguous", "info"
                    break
        if record(cur, case_id, rev, ev["node_id"], row["dispatch_id"],
                  ev["attempt"], kind, severity, path=rel,
                  sha256=row["sha256"], registry_id=row["id"],
                  detail={"observed_by": row["dispatch_id"],
                          "path_owner": owner}):
            recorded.append({"kind": kind, "severity": severity,
                             "path": rel, "registry_id": row["id"]})
    return recorded


def high_violations(cur, case_id, node_id, dispatch_id):
    rows = cur.execute(
        "SELECT kind, path FROM audit_events WHERE case_id=? AND "
        "node_id=? AND dispatch_id=? AND severity='high' ORDER BY "
        "created_at",
        (case_id, node_id, dispatch_id)).fetchall()
    return [{"kind": r[0], "path": r[1]} for r in rows]


def check_stale_inputs(cur, case_id, plan, owner_node_id, commits,
                       node_attempt):
    """Record downstream nodes that consumed an older attempt of an
    artifact this node just re-committed (design 5.5). No re-run is
    triggered; the record is for the operator / integrator."""
    rev = dataflow._plan_rev(plan)
    new_attempts = {c.artifact_id: node_attempt for c in commits}
    if not new_attempts:
        return []
    recorded = []
    rows = cur.execute(
        "SELECT node_id, status, input_snapshot, dispatch_id, attempt "
        "FROM plan_nodes WHERE case_id=? AND plan_rev=?",
        (case_id, rev)).fetchall()
    for node_id, status, snapshot_json, dispatch_id, attempt in rows:
        if node_id == owner_node_id or status not in ("RUNNING", "DONE"):
            continue
        try:
            snapshot = json.loads(snapshot_json or "[]")
        except ValueError:
            continue
        for entry in snapshot:
            artifact_id = entry.get("artifact")
            if artifact_id in new_attempts and \
                    entry.get("attempt") != new_attempts[artifact_id]:
                if record(cur, case_id, rev, node_id, dispatch_id,
                          attempt, "stale_input", "medium",
                          detail={"artifact": artifact_id,
                                  "snapshot_attempt": entry.get("attempt"),
                                  "new_attempt":
                                      new_attempts[artifact_id],
                                  "recommitted_by": owner_node_id}):
                    recorded.append(node_id)
    return recorded
