# SPDX-License-Identifier: Apache-2.0
"""Post-hoc case invariants (design stage 3): check_case replays
one case's ledger -- plan, plan_nodes, artifact_commits,
dispatches, registry, audit_events, events -- and reports every
breach of I1..I9. It is a verifier, not a gate: it never mutates
execution state (the caller records the result into audit_events).

Cases without a v2 plan (a production incident ran on v1)
are checked in a degraded mode built from dispatches + registry
alone: cross-seat path overwrites (I1), score-lineage splits
(undeclared), and work dispatches that ended with no registered
output (I6). The degraded checks exist so the incident fixture
pins the failure shapes the v2 machinery was built to prevent.
"""

import json
from dataclasses import dataclass

from . import dataflow


@dataclass
class Violation:
    code: str
    node_id: str = None
    path: str = None
    detail: str = ""


def _json_or_default(value, default):
    try:
        return json.loads(value)
    except (TypeError, ValueError):
        return default


# Dispatch ordinals the pipeline itself uses (orchestrate.py /
# dataflow.py / decisions.py). Anything else hanging off the case
# post is unexplained (I7).
# 800+ is the case-summary dispatch (orchestrate
# _SUMMARY_ORDINAL_BASE); it was missing here, so every summarized
# case reported a false I7 (measured 2026-12-11).
_KNOWN_ORDINAL_RANGES = ((0, 0), (10, 88), (89, 93), (100, 355),
                         (800, 899), (900, 1 << 30))


def _ordinal_known(ordinal):
    return any(lo <= ordinal <= hi for (lo, hi) in _KNOWN_ORDINAL_RANGES)


def _load_plan(cur, case_id):
    row = cur.execute(
        "SELECT value FROM idempotency WHERE key=?",
        ("plan:%s" % case_id,)).fetchone()
    if not row:
        return None
    return _json_or_default(row[0], None)


def _load_dispatches(cur, case_id):
    out = []
    for (did, source, status, created, ref) in cur.execute(
            "SELECT id, source_turn_id, status, created_at, input_ref "
            "FROM dispatches WHERE case_id=? ORDER BY created_at, id",
            (case_id,)):
        snap = _json_or_default(ref or "{}", {})
        out.append({
            "id": did, "source": source, "status": status,
            "created_at": created, "resident": snap.get("resident"),
            "instruction": snap.get("instruction") or "",
            "node_id": snap.get("node_id"),
            "attempt": snap.get("attempt"),
        })
    return out


def _load_registry(cur, case_id):
    rows = []
    for r in cur.execute(
            "SELECT r.id, r.name, r.sha256, r.kind, r.seat, "
            "r.dispatch_id, r.provenance, r.size_bytes, r.stored_path, "
            "r.created_at FROM registry r JOIN dispatches d "
            "ON r.dispatch_id = d.id WHERE d.case_id=?",
            (case_id,)):
        rows.append({
            "id": r[0], "name": r[1], "sha256": r[2], "kind": r[3],
            "seat": r[4], "dispatch_id": r[5], "provenance": r[6],
            "size_bytes": r[7], "stored_path": r[8],
            "created_at": r[9]})
    return rows


def _load_events(cur, case_id):
    out = []
    for (ts, kind, payload) in cur.execute(
            "SELECT ts, kind, payload FROM events ORDER BY ts"):
        data = _json_or_default(payload or "{}", None)
        if isinstance(data, dict) and data.get("case_id") == case_id:
            out.append({"ts": ts, "kind": kind, "payload": data})
    return out


def _dispatch_ordinals(cur):
    out = {}
    for (key, value) in cur.execute(
            "SELECT key, value FROM idempotency "
            "WHERE key LIKE 'dispatch:%'"):
        try:
            source, ordinal = _json_or_default(
                key[len("dispatch:"):], None)
            out[value] = int(ordinal)
        except (TypeError, ValueError):
            continue
    return out


def _root_post_id(cur, case_id, dispatches):
    row = cur.execute(
        "SELECT value FROM idempotency WHERE key=?",
        ("orch:%s" % case_id,)).fetchone()
    if row:
        post_id = (_json_or_default(row[0], {}) or {}).get("post_id")
        if post_id:
            return post_id
    ids = {d["id"] for d in dispatches}
    counts = {}
    for d in dispatches:
        if d["source"] not in ids:
            counts[d["source"]] = counts.get(d["source"], 0) + 1
    if counts:
        return max(counts.items(), key=lambda kv: kv[1])[0]
    return None


def _check_degraded(cur, case_id, dispatches, registry):
    """v1-era cases: no plan_nodes / commits exist, so verify the
    shapes the incident actually showed, from registry evidence."""
    violations = []
    by_path = {}
    for row in registry:
        rel = dataflow._rel_path(row)
        key = dataflow.canonical_key(rel)
        by_path.setdefault(key, []).append((rel, row))
    for key in sorted(by_path):
        entries = by_path[key]
        seats = sorted({r["seat"] for (_rel, r) in entries})
        if len(seats) >= 2:
            violations.append(Violation(
                "I1", None, entries[0][0],
                "same path written by %d seats: %s"
                % (len(seats), ", ".join(seats))))
    # Work dispatches that succeeded with nothing registered:
    # the first case-post dispatch per seat is that seat's work
    # turn (later same-seat root dispatches are pipeline turns,
    # and other-source dispatches are consultation children).
    root = _root_post_id(cur, case_id, dispatches)
    seen_seats = set()
    files_by_dispatch = {}
    for row in registry:
        files_by_dispatch[row["dispatch_id"]] = \
            files_by_dispatch.get(row["dispatch_id"], 0) + 1
    for d in dispatches:
        if d["source"] != root or d["resident"] in seen_seats:
            continue
        seen_seats.add(d["resident"])
        if (d["status"] == "SUCCEEDED"
                and not files_by_dispatch.get(d["id"])):
            violations.append(Violation(
                "I6", d["resident"], None,
                "work dispatch %s ended SUCCEEDED with no "
                "registered output" % d["id"]))
    return violations


def check_case(cur, case_id):
    """All invariant violations for one case, deterministically
    ordered. Pure: reads only."""
    plan = _load_plan(cur, case_id)
    dispatches = _load_dispatches(cur, case_id)
    registry = _load_registry(cur, case_id)
    if not plan or not plan.get("nodes"):
        return _check_degraded(cur, case_id, dispatches, registry)

    rev = plan.get("plan_rev") or 1
    violations = []
    states = dataflow.load_states(cur, case_id, rev)
    commits = cur.execute(
        "SELECT artifact_id, attempt, sha256, path, committed_at, "
        "superseded FROM artifact_commits WHERE case_id=? "
        "AND plan_rev=?", (case_id, rev)).fetchall()
    commit_rows = [{
        "artifact_id": c[0], "attempt": c[1], "sha256": c[2],
        "path": c[3], "committed_at": c[4], "superseded": c[5]}
        for c in commits]
    live = {c["artifact_id"]: c for c in commit_rows
            if not c["superseded"]}
    artifacts = {a["id"]: a for a in plan.get("artifacts") or []}
    nodes = {n["id"]: n for n in plan["nodes"]}
    by_id = {d["id"]: d for d in dispatches}

    # I1: one writer node per canonical path -- recorded foreign
    # outputs, plus live commits of one path by two owner nodes.
    for (node_id, path) in cur.execute(
            "SELECT node_id, path FROM audit_events WHERE case_id=? "
            "AND kind='foreign_output'", (case_id,)):
        violations.append(Violation(
            "I1", node_id, path, "foreign_output recorded by audit"))
    owners_by_path = {}
    for c in live.values():
        art = artifacts.get(c["artifact_id"]) or {}
        owner = art.get("owner")
        if owner:
            owners_by_path.setdefault(
                dataflow.canonical_key(c["path"]), set()).add(owner)
    for key in sorted(owners_by_path):
        if len(owners_by_path[key]) >= 2:
            violations.append(Violation(
                "I1", None, key,
                "path committed by nodes: %s"
                % ", ".join(sorted(owners_by_path[key]))))

    # I2/I3: per-node input snapshots against commits + timing.
    commit_shas = {c["sha256"] for c in commit_rows if c["sha256"]}
    for node in plan["nodes"]:
        state = states.get(node["id"]) or {}
        raw = state.get("input_snapshot")
        snapshot = []
        if raw:
            snapshot = _json_or_default(raw, []) or []
        dispatch = by_id.get(state.get("dispatch_id") or "")
        for entry in snapshot:
            sha = entry.get("sha256")
            if sha and sha not in commit_shas:
                violations.append(Violation(
                    "I3", node["id"], entry.get("path"),
                    "consumed input sha %s... not in artifact_commits"
                    % sha[:12]))
            if (entry.get("mode") == "blocking" and dispatch
                    and entry.get("committed_at")
                    and dispatch["created_at"] < entry["committed_at"]):
                violations.append(Violation(
                    "I2", node["id"], entry.get("path"),
                    "dispatch created at %s before blocking input "
                    "committed at %s" % (dispatch["created_at"],
                                         entry["committed_at"])))

    # I4: the integrator started only after the final artifacts
    # it BLOCKING-depends on were committed. (Optional finals may
    # legitimately land later -- the input snapshot simply omits
    # them -- so the design's "all finals" wording is narrowed to
    # the integrator's blocking inputs, the ones its release
    # actually waited for.)
    integrator = next(
        (n for n in plan["nodes"] if n.get("role") == "integrator"),
        None)
    if integrator is not None:
        state = states.get(integrator["id"]) or {}
        dispatch = by_id.get(state.get("dispatch_id") or "")
        blocking_finals = [
            e.get("artifact") for e in integrator.get("inputs") or []
            if e.get("mode") == "blocking"
            and (artifacts.get(e.get("artifact")) or {}).get("final")]
        final_times = [live[a]["committed_at"] for a in blocking_finals
                       if a in live]
        if dispatch and final_times:
            latest = max(final_times)
            if dispatch["created_at"] < latest:
                violations.append(Violation(
                    "I4", integrator["id"], None,
                    "integrator dispatch created at %s before "
                    "blocking final commit at %s"
                    % (dispatch["created_at"], latest)))

    # I5: one brief sha across every NODE dispatch. (Pipeline
    # dispatches -- delivery/finalize -- receive the identity
    # header from the worker at send time, so their stored
    # instruction legitimately lacks the marker; node dispatches
    # are rendered by dataflow.render_instruction, which always
    # embeds it. The check is narrowed to what the ledger proves.)
    brief_sha = ((plan.get("case") or {}).get("brief_sha256")
                 or (plan.get("identity") or {}).get("brief_sha256"))
    if brief_sha:
        # render_instruction embeds the abbreviated form
        # (dataflow._short_sha), not the raw prefix.
        marker = "sha256:" + dataflow._short_sha(brief_sha)
        for d in dispatches:
            if d["node_id"] is None:
                continue
            if marker not in d["instruction"]:
                violations.append(Violation(
                    "I5", d["node_id"], None,
                    "dispatch %s instruction lacks brief marker %s"
                    % (d["id"], marker)))

    # I6: DONE nodes hold a live commit for every declared output.
    for node in plan["nodes"]:
        state = states.get(node["id"]) or {}
        if state.get("status") != "DONE":
            continue
        for aid in node.get("outputs") or []:
            if aid not in live:
                violations.append(Violation(
                    "I6", node["id"],
                    (artifacts.get(aid) or {}).get("path"),
                    "DONE node has no live commit for output %s"
                    % aid))

    # I7: every dispatch is a plan node, a pipeline ordinal, a
    # decision retry, or a descendant of an explained dispatch.
    ordinals = _dispatch_ordinals(cur)
    node_dispatch_ids = {s.get("dispatch_id") for s in states.values()
                         if s.get("dispatch_id")}
    explained = set()
    for d in dispatches:
        ordinal = ordinals.get(d["id"])
        if ((ordinal is not None and _ordinal_known(ordinal))
                or d["id"] in node_dispatch_ids):
            explained.add(d["id"])
    changed = True
    while changed:
        changed = False
        for d in dispatches:
            if d["id"] not in explained and d["source"] in explained:
                explained.add(d["id"])
                changed = True
    for d in dispatches:
        if d["id"] not in explained:
            violations.append(Violation(
                "I7", d["node_id"], None,
                "dispatch %s (resident %s, source %s) is neither a "
                "plan node, a pipeline dispatch, nor a descendant"
                % (d["id"], d["resident"], d["source"])))

    # I8 (best-effort from the recorded state): a node that is
    # BLOCKED now must not have a newer dispatch than the one the
    # ledger records, unless a human resumed it in between.
    events = _load_events(cur, case_id)
    resumed = {}
    for e in events:
        if e["kind"] == "node_resumed":
            resumed.setdefault(e["payload"].get("node_id"),
                               []).append(e["ts"])
    for node in plan["nodes"]:
        state = states.get(node["id"]) or {}
        if state.get("status") != "BLOCKED":
            continue
        blocked_at = state.get("updated_at") or ""
        for d in dispatches:
            if d["node_id"] != node["id"]:
                continue
            if d["id"] == state.get("dispatch_id"):
                continue
            if d["created_at"] > blocked_at and not any(
                    blocked_at < ts <= d["created_at"]
                    for ts in resumed.get(node["id"], [])):
                violations.append(Violation(
                    "I8", node["id"], None,
                    "dispatch %s created at %s after the node "
                    "blocked at %s with no node_resumed event"
                    % (d["id"], d["created_at"], blocked_at)))

    # I9: the plan_nodes cache matches a fresh rederivation.
    derived = dataflow.rederive(cur, case_id, plan)
    for node in plan["nodes"]:
        cached = (states.get(node["id"]) or {}).get("status")
        if cached is not None and derived.get(node["id"]) != cached:
            violations.append(Violation(
                "I9", node["id"], None,
                "plan_nodes status %s != rederived %s"
                % (cached, derived.get(node["id"]))))

    violations.sort(key=lambda v: (v.code, v.node_id or "",
                                   v.path or "", v.detail))
    return violations


def record_violations(cur, case_id, plan_rev, violations):
    """Persist a check_case result into audit_events (kind
    'invariant', natural-key deduped by audit.record). Returns
    how many rows were newly recorded."""
    from . import audit
    recorded = 0
    for v in violations:
        if audit.record(
                cur, case_id, plan_rev, v.node_id, None, None,
                "invariant",
                "high" if v.code in ("I1", "I6") else "medium",
                path=v.path,
                detail="%s: %s" % (v.code, v.detail)):
            recorded += 1
    return recorded
