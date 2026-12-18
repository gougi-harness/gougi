# SPDX-License-Identifier: Apache-2.0
"""Plan v2 validator (orchestration v2, stage 1).

Pure functions only: validate_fill checks the planner's raw output
(the template choice plus slot fills) and validate_plan_v2 checks
the deterministically expanded plan. Errors are PlanError values in
a deterministic (code, path) order, with Japanese messages written
to be shown to the planner verbatim in a repair round. Fill-level
errors are the LLM's to fix (repairable); plan-level errors mostly
indict the template or the expansion, so they are not.
"""
from collections import deque
import re
import unicodedata
from dataclasses import dataclass


@dataclass(frozen=True)
class PlanError:
    code: str
    path: str
    message: str
    hint: str = ""
    repairable: bool = True


@dataclass(frozen=True)
class Limits:
    max_nodes: int = 16
    max_artifacts: int = 32
    max_depth: int = 8
    max_nodes_per_seat: int = 4
    max_note_chars: int = 200
    max_announce_chars: int = 200


DEFAULT_LIMITS = Limits()

KIND_EXT = {
    "midi": {".mid", ".midi"},
    "doc": {".md", ".txt"},
    "deliverable": {".md", ".txt", ".html", ".pdf", ".zip"},
    "audio": {".mp3", ".wav"},
    "image": {".png", ".jpg", ".jpeg"},
}

_PUNCT = re.compile(
    r"[\s、。・,.:：;；!！?？「」『』（）()\[\]【】\"'“”‘’\-ー~〜…·/\\|]+")
_CONTROL = re.compile(r"[\x00-\x1f\x7f]")


def _sorted(errors):
    return sorted(errors, key=lambda e: (e.code, e.path))


def _normalize_quote(text):
    return _PUNCT.sub("", unicodedata.normalize("NFC", text or ""))


# ---------------------------------------------------------------- fill level

def validate_fill(fill, catalog, seats, instruction, limits=DEFAULT_LIMITS):
    """Validate the planner's fill against the template catalog."""
    if not isinstance(fill, dict):
        return [PlanError("E_JSON", "$",
                          "JSONオブジェクトとして読めませんでした")]
    errors = []
    seat_set = {str(s).lower() for s in (seats or [])}
    template_id = fill.get("template")
    template = (catalog or {}).get(template_id)
    if template is None:
        errors.append(PlanError(
            "E_TEMPLATE_UNKNOWN", "template",
            "テンプレート \"%s\" は目録にありません" % template_id,
            hint="候補: " + ", ".join(sorted((catalog or {}).keys()))))
        return _sorted(errors)
    slots = template.get("slots") or {}
    fills = fill.get("fill")
    if not isinstance(fills, dict):
        fills = {}
    for name in fills:
        if name not in slots:
            errors.append(PlanError(
                "E_SLOT_UNKNOWN", "fill.%s" % name,
                "\"%s\" はテンプレート %s のスロットにありません"
                % (name, template_id)))
    seat_counts = {}
    for name, slot in slots.items():
        entry = fills.get(name)
        if not isinstance(entry, dict):
            entry = None
        if not slot.get("optional"):
            if entry is None or not str(entry.get("seat") or "").strip():
                errors.append(PlanError(
                    "E_SLOT_MISSING", "fill.%s" % name,
                    "必須スロット \"%s\" の担当席が指定されていません"
                    % name))
            if entry is not None and entry.get("include") is False:
                errors.append(PlanError(
                    "E_INCLUDE_REQUIRED", "fill.%s.include" % name,
                    "必須スロット \"%s\" は include:false にできません"
                    % name))
        if slot.get("optional"):
            # An optional slot needs an explicit decision: absent or
            # seat-less entries would expand into seat-less nodes.
            if entry is None:
                errors.append(PlanError(
                    "E_SLOT_MISSING", "fill.%s" % name,
                    "任意スロット \"%s\" の扱い（include と担当席）が"
                    "指定されていません" % name))
            elif (entry.get("include") is not False
                    and not str(entry.get("seat") or "").strip()):
                errors.append(PlanError(
                    "E_SLOT_MISSING", "fill.%s" % name,
                    "任意スロット \"%s\" を含める場合は担当席が必要です"
                    % name))
        if entry is None:
            continue
        seat = str(entry.get("seat") or "").strip().lower()
        if seat:
            if seat not in seat_set:
                errors.append(PlanError(
                    "E_SEAT_UNKNOWN", "fill.%s.seat" % name,
                    "\"%s\" は存在しない席です" % seat,
                    hint="候補: " + ", ".join(sorted(seat_set))))
            elif slot.get("role") != "integrator":
                seat_counts[seat] = seat_counts.get(seat, 0) + 1
        note = entry.get("note")
        if isinstance(note, str) and len(note) > limits.max_note_chars:
            errors.append(PlanError(
                "E_NOTE_TOO_LONG", "fill.%s.note" % name,
                "補足が %d 字を超えています" % limits.max_note_chars))
    for seat, count in sorted(seat_counts.items()):
        if count > limits.max_nodes_per_seat:
            errors.append(PlanError(
                "E_SEAT_OVERLOAD", "fill",
                "席 \"%s\" の担当が %d 件で上限 %d を超えています"
                % (seat, count, limits.max_nodes_per_seat)))
    brief = fill.get("brief")
    if not isinstance(brief, dict):
        brief = {}
    for field in template.get("brief_fields") or []:
        value = brief.get(field)
        # A list field (constraints) may legitimately be empty: the
        # planner must not invent conditions the human never stated.
        # Missing entirely, or a blank string, is the error.
        if value is None or (isinstance(value, str) and not value.strip()):
            errors.append(PlanError(
                "E_BRIEF_FIELD", "brief.%s" % field,
                "brief の \"%s\" が空です" % field))
    quote = brief.get("source_quote")
    if isinstance(quote, str) and quote.strip():
        if _normalize_quote(quote) not in _normalize_quote(instruction):
            errors.append(PlanError(
                "E_QUOTE_MISMATCH", "brief.source_quote",
                "依頼文に含まれない文です。依頼文から逐語で"
                "抜き出してください"))
    announce = fill.get("announce")
    if not isinstance(announce, str) or not announce.strip():
        errors.append(PlanError("E_ANNOUNCE", "announce",
                                "announce が空です"))
    elif len(announce) > limits.max_announce_chars:
        errors.append(PlanError(
            "E_ANNOUNCE", "announce",
            "announce が %d 字を超えています" % limits.max_announce_chars))
    return _sorted(errors)


# ---------------------------------------------------------- plan v2 level

def _plan_error(code, path, message, hint=""):
    return PlanError(code, path, message, hint=hint, repairable=False)


def _collision_key(path):
    text = unicodedata.normalize("NFC", path or "").lower()
    return text.replace("\\", "/")


def _build_dependency_graph(nodes, artifact_by_id):
    downstream = {n.get("id"): set() for n in nodes}
    indegree = {n.get("id"): 0 for n in nodes}
    for node in nodes:
        for ref in node.get("inputs") or []:
            target = artifact_by_id.get(ref.get("artifact"))
            if target is None or target.get("owner") == node.get("id"):
                continue
            upstream = target.get("owner")
            if upstream in downstream and node.get("id") not in \
                    downstream[upstream]:
                downstream[upstream].add(node.get("id"))
                indegree[node.get("id")] = indegree.get(node.get("id"), 0) + 1
    return downstream, indegree


def _dependency_depth(downstream, indegree):
    depth = {nid: 0 for nid in indegree}
    queue = deque(nid for nid, degree in indegree.items() if degree == 0)
    visited_count = 0
    remaining_indegree = dict(indegree)
    while queue:
        current = queue.popleft()
        visited_count += 1
        for nxt in downstream.get(current, ()):
            depth[nxt] = max(depth[nxt], depth[current] + 1)
            remaining_indegree[nxt] -= 1
            if remaining_indegree[nxt] == 0:
                queue.append(nxt)
    return depth, visited_count, remaining_indegree


def _upstream_nodes(downstream, target_id):
    reverse = {node_id: set() for node_id in downstream}
    for source, targets in downstream.items():
        for target in targets:
            reverse[target].add(source)
    upstream_nodes = set()
    frontier = [target_id]
    while frontier:
        current = frontier.pop()
        for source in reverse.get(current, ()):
            if source not in upstream_nodes:
                upstream_nodes.add(source)
                frontier.append(source)
    return upstream_nodes


def validate_plan_v2(plan, seats, limits=DEFAULT_LIMITS, identity=None):
    """Validate an expanded plan v2 (template/expansion defects)."""
    if not isinstance(plan, dict):
        return [_plan_error("E_SCHEMA", "$", "計画がオブジェクトではありません")]
    errors = []
    if plan.get("schema") != "plan/v2":
        errors.append(_plan_error("E_SCHEMA", "schema",
                                  "schema が plan/v2 ではありません"))
    nodes = plan.get("nodes") or []
    artifacts = plan.get("artifacts") or []
    node_ids = [n.get("id") for n in nodes]
    artifact_ids = [a.get("id") for a in artifacts]
    for label, ids in (("nodes", node_ids), ("artifacts", artifact_ids)):
        seen = set()
        for i, value in enumerate(ids):
            if value in seen:
                errors.append(_plan_error(
                    "E_DUP_ID", "%s[%d].id" % (label, i),
                    "id \"%s\" が重複しています" % value))
            seen.add(value)
    node_by_id = {n.get("id"): n for n in nodes}
    artifact_by_id = {a.get("id"): a for a in artifacts}
    slug = (plan.get("case") or {}).get("slug") or ""
    owners = {}
    for node in nodes:
        for out in node.get("outputs") or []:
            owners.setdefault(out, []).append(node.get("id"))
    seen_paths = {}
    for i, artifact in enumerate(artifacts):
        path = artifact.get("path") or ""
        prefix = "work/%s/%s/" % (slug, artifact.get("owner"))
        if path.startswith("/") or ".." in path.split("/") \
                or _CONTROL.search(path) or not path.startswith(prefix):
            errors.append(_plan_error(
                "E_PATH_FORM", "artifacts[%d].path" % i,
                "パス \"%s\" が work/<slug>/<owner>/ 配下の正規形では"
                "ありません" % path))
        key = _collision_key(path)
        if key in seen_paths:
            errors.append(_plan_error(
                "E_PATH_COLLISION", "artifacts[%d].path" % i,
                "パス \"%s\" が別の成果物と衝突します" % path))
        seen_paths[key] = artifact.get("id")
        owner = artifact.get("owner")
        owner_node = node_by_id.get(owner)
        if owner_node is None or artifact.get("id") not in (
                owner_node.get("outputs") or []):
            errors.append(_plan_error(
                "E_OWNER", "artifacts[%d].owner" % i,
                "成果物 \"%s\" の owner とノードの outputs が一致し"
                "ません" % artifact.get("id")))
        if len(owners.get(artifact.get("id")) or []) > 1:
            errors.append(_plan_error(
                "E_OWNER", "artifacts[%d].owner" % i,
                "成果物 \"%s\" が複数のノードの outputs にあります"
                % artifact.get("id")))
        exts = KIND_EXT.get(artifact.get("kind"))
        if exts is not None:
            ext = "." + path.rsplit(".", 1)[-1].lower() if "." in path else ""
            if ext not in exts:
                errors.append(_plan_error(
                    "E_KIND_EXT", "artifacts[%d].kind" % i,
                    "kind \"%s\" と拡張子 \"%s\" が一致しません"
                    % (artifact.get("kind"), ext)))
    consumed = set()
    for node in nodes:
        for j, ref in enumerate(node.get("inputs") or []):
            artifact_id = ref.get("artifact")
            consumed.add(artifact_id)
            target = artifact_by_id.get(artifact_id)
            if target is None:
                errors.append(_plan_error(
                    "E_INPUT_UNKNOWN",
                    "nodes[%s].inputs[%d].artifact" % (node.get("id"), j),
                    "入力 \"%s\" は存在しない成果物です" % artifact_id))
                continue
            if target.get("owner") == node.get("id"):
                errors.append(_plan_error(
                    "E_SELF_LOOP",
                    "nodes[%s].inputs[%d].artifact" % (node.get("id"), j),
                    "自ノードの出力を入力に持っています"))
            owner_node = node_by_id.get(target.get("owner"))
            if ref.get("mode") == "blocking" \
                    and node.get("participation") == "required" \
                    and owner_node is not None \
                    and owner_node.get("participation") == "optional":
                errors.append(_plan_error(
                    "E_PARTICIPATION",
                    "nodes[%s].inputs[%d].mode" % (node.get("id"), j),
                    "required ノードが optional ノードの出力を "
                    "blocking で待っています"))
    downstream, indegree = _build_dependency_graph(nodes, artifact_by_id)
    depth, visited, remaining = _dependency_depth(downstream, indegree)
    if visited < len(nodes):
        cycle = sorted(nid for nid, deg in remaining.items() if deg > 0)
        errors.append(_plan_error(
            "E_CYCLE", "nodes",
            "依存が循環しています: " + ", ".join(cycle)))
    if nodes and not any(
            not any(r.get("mode") == "blocking"
                    for r in (n.get("inputs") or []))
            for n in nodes):
        errors.append(_plan_error(
            "E_NO_SOURCE", "nodes",
            "blocking 入力を持たないノードが1つもありません"))
    if depth and max(depth.values()) + 1 > limits.max_depth:
        errors.append(_plan_error(
            "E_LIMIT", "nodes",
            "依存の深さが上限 %d を超えています" % limits.max_depth))
    if len(nodes) > limits.max_nodes or len(artifacts) > limits.max_artifacts:
        errors.append(_plan_error(
            "E_LIMIT", "nodes",
            "ノード数または成果物数が上限を超えています"))
    integrators = [n for n in nodes if n.get("role") == "integrator"]
    integrator = integrators[0] if len(integrators) == 1 else None
    if len(integrators) != 1 or plan.get("integrator") != (
            integrator or {}).get("id"):
        errors.append(_plan_error(
            "E_INTEGRATOR", "integrator",
            "統合ノードが1つに定まっていません"))
    if integrator is not None:
        finals = {a.get("id") for a in artifacts if a.get("final")}
        held = {r.get("artifact") for r in integrator.get("inputs") or []}
        if not finals.issubset(held):
            errors.append(_plan_error(
                "E_INTEGRATOR", "integrator",
                "統合ノードが final 成果物を全て入力に持っていません"))
        if downstream.get(integrator.get("id")):
            errors.append(_plan_error(
                "E_INTEGRATOR", "integrator",
                "統合ノードが下流を持っています"))
        reaches = _upstream_nodes(downstream, integrator.get("id"))
        for node in nodes:
            if node.get("id") != integrator.get("id") \
                    and node.get("id") not in reaches:
                errors.append(_plan_error(
                    "E_UNREACHABLE", "nodes[%s]" % node.get("id"),
                    "ノード \"%s\" が統合ノードへ到達しません"
                    % node.get("id")))
    integrator_id = (integrator or {}).get("id")
    for i, artifact in enumerate(artifacts):
        if artifact.get("final") or artifact.get("id") in consumed:
            continue
        if artifact.get("owner") == integrator_id:
            continue
        errors.append(_plan_error(
            "E_DEAD_OUTPUT", "artifacts[%d]" % i,
            "成果物 \"%s\" は final でも誰の入力でもありません"
            % artifact.get("id")))
    if identity is not None:
        case = plan.get("case") or {}
        if case.get("slug") != identity.get("slug") \
                or case.get("brief_sha256") != identity.get("sha256"):
            errors.append(_plan_error(
                "E_CASE_IDENTITY", "case",
                "slug または brief_sha256 が案件の確定値と一致しません"))
    return _sorted(errors)
