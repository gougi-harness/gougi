# SPDX-License-Identifier: Apache-2.0
"""Plan v2 expansion and the repair loop (orchestration v2, stage 1).

The planner (a light LLM) only chooses a template and fills its
slots -- seats, include flags, short notes. Everything structural
(paths, dependency edges, owners) is expanded deterministically
from the template here, so the light planner never writes a path
or an edge. plan_with_repair drives fill -> validate -> expand ->
validate with at most two repair rounds and degrades to the solo
template (still plan v2 shape) when the fill cannot be made valid.
"""
import json
import os
import re

from . import plan_validate
from .plan_validate import PlanError

_TEMPLATES_DIR = os.path.join(os.path.dirname(__file__), "templates")
_catalog_cache = None


class ExpandError(Exception):
    """Template/expansion defect; carries the PlanError to report."""

    def __init__(self, error):
        super().__init__(error.message)
        self.error = error


def load_catalog():
    global _catalog_cache
    if _catalog_cache is None:
        catalog = {}
        for name in sorted(os.listdir(_TEMPLATES_DIR)):
            if not name.endswith(".json"):
                continue
            with open(os.path.join(_TEMPLATES_DIR, name),
                      encoding="utf-8") as fh:
                template = json.load(fh)
            catalog[template["id"]] = template
        _catalog_cache = catalog
    return _catalog_cache


def _clean_note(note):
    text = re.sub(r"\s+", " ", str(note or "")).strip()
    return text[:200]


def expand_template(template, fill, slug, brief_sha256="", plan_ref="",
                    case_id=""):
    """fill + template -> plan v2 dict. Pure; raises ExpandError."""
    fills = fill.get("fill") or {}
    slots = template.get("slots") or {}
    kept = {}
    for name, slot in slots.items():
        entry = fills.get(name)
        if slot.get("optional") and (
                entry is None or entry.get("include") is False):
            continue  # optional slots need an explicit include decision
        kept[name] = (slot, entry or {})
    # artifacts of kept slots
    artifacts = []
    artifact_owner = {}
    for name, (slot, _entry) in kept.items():
        for artifact_id, spec in (slot.get("outputs") or {}).items():
            artifacts.append({
                "id": artifact_id,
                "path": "work/%s/%s/%s" % (slug, name, spec.get("file")),
                "owner": name,
                "kind": spec.get("kind"),
                "final": bool(spec.get("final")),
            })
            artifact_owner[artifact_id] = name
    final_ids = [a["id"] for a in artifacts if a["final"]]
    nodes = []
    for name, (slot, entry) in kept.items():
        raw_inputs = slot.get("inputs")
        inputs = []
        if raw_inputs == "$finals":
            for artifact_id in final_ids:
                if artifact_owner[artifact_id] == name:
                    continue
                owner_slot = slots[artifact_owner[artifact_id]]
                mode = "blocking" if owner_slot.get(
                    "participation") == "required" else "optional"
                inputs.append({"artifact": artifact_id, "mode": mode})
        else:
            for artifact_id, mode in raw_inputs or []:
                if artifact_id not in artifact_owner:
                    if mode == "optional":
                        continue  # dropped slot's optional input: drop
                    raise ExpandError(PlanError(
                        "E_INPUT_UNKNOWN", "nodes[%s].inputs" % name,
                        "スロット \"%s\" が除去された成果物 \"%s\" を "
                        "blocking で待っています" % (name, artifact_id),
                        repairable=False))
                inputs.append({"artifact": artifact_id, "mode": mode})
        scope = slot.get("scope") or ""
        note = _clean_note(entry.get("note"))
        if note:
            scope = scope + "（補足: %s）" % note
        node = {
            "id": name,
            "seat": str(entry.get("seat") or "").strip().lower(),
            "participation": slot.get("participation") or "required",
            "task": slot.get("task") or name,
            "scope": scope,
            "inputs": inputs,
            "outputs": list((slot.get("outputs") or {}).keys()),
        }
        if slot.get("role"):
            node["role"] = slot["role"]
        nodes.append(node)
    integrator = next(
        (n["id"] for n in nodes if n.get("role") == "integrator"), None)
    return {
        "schema": "plan/v2",
        "plan_ref": plan_ref,
        "case": {
            "slug": slug,
            "brief_sha256": brief_sha256,
            "brief_ref": "brief:%s" % case_id if case_id else "",
        },
        "template": {"id": template.get("id"),
                     "version": template.get("version")},
        "artifacts": artifacts,
        "nodes": nodes,
        "integrator": integrator,
        "announce": fill.get("announce") or "",
        "brief": fill.get("brief") or {},
    }


def solo_fill(seat, instruction, announce=""):
    """The single-seat fallback fill (the v1 serial-fallback contract,
    kept in v2 shape so gates and audits never branch on it)."""
    return {
        "template": "solo",
        "brief": {
            "title": (instruction or "")[:80],
            "deliverable": "依頼全体への成果物",
            "constraints": [],
            "source_quote": instruction or "",
        },
        "fill": {"solo": {"seat": seat}},
        "announce": announce or "",
    }


def plan_with_repair(ctx, request_fill, request_repair, catalog=None,
                     max_repairs=2):
    """Run the planner loop. Returns (plan, log, used_fallback).

    ctx: {instruction, seats, identity, plan_ref, case_id,
    fallback_seat}. request_fill(ctx) / request_repair(ctx, fill,
    errors) are the triage callables (stubbed in tests). The log
    records every failed attempt's errors for the shadow metrics.
    """
    catalog = catalog if catalog is not None else load_catalog()
    seats = list(ctx.get("seats") or [])
    instruction = ctx.get("instruction") or ""
    identity = ctx.get("identity") or {}
    slug = identity.get("slug") or ""
    log = []

    def expand(fill):
        template = catalog[fill.get("template")]
        return expand_template(
            template, fill, slug,
            brief_sha256=identity.get("sha256") or "",
            plan_ref=ctx.get("plan_ref") or "",
            case_id=ctx.get("case_id") or "")

    fill = request_fill(ctx)
    plan = None
    for attempt in range(max_repairs + 1):
        errors = plan_validate.validate_fill(
            fill, catalog, seats, instruction)
        if not errors:
            try:
                candidate = expand(fill)
            except ExpandError as exc:
                errors = [exc.error]
            except Exception as exc:  # malformed fill shapes etc.
                errors = [PlanError(
                    "E_JSON", "$", "展開できませんでした: %s" % exc,
                    repairable=False)]
            else:
                errors = plan_validate.validate_plan_v2(
                    candidate, seats, identity=identity or None)
                if not errors:
                    plan = candidate
                    break
        log.append({"attempt": attempt,
                    "errors": [vars(e) for e in errors],
                    "fill_head": (None if isinstance(fill, dict)
                                  else repr(fill)[:300])})
        fixable = [e for e in errors if e.repairable]
        if not fixable or len(fixable) < len(errors) \
                or attempt == max_repairs:
            break
        fill = request_repair(ctx, fill, fixable[:10])
    if plan is not None:
        return plan, log, False
    fallback = solo_fill(ctx.get("fallback_seat") or (seats[0] if seats
                                                     else ""),
                         instruction)
    plan = expand_template(catalog["solo"], fallback, slug,
                           brief_sha256=identity.get("sha256") or "",
                           plan_ref=ctx.get("plan_ref") or "",
                           case_id=ctx.get("case_id") or "")
    return plan, log, True
