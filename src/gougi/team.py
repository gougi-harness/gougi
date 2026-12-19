# SPDX-License-Identifier: Apache-2.0
"""Resident team runner: config in, coordinated work out.

A seat in gougi.json names how it is reached:

    {
      "seats": {
        "planner": {"provider": "openai", "model": "gpt-4o-mini"},
        "builder": {"cli": "codex"},
        "local":   {"provider": "ollama", "model": "llama3.1"},
        "mock":    {"provider": "mock"}
      }
    }

API keys stay in the environment variables each provider already
reads; CLI seats ride the user's signed-in CLI harness as-is.
"""
from __future__ import annotations

import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from .core import deliverable_gate, fallback, invariants, seats
from .core.store import Store, now_iso
from .providers.mock import MockProvider
from .providers.presets import PRESETS


def build_provider(spec):
    if "lane" in spec:
        raise ValueError(
            "seat config key 'lane' is not supported; use "
            "'provider' (with optional 'model') or 'cli'")
    if "cli" in spec:
        from .providers.cli_presets import cli_harness
        return cli_harness(
            spec["cli"],
            allow_unsandboxed=bool(spec.get("allow_unsandboxed")))
    name = spec.get("provider", "mock")
    if name == "mock":
        return MockProvider([spec.get("reply", "done")])
    if name not in PRESETS:
        valid = ", ".join(sorted(PRESETS))
        raise ValueError(
            f"unknown provider {name!r} (expected one of: {valid}, mock)")
    factory = PRESETS[name]
    kwargs = {}
    if spec.get("model"):
        kwargs["model"] = spec["model"]
    return factory(**kwargs)


class Team:
    """A configured set of seats that can take assignments."""

    def __init__(self, config, *, workspace="."):
        self.workspace = Path(workspace)
        self.workspace.mkdir(parents=True, exist_ok=True)
        os.environ.setdefault("GOUGI_WORKSPACE", str(self.workspace))
        seat_specs = config.get("seats") or {}
        seats.configure({
            name: {k: v for k, v in spec.items()
                   if k not in ("provider", "model", "cli", "reply",
                                "allow_unsandboxed")}
            for name, spec in seat_specs.items()})
        self.providers = {name: build_provider(spec)
                          for name, spec in seat_specs.items()}
        self.store = Store(str(self.workspace / "gougi.db"))

    def run_assignment(self, seat, task, *, output=None, timeout_s=600):
        """Run one assignment on one seat, with fallback to the rest."""
        if seat not in self.providers:
            valid = ", ".join(sorted(self.providers))
            raise ValueError(
                f"unknown seat {seat!r} (configured: {valid})")
        chain = [self.providers[seat]] + [
            p for name, p in self.providers.items() if name != seat]
        provider, text = fallback.run_chain(
            chain, task, timeout_s=timeout_s)
        result = {"seat": seat, "served_by": provider.name, "text": text}
        if output:
            path = self.workspace / output
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text, encoding="utf-8")
            ok, _layer, why = deliverable_gate.check_deliverable(path)
            result["output"] = str(path)
            result["gate_ok"] = ok
            result["gate_why"] = why
        return result

    def run_case(self, case_id, assignments, *, parallel=True):
        """assignments: [{seat, task, output?}]. Returns result dicts."""
        with self.store.transaction() as cur:
            cur.execute(
                "INSERT OR IGNORE INTO cases (id, status, created_at, "
                "updated_at) VALUES (?, 'OPEN', ?, ?)",
                (case_id, now_iso(), now_iso()))

        def one(a):
            return self.run_assignment(
                a["seat"], a["task"], output=a.get("output"))

        if parallel and len(assignments) > 1:
            with ThreadPoolExecutor(max_workers=len(assignments)) as pool:
                results = list(pool.map(one, assignments))
        else:
            results = [one(a) for a in assignments]
        with self.store.transaction() as cur:
            violations = invariants.check_case(cur, case_id)
        return {"case": case_id, "results": results,
                "invariant_violations": len(violations)}
