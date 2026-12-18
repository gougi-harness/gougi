# SPDX-License-Identifier: Apache-2.0
"""Mock E2E demo: no API key, no network, under a minute.

Six stages: configure seats -> open case -> dispatch (idempotent) ->
provider fallback -> deliverable gate -> invariant check.
"""
from __future__ import annotations

import os
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from gougi.core import deliverable_gate, dispatch, fallback, invariants, seats
from gougi.core.errors import QuotaError
from gougi.core.store import Store, now_iso
from gougi.providers.mock import MockProvider
from gougi.transports.memory import MemoryTransport


def main() -> int:
    work = Path(tempfile.mkdtemp(prefix="gougi-demo-"))
    os.environ["GOUGI_WORKSPACE"] = str(work)

    # 1. Configure seats (host-supplied; core ships none)
    seats.configure({
        "planner": {"aliases": ["plan"]},
        "builder": {"aliases": ["build"]},
    })
    assert seats.resolve("plan") == "planner"
    print("1. seats configured:", seats.seat_ids())

    # 2. Open a case in a fresh SQLite store
    store = Store(str(work / "gougi.db"))
    case_id = "demo-case"
    with store.transaction() as cur:
        cur.execute(
            "INSERT INTO cases (id, status, created_at, updated_at) "
            "VALUES (?, 'OPEN', ?, ?)", (case_id, now_iso(), now_iso()))
    print("2. case opened:", case_id)

    # 3. Dispatch exactly once (idempotency key)
    transport = MemoryTransport()
    root = transport.post("main", "build the report")
    snapshot = {"thread_root_id": root, "until_post_id": root}
    first = dispatch.create_dispatch(
        store, case_id=case_id, source_turn_id=root, ordinal=1,
        target_resident="builder", instruction="write report.md",
        input_ref=snapshot)
    second = dispatch.create_dispatch(
        store, case_id=case_id, source_turn_id=root, ordinal=1,
        target_resident="builder", instruction="write report.md",
        input_ref=snapshot)
    assert first == second
    print("3. dispatch idempotent:", first[:8])

    # 4. Provider fallback: quota parks, next provider serves
    flaky = MockProvider([QuotaError("HTTP 429")])
    steady = MockProvider(["report.md written"])
    provider, text = fallback.run_chain([flaky, steady], "write report.md")
    print("4. fallback served by", provider.name, "->", text)

    # 5. Deliverable gate: the named file must exist and pass content floor
    (work / "report.md").write_text("# Report\n\nDone.\n", encoding="utf-8")
    ok, _layer, why = deliverable_gate.check_deliverable(work / "report.md")
    assert ok, why
    print("5. deliverable gate: report.md OK")

    # 6. Invariant check over the case
    with store.transaction() as cur:
        violations = invariants.check_case(cur, case_id)
    print("6. invariant violations:", len(violations))
    print("demo complete:", work)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
