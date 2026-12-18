# SPDX-License-Identifier: Apache-2.0
"""Gate kind tests: the kind parameter of gated_create_dispatch (contract
2026-12-07). "intake" (human-originated) and "phase" (orchestrator valve)
creations are gated by case state only — chain and budget checks are skipped.
"work" (the default, unchanged) and "consult" (stage-2 reserved) keep the
full chain + budget check set. Offline against a synthetic trial directory.
"""
import json
import tests  # noqa: F401  (shared fixture)
import tempfile
import unittest
from pathlib import Path

from gougi.core import settings as config
from gougi.core import control, dispatch
from gougi.core.store import Store, now_iso


def _fake_trial_dir(tmp):
    trial = Path(tmp) / "trial"
    trial.mkdir()
    bots = {seat: "uid-fake-%s" % seat
            for seat in ("seat-b", "seat-a", "seat-c", "seat-e", "seat-d",
                         "seat-f", "seat-j", "seat-g", "seat-h", "seat-l",
                         "valve", "seat-k")}
    (trial / "ids.json").write_text(json.dumps({
        "team_id": "team-fake",
        "bot_user": "uid-fake-seat-b",
        "bot2_user": "uid-fake-seat-m",
        "bots": bots,
        "channels": {"main": "ch-fake-main"}}))
    for name in (".token", ".token2", ".admintok"):
        (trial / name).write_text("fake-token-not-a-real-secret\n")
    return str(trial)


class GateKindTestBase(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self._orig_dir = config.TRIAL_DIR
        config.TRIAL_DIR = _fake_trial_dir(tmp.name)
        config._token_cache.clear()
        self.addCleanup(config._token_cache.clear)
        self.addCleanup(setattr, config, "TRIAL_DIR", self._orig_dir)
        self.store = Store(str(Path(tmp.name) / "gate-kinds.db"))
        self.addCleanup(self.store._conn.close)

    def add_case(self, case_id="case-1", root_id=None, status="OPEN",
                 budget_used=0, budget_cap=0):
        with self.store.transaction() as cur:
            cur.execute(
                "INSERT INTO cases (id, root_id, owner_user_id, status, "
                "budget_used_tokens, budget_cap_tokens, created_at, updated_at) "
                "VALUES (?,?,?,?,?,?,?,?)",
                (case_id, root_id or case_id, "human-user", status,
                 budget_used, budget_cap, now_iso(), now_iso()))

    def limit_chain(self, case_id="case-1", max_depth=1):
        with self.store.transaction() as cur:
            cur.execute(
                "UPDATE cases SET declaration=? WHERE id=?",
                (json.dumps({"max_depth": max_depth, "max_fanout": 9,
                             "max_pingpong": 99}), case_id))

    def gate(self, kind=None, source="p1", ordinal=0, case_id="case-1",
             target="seat-m"):
        kwargs = dict(
            case_id=case_id, source_turn_id=source, ordinal=ordinal,
            target_resident=target, instruction="do it",
            input_ref={"thread_root_id": "p0", "until_post_id": "p0",
                       "instruction": "do it"})
        if kind is not None:
            kwargs["kind"] = kind
        return control.gated_create_dispatch(self.store, **kwargs)

    def dispatch_count(self):
        return self.store.scalar("SELECT COUNT(*) FROM dispatches")[0]

    def case_row(self, case_id="case-1"):
        return self.store.scalar(
            "SELECT status, state_reason FROM cases WHERE id=?", (case_id,))


class IntakeKindTest(GateKindTestBase):
    def test_intake_skips_chain_checks(self):
        self.add_case()
        self.limit_chain(max_depth=0)
        root = dispatch.create_dispatch(
            self.store, case_id="case-1", source_turn_id="human-post",
            ordinal=0, target_resident="seat-b", instruction="start",
            input_ref={"thread_root_id": "p0", "until_post_id": "p0",
                       "instruction": "start"})
        # An intake creation of the same shape sails through (no parent
        # dispatch, so no chain to check)...
        intake_id = self.gate(kind="intake", source=root, ordinal=1)
        self.assertIsNotNone(intake_id)
        self.assertEqual("OPEN", self.case_row()[0])
        # ...while the work kind stops on the chain and blocks the case.
        self.assertIsNone(self.gate(kind="work", source=root, ordinal=0))
        self.assertEqual(("BLOCKED", "chain_limit"), self.case_row())

    def test_intake_skips_budget_checks(self):
        self.add_case(budget_used=100, budget_cap=100)
        intake_id = self.gate(kind="intake")
        self.assertIsNotNone(intake_id)
        self.assertEqual("OPEN", self.case_row()[0])
        # The work kind on the same over-cap case still blocks as before.
        self.assertIsNone(self.gate(kind="work", ordinal=1))
        self.assertEqual(("BLOCKED", "budget_exceeded"), self.case_row())

    def test_intake_is_idempotent_per_source_and_ordinal(self):
        self.add_case()
        first = self.gate(kind="intake", source="p1", ordinal=0)
        again = self.gate(kind="intake", source="p1", ordinal=0)
        other = self.gate(kind="intake", source="p1", ordinal=1)
        self.assertEqual(first, again)
        self.assertNotEqual(first, other)
        self.assertEqual(2, self.dispatch_count())

    def test_intake_refuses_terminal_or_blocked_cases(self):
        for status in ("CANCELLED", "DONE", "BLOCKED"):
            case_id = "case-" + status.lower()
            self.add_case(case_id=case_id, status=status)
            self.assertIsNone(
                self.gate(kind="intake", case_id=case_id),
                "intake must not create on a %s case" % status)
        self.assertEqual(0, self.dispatch_count())

    def test_intake_requires_an_existing_case(self):
        with self.assertRaises(KeyError):
            self.gate(kind="intake", case_id="case-none")

    def test_intake_stamps_the_answering_resident(self):
        self.add_case()
        dispatch_id = self.gate(kind="intake", target="seat-a")
        row = self.store.scalar(
            "SELECT input_ref FROM dispatches WHERE id=?", (dispatch_id,))
        self.assertEqual("seat-a", json.loads(row[0])["resident"])


class PhaseKindTest(GateKindTestBase):
    def test_phase_skips_chain_checks(self):
        self.add_case()
        self.limit_chain(max_depth=0)
        root = dispatch.create_dispatch(
            self.store, case_id="case-1", source_turn_id="human-post",
            ordinal=0, target_resident="seat-b", instruction="start",
            input_ref={"thread_root_id": "p0", "until_post_id": "p0",
                       "instruction": "start"})
        deep = dispatch.create_dispatch(
            self.store, case_id="case-1", source_turn_id=root,
            ordinal=0, target_resident="seat-m", instruction="deeper",
            input_ref={"thread_root_id": "p0", "until_post_id": "p0",
                       "instruction": "deeper"})
        # depth 3 through a chain-limiting declaration, still created.
        self.assertIsNotNone(
            self.gate(kind="phase", source=deep, ordinal=90, target="valve"))
        self.assertEqual("OPEN", self.case_row()[0])

    def test_phase_skips_budget_checks(self):
        self.add_case(budget_used=100, budget_cap=100)
        self.assertIsNotNone(self.gate(kind="phase", ordinal=90))

    def test_phase_refuses_terminal_or_blocked_cases(self):
        for status in ("CANCELLED", "DONE", "BLOCKED"):
            case_id = "case-" + status.lower()
            self.add_case(case_id=case_id, status=status)
            self.assertIsNone(
                self.gate(kind="phase", case_id=case_id, ordinal=90),
                "phase must not create on a %s case" % status)
        self.assertEqual(0, self.dispatch_count())

    def test_phase_refuses_a_child_of_a_blocked_root(self):
        self.add_case(case_id="case-root", status="BLOCKED")
        self.add_case(case_id="case-child", root_id="case-root")
        self.assertIsNone(
            self.gate(kind="phase", case_id="case-child", ordinal=90))
        # Intake checks the case itself only, by contract.
        self.assertIsNotNone(self.gate(kind="intake", case_id="case-child"))

    def test_phase_is_idempotent(self):
        self.add_case()
        first = self.gate(kind="phase", ordinal=90)
        self.assertEqual(first, self.gate(kind="phase", ordinal=90))
        self.assertEqual(1, self.dispatch_count())


class WorkAndConsultKindTest(GateKindTestBase):
    def test_default_kind_stays_work_with_full_checks(self):
        self.add_case()
        self.limit_chain(max_depth=0)
        root = dispatch.create_dispatch(
            self.store, case_id="case-1", source_turn_id="human-post",
            ordinal=0, target_resident="seat-b", instruction="start",
            input_ref={"thread_root_id": "p0", "until_post_id": "p0",
                       "instruction": "start"})
        # No kind argument: the historical call shape blocks on the chain
        # (depth 1 would exceed max_depth 0).
        self.assertIsNone(self.gate(source=root, ordinal=5))
        self.assertEqual(("BLOCKED", "chain_limit"), self.case_row())

    def test_consult_is_checked_like_work(self):
        self.add_case(budget_used=100, budget_cap=100)
        self.assertIsNone(self.gate(kind="consult", ordinal=90))
        self.assertEqual(("BLOCKED", "budget_exceeded"), self.case_row())

    def test_unknown_kind_is_rejected(self):
        self.add_case()
        with self.assertRaises(ValueError):
            self.gate(kind="teleport")
        self.assertEqual(0, self.dispatch_count())


if __name__ == "__main__":
    unittest.main()
