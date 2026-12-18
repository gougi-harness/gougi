# SPDX-License-Identifier: Apache-2.0
"""Done-case summaries (user request 2026-12-10): a case closing
DONE after the feature epoch gets one Lite summary posted to its
thread; older history is skipped, failures regenerate once."""
import json
import tests  # noqa: F401  (shared fixture)
import tempfile
import unittest
from pathlib import Path

from gougi.core import settings as config
from gougi.core import dispatch, orchestrate
from gougi.core.store import Store, now_iso


def _fake_trial_dir(tmp):
    trial = Path(tmp) / "trial"
    trial.mkdir()
    (trial / "ids.json").write_text(json.dumps({
        "team_id": "team-fake",
        "bot_user": "uid-fake-seat-b",
        "bots": {"seat-b": "uid-fake-seat-b", "seat-j": "uid-fake-seat-j",
                 "lite": "uid-fake-lite"},
        "channels": {"main": "ch-fake-main"}}))
    for name in (".token", ".token2", ".admintok"):
        (trial / name).write_text("fake-token-not-a-real-secret\n")
    return str(trial)


class CaseSummaryTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self._orig_dir = config.TRIAL_DIR
        config.TRIAL_DIR = _fake_trial_dir(tmp.name)
        config._token_cache.clear()
        self.addCleanup(config._token_cache.clear)
        self.addCleanup(setattr, config, "TRIAL_DIR", self._orig_dir)
        self.store = Store(str(Path(tmp.name) / "gougi.db"))
        self.addCleanup(self.store._conn.close)
        # First pass sets the epoch; nothing is summarized yet.
        orchestrate._advance_case_summaries(self.store)

    def _done_case(self, case_id, updated_at):
        with self.store.transaction() as cur:
            cur.execute(
                "INSERT INTO cases (id, root_id, owner_user_id, "
                "status, phase, created_at, updated_at) "
                "VALUES (?,?,?,?,?,?,?)",
                (case_id, case_id, "human-user", "DONE", "CLOSED",
                 updated_at, updated_at))
            orchestrate._kv_set(
                cur, orchestrate._kv_key(case_id, "orch"),
                {"channel_id": "ch-fake-main",
                 "post_id": "post-" + case_id,
                 "root_post_id": "post-" + case_id,
                 "root_intent": "この案を検討してください"})
        did = dispatch.create_dispatch(
            self.store, case_id=case_id, source_turn_id="post-1",
            ordinal=10, target_resident="seat-j",
            instruction="検討してください",
            input_ref={"resident": "seat-j",
                       "instruction": "検討してください",
                       "channel_id": "ch-fake-main",
                       "thread_root_id": "post-" + case_id,
                       "until_post_id": "post-" + case_id})
        with self.store.transaction() as cur:
            cur.execute(
                "UPDATE dispatches SET status='SUCCEEDED', result=? "
                "WHERE id=?",
                (json.dumps({"text": "結論は採用です。"}), did))
        return did

    def _summary_state(self, case_id):
        return orchestrate._kv_get(self.store, "summary:" + case_id)

    def _summary_dispatch(self, case_id):
        rows = self.store.fetchall(
            "SELECT id, status, input_ref FROM dispatches "
            "WHERE case_id=? AND source_turn_id LIKE 'summary:%'",
            (case_id,))
        return rows

    def test_history_before_epoch_is_skipped(self):
        self._done_case("case-old", "2026-01-01T00:00:00Z")
        orchestrate._advance_case_summaries(self.store)
        self.assertEqual(self._summary_state("case-old"),
                         {"state": "skipped"})
        self.assertEqual(self._summary_dispatch("case-old"), [])

    def test_fresh_done_case_gets_summary_ready(self):
        self._done_case("case-new", now_iso())
        orchestrate._advance_case_summaries(self.store)
        rows = self._summary_dispatch("case-new")
        self.assertEqual(len(rows), 1)
        snap = json.loads(rows[0][2])
        self.assertTrue(snap["internal"])
        self.assertIn("結論は採用です", snap["instruction"])
        with self.store.transaction() as cur:
            cur.execute(
                "UPDATE dispatches SET status='SUCCEEDED', result=? "
                "WHERE id=?",
                (json.dumps({"text": "議題: 案の検討\n- 結論: 採用"}),
                 rows[0][0]))
        orchestrate._advance_case_summaries(self.store)
        state = self._summary_state("case-new")
        self.assertEqual(state["state"], "ready")
        self.assertIn("議題: 案の検討", state["text"])
        # No thread post: the Console agenda carries the summary.
        notices = self.store.fetchall(
            "SELECT message FROM outbox WHERE case_id='case-new'")
        self.assertEqual(notices, [])

    def test_missing_lite_bot_skips_summary(self):
        self._done_case("case-no-lite", now_iso())
        from gougi.core import transport
        users = transport.resident_users()
        users.pop("lite")
        transport.register_users(lambda: users)
        self.addCleanup(
            transport.register_users,
            lambda: {**users, "lite": "uid-fake-lite"})

        orchestrate._advance_case_summaries(self.store)

        self.assertEqual(self._summary_state("case-no-lite")["state"],
                         "skipped")
        self.assertEqual(self._summary_dispatch("case-no-lite"), [])

    def test_failure_regenerates_once_then_silent(self):
        self._done_case("case-fail", now_iso())
        orchestrate._advance_case_summaries(self.store)
        for _ in range(2):
            rows = self._summary_dispatch("case-fail")
            pending = [r for r in rows if r[1] not in
                       ("FAILED", "DEAD", "CANCELLED")]
            self.assertEqual(len(pending), 1)
            with self.store.transaction() as cur:
                cur.execute(
                    "UPDATE dispatches SET status='FAILED' "
                    "WHERE id=?", (pending[0][0],))
            orchestrate._advance_case_summaries(self.store)
        self.assertEqual(self._summary_state("case-fail")["state"],
                         "failed")
        notices = self.store.fetchall(
            "SELECT message FROM outbox WHERE case_id='case-fail'")
        self.assertEqual(notices, [])


if __name__ == "__main__":
    unittest.main()
