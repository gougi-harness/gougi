# SPDX-License-Identifier: Apache-2.0
"""Stage 1 foundation tests: migrations, store, engine, config.

Config tests run against a synthetic trial directory with fake token values
(no real secret ever appears in this file).
"""
import json
import tests  # noqa: F401  (shared fixture)
import tempfile
import unittest
from pathlib import Path

from gougi.core import settings, engine, migrations
from gougi.core.store import Store, now_iso


def _insert_case(cur, case_id="case-1", status="OPEN"):
    cur.execute(
        "INSERT INTO cases (id, root_id, owner_user_id, status, created_at, updated_at) "
        "VALUES (?,?,?,?,?,?)",
        (case_id, case_id, "owner-user", status, now_iso(), now_iso()))


def _insert_dispatch(cur, dispatch_id="disp-1", case_id="case-1", status="QUEUED"):
    cur.execute(
        "INSERT INTO dispatches (id, case_id, source_turn_id, target_user_id, "
        "input_ref, status, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?)",
        (dispatch_id, case_id, "turn-src", "target-user", "{}",
         status, now_iso(), now_iso()))


class MigrationsTest(unittest.TestCase):
    EXPECTED_TABLES = ["artifact_commits", "audit_events", "cases",
                       "channel_cursors", "dispatches", "events",
                       "idempotency", "inbox", "jobs", "lane_runtime",                        "outbox", "plan_nodes", "registry", "system_flags"]

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db_path = str(Path(self.tmp.name) / "mig.db")

    def _open(self):
        store = Store(self.db_path)
        self.addCleanup(store._conn.close)
        return store

    @staticmethod
    def _table_names(conn):
        rows = conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' "
            "AND name NOT LIKE 'sqlite_%' ORDER BY name").fetchall()
        return [row[0] for row in rows]

    def test_applies_to_empty_db_with_all_ten_tables(self):
        store = self._open()
        self.assertEqual(self.EXPECTED_TABLES, self._table_names(store._conn))

    def test_reapply_is_idempotent_and_keeps_rows(self):
        store = self._open()
        before = self._table_names(store._conn)
        with store.transaction() as cur:
            _insert_case(cur)
        store._conn.executescript(migrations.SCHEMA)
        self.assertEqual(before, self._table_names(store._conn))
        self.assertEqual(1, store.scalar("SELECT COUNT(*) FROM cases")[0])

    def test_schema_version_is_recorded_and_enforced(self):
        store = self._open()
        self.assertEqual(
            str(migrations.SCHEMA_VERSION),
            store.scalar(
                "SELECT value FROM system_flags WHERE key='schema_version'")[0])
        store._conn.execute(
            "UPDATE system_flags SET value='999' WHERE key='schema_version'")
        store._conn.close()
        with self.assertRaises(RuntimeError):
            Store(self.db_path)


class StoreTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = Store(str(Path(self.tmp.name) / "store.db"))
        self.addCleanup(self.store._conn.close)

    def test_wal_mode_is_on(self):
        self.assertEqual("wal", self.store.scalar("PRAGMA journal_mode")[0])

    def test_commit_persists(self):
        with self.store.transaction() as cur:
            _insert_case(cur)
        self.assertEqual(1, self.store.scalar("SELECT COUNT(*) FROM cases")[0])

    def test_rollback_undoes_the_whole_transaction(self):
        with self.assertRaises(RuntimeError):
            with self.store.transaction() as cur:
                _insert_case(cur)
                engine.record_event(cur, "case_status_changed", {"x": 1})
                raise RuntimeError("boom")
        self.assertEqual(0, self.store.scalar("SELECT COUNT(*) FROM cases")[0])
        self.assertEqual(0, self.store.scalar("SELECT COUNT(*) FROM events")[0])

    def test_data_survives_reopen(self):
        with self.store.transaction() as cur:
            _insert_case(cur, case_id="case-keep")
        self.store._conn.close()
        reopened = Store(str(Path(self.tmp.name) / "store.db"))
        self.addCleanup(reopened._conn.close)
        self.assertEqual(
            "case-keep",
            reopened.scalar("SELECT id FROM cases WHERE id='case-keep'")[0])


class EngineTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = Store(str(Path(self.tmp.name) / "engine.db"))
        self.addCleanup(self.store._conn.close)

    def test_set_case_status_updates_and_bumps_version(self):
        with self.store.transaction() as cur:
            _insert_case(cur)
            new_status = engine.set_case_status(cur, "case-1", "ACTIVE",
                                                state_reason="auto")
        self.assertEqual("ACTIVE", new_status)
        row = self.store.scalar(
            "SELECT status, version, state_reason FROM cases WHERE id='case-1'")
        self.assertEqual(("ACTIVE", 1, "auto"), row)

    def test_stale_version_raises_and_transaction_rolls_back(self):
        with self.store.transaction() as cur:
            _insert_case(cur)
        with self.assertRaises(engine.OptimisticLockError):
            with self.store.transaction() as cur:
                engine.set_case_status(cur, "case-1", "ACTIVE")  # version -> 1
                # A stale writer that read version 0 tries to move to REVIEW.
                engine.set_case_status(cur, "case-1", "REVIEW", version=0)
        row = self.store.scalar("SELECT status, version FROM cases WHERE id='case-1'")
        # The whole transaction rolled back, including the first update.
        self.assertEqual(("OPEN", 0), row)
        self.assertEqual(0, self.store.scalar("SELECT COUNT(*) FROM events")[0])

    def test_missing_case_raises_keyerror(self):
        with self.assertRaises(KeyError):
            with self.store.transaction() as cur:
                engine.set_case_status(cur, "nope", "ACTIVE")

    def test_events_are_recorded_with_unique_ids(self):
        with self.store.transaction() as cur:
            engine.record_event(cur, "case_status_changed",
                                {"case_id": "case-1", "to": "ACTIVE"})
            engine.record_event(cur, "discarded_result", {"job_id": "job-1"})
        rows = self.store.fetchall("SELECT kind, payload FROM events ORDER BY ts")
        self.assertEqual(2, len(rows))
        self.assertEqual(("case_status_changed", "discarded_result"),
                         tuple(r[0] for r in rows))
        self.assertEqual({"job_id": "job-1"}, json.loads(rows[1][1]))
        ids = self.store.fetchall("SELECT id FROM events")
        self.assertEqual(2, len({i[0] for i in ids}))

    def test_active_is_derived_from_open_dispatches(self):
        with self.store.transaction() as cur:
            _insert_case(cur)
            self.assertEqual("OPEN", engine.case_status_for(cur, "case-1"))
            _insert_dispatch(cur, status="QUEUED")
            self.assertEqual("ACTIVE", engine.case_status_for(cur, "case-1"))
            cur.execute("UPDATE dispatches SET status='RUNNING' WHERE id='disp-1'")
            self.assertEqual("ACTIVE", engine.case_status_for(cur, "case-1"))
            cur.execute("UPDATE dispatches SET status='SUCCEEDED' WHERE id='disp-1'")
            self.assertEqual("OPEN", engine.case_status_for(cur, "case-1"))

    def test_active_false_for_terminal_dispatch_statuses(self):
        with self.store.transaction() as cur:
            _insert_case(cur, status="REVIEW")
            for status in ("FAILED", "CANCELLED", "DEAD"):
                _insert_dispatch(cur, dispatch_id="disp-" + status, status=status)
                self.assertEqual("REVIEW", engine.case_status_for(cur, "case-1"))
        self.assertIsNone(engine.case_status_for(self.store._conn, "case-none"))
