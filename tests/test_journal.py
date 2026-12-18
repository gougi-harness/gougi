# SPDX-License-Identifier: Apache-2.0
"""Change-journal + query-time credit tests (2026-12-09).

The journal records what changed and when, with no owner; credit
is decided at query time. Regression target: the live incident
where a debate seat's completion post credited it with the conlang
case's language file because its terminal sweep ran first and the
hash dedupe blocked the real writer's registration entirely.
"""
import datetime
import tests  # noqa: F401  (shared fixture)
import json
import os
import tempfile
import unittest
from unittest import mock
from pathlib import Path

from gougi.core import orchestrate, registry
from gougi.core.store import Store


def _ts(hour, minute, second=0):
    dt = datetime.datetime(2026, 12, 9, hour, minute, second,
                           tzinfo=datetime.timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ"), int(dt.timestamp())


class JournalTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.ws = self.root / "ws"
        self.ws.mkdir()
        self.blobs = self.root / "blobs"
        self.blobs.mkdir()
        self.store = Store(str(self.root / "journal.db"))
        self.addCleanup(self.store._conn.close)
        # The first differ pass on an empty snapshot only seeds it
        # (pre-journal files are never journaled or credited).
        self.assertEqual(0, registry.run_journal_diff(
            self.store, workspace_dir=str(self.ws),
            now="2026-12-09T08:59:00Z", store_dir=str(self.blobs)))

    # -- planting helpers ------------------------------------------------

    def write(self, rel, text, hour, minute):
        path = self.ws / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
        _, epoch = _ts(hour, minute)
        ns = epoch * 1_000_000_000
        os.utime(path, ns=(ns, ns))
        return path

    def diff(self, now="2026-12-09T09:20:00Z"):
        return registry.run_journal_diff(
            self.store, workspace_dir=str(self.ws), now=now,
            store_dir=str(self.blobs))

    def add_dispatch(self, dispatch_id, case_id, seat,
                     start, end, slug=None):
        with self.store.transaction() as cur:
            cur.execute(
                "INSERT OR IGNORE INTO cases (id, root_id, owner_user_id,"
                " status, created_at, updated_at) VALUES (?,?,?,?,?,?)",
                (case_id, case_id, "human", "OPEN", start, end))
            cur.execute(
                "INSERT INTO dispatches (id, case_id, source_turn_id,"
                " target_user_id, status, input_ref, created_at,"
                " updated_at) VALUES (?,?,?,?,?,?,?,?)",
                (dispatch_id, case_id, "post", "uid-" + seat,
                 "SUCCEEDED", json.dumps({"resident": seat}), start, end))
            cur.execute(
                "INSERT INTO jobs (id, dispatch_id, job_type, status,"
                " created_at, updated_at) VALUES (?,?,?,?,?,?)",
                ("job-" + dispatch_id, dispatch_id, "work", "SUCCEEDED",
                 start, end))
            if slug:
                cur.execute(
                    "INSERT INTO idempotency (key, value) VALUES (?,?)",
                    ("plan:" + case_id,
                     json.dumps({"identity": {"slug": slug}})))

    def credited(self, dispatch_id):
        return [row["relpath"] for row in registry.credited_rows(
            self.store, dispatch_id=dispatch_id,
            workspace_dir=str(self.ws))]

    # -- the differ -------------------------------------------------------

    def test_diff_detects_create_modify_delete(self):
        self.write("a.txt", "one", 9, 0)
        self.assertEqual(1, self.diff())
        self.assertEqual(0, self.diff())
        self.write("a.txt", "two", 9, 1)
        self.assertEqual(1, self.diff())
        os.remove(self.ws / "a.txt")
        self.assertEqual(1, self.diff())
        self.assertEqual(0, self.diff())

    def test_diff_skips_hidden_excluded_and_store_paths(self):
        self.write("visible.txt", "record this", 9, 0)
        self.write(".hidden", "ignore this", 9, 0)
        self.write(".git/HEAD", "ignore this too", 9, 0)
        self.write("overlay/instructions.md", "exclude this", 9, 0)
        store_dir = self.ws / "blobs"
        store_dir.mkdir()
        (store_dir / "existing.blob").write_text("store data")

        count = registry.run_journal_diff(
            self.store, workspace_dir=str(self.ws),
            now="2026-12-09T09:20:00Z",
            exclude_dirs=(str(self.ws / "overlay"),),
            store_dir=str(store_dir))

        self.assertEqual(1, count)
        self.assertEqual([("visible.txt",)], self.store.fetchall(
            "SELECT relpath FROM file_journal WHERE event='upsert'"))

    # -- credit rules ------------------------------------------------------

    def test_other_case_folder_is_never_credited(self):
        # The anvi incident: case A's file changes while case B's
        # turn window overlaps it. B must not be credited; A must.
        start_a, _ = _ts(9, 0)
        end_a, _ = _ts(9, 10)
        start_b, _ = _ts(9, 5)
        end_b, _ = _ts(9, 15)
        self.add_dispatch("disp-a", "case-a", "seat-g", start_a, end_a,
                          slug="case-20261209-aaaa")
        self.add_dispatch("disp-b", "case-b", "seat-a", start_b, end_b,
                          slug="case-20261209-bbbb")
        self.write("case-20261209-aaaa/lang.md", "anvi", 9, 6)
        self.diff()
        self.assertEqual(["case-20261209-aaaa/lang.md"],
                         self.credited("disp-a"))
        self.assertEqual([], self.credited("disp-b"))

    def test_shared_space_contested_by_other_case(self):
        start_a, _ = _ts(9, 0)
        end_a, _ = _ts(9, 10)
        start_b, _ = _ts(9, 5)
        end_b, _ = _ts(9, 15)
        self.add_dispatch("disp-a", "case-a", "seat-g", start_a, end_a)
        self.add_dispatch("disp-b", "case-b", "seat-a", start_b, end_b)
        self.write("shared.md", "both windows", 9, 6)
        self.diff()
        self.assertEqual([], self.credited("disp-a"))
        self.assertEqual([], self.credited("disp-b"))

    def test_shared_space_uncontested_is_credited(self):
        start_a, _ = _ts(9, 0)
        end_a, _ = _ts(9, 10)
        start_b, _ = _ts(9, 5)
        end_b, _ = _ts(9, 15)
        self.add_dispatch("disp-a", "case-a", "seat-g", start_a, end_a)
        self.add_dispatch("disp-b", "case-b", "seat-a", start_b, end_b)
        self.write("mine.md", "only a's window", 9, 2)
        self.diff()
        self.assertEqual(["mine.md"], self.credited("disp-a"))
        self.assertEqual([], self.credited("disp-b"))

    def test_deleted_file_is_not_credited(self):
        start_a, _ = _ts(9, 0)
        end_a, _ = _ts(9, 10)
        self.add_dispatch("disp-a", "case-a", "seat-g", start_a, end_a)
        path = self.write("gone.md", "temp", 9, 2)
        self.diff()
        os.remove(path)
        self.diff(now="2026-12-09T09:21:00Z")
        self.assertEqual([], self.credited("disp-a"))

    def test_published_artifact_lines_use_the_same_credit(self):
        start_a, _ = _ts(9, 0)
        end_a, _ = _ts(9, 10)
        start_b, _ = _ts(9, 5)
        end_b, _ = _ts(9, 15)
        self.add_dispatch("disp-a", "case-a", "seat-g", start_a, end_a,
                          slug="case-20261209-aaaa")
        self.add_dispatch("disp-b", "case-b", "seat-a", start_b, end_b,
                          slug="case-20261209-bbbb")
        self.write("case-20261209-aaaa/lang.md", "anvi", 9, 6)
        self.diff()
        with mock.patch.object(
                orchestrate, "WORKSPACE_DIR", str(self.ws)):
            lines_a = orchestrate._published_artifact_lines(
                self.store, ["disp-a"])
            lines_b = orchestrate._published_artifact_lines(
                self.store, ["disp-b"])
        self.assertEqual(1, len(lines_a))
        self.assertIn("lang.md", lines_a[0])
        self.assertIn("seat-g", lines_a[0])
        self.assertEqual([], lines_b)


if __name__ == "__main__":
    unittest.main()
