# SPDX-License-Identifier: Apache-2.0
"""Case board tests (plan v2 stage 3, design section 6)."""
import unittest
import tests  # noqa: F401  (shared fixture)

from gougi.core import board, dataflow, orchestrate
from tests.test_dataflow import StoreGateBase, _chain_plan


class JsonDecodeTest(unittest.TestCase):
    def test_invalid_json_returns_the_supplied_fallback(self):
        fallback = {}
        self.assertIs(fallback, board._decode_json("{", fallback))
        self.assertIsNone(board._decode_json(None, None))


class _FakeClient:
    def __init__(self):
        self.edits = []

    def edit_message(self, post_id, text):
        self.edits.append((post_id, text))
        return post_id


class BoardBase(StoreGateBase):
    def _start(self):
        plan = _chain_plan()
        self.add_case()
        orch = self.orch()
        orch["schema"] = 2
        with self.store.transaction() as cur:
            orchestrate._kv_set(
                cur, orchestrate._kv_key("case-1", "orch"), orch)
            orchestrate._kv_set(
                cur, orchestrate._kv_key("case-1", "plan"), plan)
            dataflow.insert_nodes(cur, "case-1", plan)
            created = orchestrate._release_ready_v2(
                cur, self.store, "case-1", plan, orch)
        return plan, created

    def _project(self):
        with self.store.transaction() as cur:
            return board.project(cur, "case-1")


class ProjectTest(BoardBase):
    def test_project_reflects_states_and_commits(self):
        self._start()
        proj = self._project()
        self.assertEqual("doc-20261208-abcd", proj["slug"])
        by_id = {n["id"]: n for n in proj["nodes"]}
        self.assertEqual("RUNNING", by_id["a"]["status"])
        self.assertEqual("PENDING", by_id["b"]["status"])
        self.assertTrue(by_id["c"]["integrator"])
        # a finishes: its output flips to committed on the board.
        states = self.node_states()
        self.set_dispatch_status(states["a"][2], "SUCCEEDED")
        self.add_registry_row(states["a"][2], "auto/seat-b/work/s/a/x.md")
        orchestrate._advance_work(self.store, "case-1", None)
        proj = self._project()
        by_id = {n["id"]: n for n in proj["nodes"]}
        self.assertEqual("DONE", by_id["a"]["status"])
        self.assertTrue(by_id["a"]["outputs"][0]["committed"])

    def test_render_text_is_compact_and_named(self):
        self._start()
        text = board.render_text(self._project())
        self.assertIn("案件ボード: doc-20261208-abcd", text)
        self.assertIn("（seat-b）", text)
        self.assertIn("統合役", text)

    def test_no_board_without_v2_plan(self):
        self.add_case()
        with self.store.transaction() as cur:
            self.assertIsNone(board.project(cur, "case-1"))


class SweepTest(BoardBase):
    def test_ensure_post_then_sweep_edits_in_place(self):
        plan, _created = self._start()
        orch = self.orch()
        board.ensure_post(self.store, "case-1", orch)
        board.ensure_post(self.store, "case-1", orch)  # deduped
        rows = self.store.fetchall(
            "SELECT id, message FROM outbox WHERE record_type='board'")
        self.assertEqual(1, len(rows))
        row_id, first_text = rows[0]
        # Simulate delivery: the flush recorded the post id.
        with self.store.transaction() as cur:
            cur.execute(
                "INSERT INTO idempotency (key, value) VALUES (?,?)",
                ("outbox_post:%s" % row_id, "post-board-1"))
        client = _FakeClient()
        # Nothing moved yet: no edit.
        self.assertEqual(0, board.sweep(
            self.store, lambda resident: client))
        self.assertEqual([], client.edits)
        # Move a node: the sweep edits the same post with new text.
        states = self.node_states()
        self.set_dispatch_status(states["a"][2], "SUCCEEDED")
        self.add_registry_row(states["a"][2], "auto/seat-b/work/s/a/x.md")
        orchestrate._advance_work(self.store, "case-1", None)
        self.assertEqual(1, board.sweep(
            self.store, lambda resident: client))
        self.assertEqual(1, len(client.edits))
        self.assertEqual("post-board-1", client.edits[0][0])
        self.assertIn("✅", client.edits[0][1])
        row = self.store.scalar(
            "SELECT message FROM outbox WHERE id=?", (row_id,))
        self.assertEqual(client.edits[0][1], row[0])


if __name__ == "__main__":
    unittest.main()
