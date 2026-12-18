# SPDX-License-Identifier: Apache-2.0
"""Tests for the dispatch-side chunking layer (orchestrate).

Main-chat design 2026-12-08: slow, per-generation-capped seats get a
thin layer in front of them -- enumerated work is split into small
parallel chunks by the harness, never by the caller.
"""
import unittest
import tests  # noqa: F401  (shared fixture)

from gougi.core import orchestrate


ENUM_TASK = (
    "次の項目をそれぞれ検証してください\n"
    "1. 項目A\n2. 項目B\n3. 項目C\n4. 項目D\n5. 項目E\n"
    "6. 項目F\n7. 項目G")


class SplitEnumeratedTests(unittest.TestCase):
    def test_numbered_list_splits(self):
        split = orchestrate._split_enumerated(ENUM_TASK)
        self.assertIsNotNone(split)
        preamble, items = split
        self.assertEqual("次の項目をそれぞれ検証してください", preamble)
        self.assertEqual(7, len(items))
        self.assertTrue(items[0].startswith("1. 項目A"))
        self.assertTrue(items[-1].startswith("7. 項目G"))

    def test_bullet_list_with_continuation_lines(self):
        split = orchestrate._split_enumerated(
            "作業:\n- 一つ目\n  補足行\n- 二つ目\n- 三つ目")
        self.assertIsNotNone(split)
        _, items = split
        self.assertEqual(3, len(items))
        self.assertIn("補足行", items[0])

    def test_prose_and_short_lists_do_not_split(self):
        self.assertIsNone(orchestrate._split_enumerated("長文を書いてください"))
        self.assertIsNone(orchestrate._split_enumerated("1. 一つ\n2. 二つ"))


class ChunkAssignmentTests(unittest.TestCase):
    def test_chunked_enumeration_chunks_by_five(self):
        texts = orchestrate._chunk_assignment_texts(
            {"seat": "seat-i", "task": ENUM_TASK, "scope": "全体"})
        self.assertEqual(2, len(texts))
        self.assertIn("分割 1/2", texts[0])
        self.assertIn("5. 項目E", texts[0])
        self.assertNotIn("項目F", texts[0])
        self.assertIn("分割 2/2", texts[1])
        self.assertIn("7. 項目G", texts[1])

    def test_other_seats_and_prose_untouched(self):
        self.assertIsNone(orchestrate._chunk_assignment_texts(
            {"seat": "seat-d", "task": ENUM_TASK, "scope": "全体"}))
        self.assertIsNone(orchestrate._chunk_assignment_texts(
            {"seat": "seat-i", "task": "散文の依頼です", "scope": "全体"}))


if __name__ == "__main__":
    unittest.main()
