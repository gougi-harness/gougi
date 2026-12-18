# SPDX-License-Identifier: Apache-2.0
"""Stage 0 (orchestration v2): frozen case identity.

Unit checks for the slug/brief/header, plus one fan-out integration
check reusing the orchestrate suite's scaffolding: every work
instruction must open with the same case header, and the brief kv
row must hold the human's own words.
"""
import hashlib
import tests  # noqa: F401  (shared fixture)
import unittest
from datetime import datetime, timezone

from gougi.core import case_identity
from tests.test_orchestrate import OrchestrateTestBase
from gougi.core import orchestrate


class BuildIdentityTest(unittest.TestCase):
    NOW = datetime(2026, 12, 8, tzinfo=timezone.utc)

    def test_slug_is_deterministic_and_typed(self):
        ident = case_identity.build_identity(
            "case-f4c825fa1e4e", "シティポップの曲を作って", now=self.NOW)
        self.assertEqual("music-20261208-1e4e", ident["slug"])
        again = case_identity.build_identity(
            "case-f4c825fa1e4e", "シティポップの曲を作って", now=self.NOW)
        self.assertEqual(ident, again)

    def test_brief_is_the_human_words(self):
        ident = case_identity.build_identity(
            "case-1", "報告ツールを作って", now=self.NOW)
        self.assertEqual("報告ツールを作って", ident["source_quote"])
        self.assertEqual(
            hashlib.sha256("報告ツールを作って".encode()).hexdigest(),
            ident["sha256"])
        self.assertTrue(ident["slug"].startswith("case-20261208-"))

    def test_english_kind_keywords_keep_priority_over_japanese(self):
        self.assertEqual("doc", case_identity._kind_for("document and 曲"))
        self.assertEqual("music", case_identity._kind_for("song and document"))

    def test_header_carries_slug_quote_and_hash(self):
        ident = case_identity.build_identity(
            "case-1", "報告ツールを作って", now=self.NOW)
        head = case_identity.header(ident, "case-1#1")
        self.assertIn("【案件】" + ident["slug"], head)
        self.assertIn("plan_ref: case-1#1", head)
        self.assertIn("報告ツールを作って", head)
        self.assertIn(ident["sha256"][:12], head)

    def test_header_without_identity_is_empty(self):
        self.assertEqual("", case_identity.header(None))
        self.assertEqual("", case_identity.header({}))


class FanOutHeaderTest(OrchestrateTestBase):
    def test_work_instructions_open_with_the_case_header(self):
        self.add_pipeline_case()
        self.assertEqual(1, orchestrate.advance(self.store))
        draft_id = self.dispatch_id_at("case-1", 90)
        self.set_dispatch_status(draft_id, "SUCCEEDED")
        self.assertEqual(1, orchestrate.advance(self.store))
        plan = self.kv("plan:case-1")
        identity = plan["identity"]
        brief = self.kv("brief:case-1")
        self.assertEqual(identity, brief)
        for ordinal in (10, 11):
            instruction = self.instruction_at("case-1", ordinal)
            self.assertTrue(
                instruction.startswith("【案件】" + identity["slug"]),
                instruction[:60])
            self.assertIn("報告ツールを作って", instruction)


if __name__ == "__main__":
    unittest.main()
