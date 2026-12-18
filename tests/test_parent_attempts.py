# SPDX-License-Identifier: Apache-2.0
"""Regression: repair must not reset attempts (idempotency-key collision)."""
import unittest
import tests  # noqa: F401  (shared fixture)

from gougi.core import parent_orchestrator as po


class AttemptsMonotonicTest(unittest.TestCase):
    def test_repair_keeps_attempts(self) -> None:
        node = {"id": "n1", "status": "FAILED", "attempts": 3,
                "current_dispatch_id": "d1"}
        record = {"status": "RUNNING", "nodes": [node], "checkpoint": None}
        po._apply_node_action(record, "retry_node",
                              {"node_id": "n1"}, "now")
        self.assertEqual(node["attempts"], 3)
        self.assertEqual(node["repair_base"], 3)
        self.assertEqual(node["status"], "PENDING")


if __name__ == "__main__":
    unittest.main()
