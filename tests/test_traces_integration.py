# SPDX-License-Identifier: Apache-2.0
"""execution_traces landing (Phase 1, 2026-12-06): the worker appends
lifecycle traces for every turn, and the timeline reconstructs from the
DB alone (the 'Worked for Ns' detail source for the console)."""
import unittest
import tests  # noqa: F401  (shared fixture)

from gougi.core import traces, worker
from tests.test_worker import FakeLanes, FakeTransport, WorkerTestBase


class TraceAppendTest(WorkerTestBase):
    def test_successful_turn_writes_started_usage_finished(self):
        self.assertTrue(worker.run_once(self.store, FakeLanes(),
                                        FakeTransport()))
        tl = traces.timeline_for(self.store.db_path, self.dispatch_id)
        kinds = [e.event_type for e in tl.events]
        self.assertEqual(["message", "usage", "message"], kinds)
        self.assertEqual("started", tl.events[0].payload["kind"])
        self.assertEqual("lane_finished", tl.events[2].payload["kind"])
        self.assertEqual(1, len(tl.model_usage))
        self.assertEqual("mock", tl.model_usage[0]["model_used"])
        self.assertEqual(3, tl.model_usage[0]["tokens_in"])
        self.assertEqual(5, tl.model_usage[0]["tokens_out"])
        self.assertIsNotNone(tl.duration_s)
        self.assertGreaterEqual(tl.duration_s, 0)

    def test_failed_turn_writes_a_failure_trace(self):
        lanes = FakeLanes(error=RuntimeError("boom"))
        self.assertTrue(worker.run_once(self.store, lanes, FakeTransport()))
        tl = traces.timeline_for(self.store.db_path, self.dispatch_id)
        kinds = [e.payload.get("kind") for e in tl.events
                 if e.event_type == "message"]
        self.assertIn("started", kinds)
        self.assertIn("failed", kinds)


if __name__ == "__main__":
    unittest.main()
