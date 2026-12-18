# SPDX-License-Identifier: Apache-2.0
import tempfile
import tests  # noqa: F401  (shared fixture)
import unittest
from pathlib import Path

from gougi.team import Team


class TeamTest(unittest.TestCase):
    def test_mock_team_case(self):
        with tempfile.TemporaryDirectory() as tmp:
            team = Team({"seats": {
                "planner": {"provider": "mock", "reply": "# Plan\n\nSteps.\n"},
                "builder": {"provider": "mock", "reply": "# Result\n\nDone.\n"},
            }}, workspace=tmp)
            outcome = team.run_case("c1", [
                {"seat": "planner", "task": "plan", "output": "plan.md"},
                {"seat": "builder", "task": "build", "output": "result.md"},
            ])
            self.assertEqual(0, outcome["invariant_violations"])
            self.assertTrue(all(r["gate_ok"] for r in outcome["results"]))
            self.assertTrue((Path(tmp) / "plan.md").exists())


if __name__ == "__main__":
    unittest.main()
