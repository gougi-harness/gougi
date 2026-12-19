# SPDX-License-Identifier: Apache-2.0
import contextlib
import io
import json
import os
import tempfile
import unittest
from pathlib import Path

from gougi.cli import STARTER_CONFIG, main
from gougi.core import seats
from gougi.team import Team, build_provider
from tests import SEAT_IDS


class _RestoreGlobals(unittest.TestCase):
    def setUp(self):
        self._ws = os.environ.get("GOUGI_WORKSPACE")

    def tearDown(self):
        seats.configure({seat: {"aliases": [],
                                "chunk_dispatch": 5 if seat == "seat-i" else None,
                                "integrator_ok": seat not in (
                                    "seat-i", "seat-m", "valve", "main")}
                         for seat in SEAT_IDS})
        if self._ws is None:
            os.environ.pop("GOUGI_WORKSPACE", None)
        else:
            os.environ["GOUGI_WORKSPACE"] = self._ws


class TestTeamValidation(_RestoreGlobals):
    def test_lane_key_rejected_with_hint(self):
        with self.assertRaisesRegex(ValueError, "'lane' is not supported"):
            build_provider({"lane": "openai-compat"})

    def test_unknown_provider_rejected(self):
        with self.assertRaisesRegex(ValueError, "unknown provider 'nope'"):
            build_provider({"provider": "nope"})

    def test_unknown_seat_rejected(self):
        with tempfile.TemporaryDirectory() as td:
            team = Team({"seats": {"planner": {"provider": "mock"}}},
                        workspace=td)
            with self.assertRaisesRegex(ValueError, "unknown seat 'missing'"):
                team.run_assignment("missing", "task")

    def test_starter_config_providers_explicit(self):
        for spec in STARTER_CONFIG["seats"].values():
            self.assertEqual(spec.get("provider"), "mock")


class TestCliTeam(_RestoreGlobals):
    def _config(self, td, workspace=None):
        cfg = {"seats": {"planner": {"provider": "mock", "reply": "ok"}}}
        if workspace is not None:
            cfg["workspace"] = workspace
        path = Path(td) / "gougi.json"
        path.write_text(json.dumps(cfg), encoding="utf-8")
        return str(path)

    def test_assignment_without_colon_is_usage_error(self):
        with tempfile.TemporaryDirectory() as td:
            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                rc = main(["team", "--config", self._config(td),
                           "--workspace", td, "planner"])
            self.assertEqual(rc, 2)
            self.assertIn("expected seat:task", err.getvalue())

    def test_config_workspace_respected(self):
        with tempfile.TemporaryDirectory() as td:
            ws = str(Path(td) / "work")
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                rc = main(["team", "--config", self._config(td, ws),
                           "planner:write-a-plan"])
            self.assertEqual(rc, 0)
            self.assertTrue((Path(ws) / "planner.md").exists())

    def test_init_existing_file_error_goes_to_stderr(self):
        with tempfile.TemporaryDirectory() as td:
            path = str(Path(td) / "gougi.json")
            self.assertEqual(main(["init", "--path", path]), 0)
            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                rc = main(["init", "--path", path])
            self.assertEqual(rc, 1)
            self.assertIn("already exists", err.getvalue())


if __name__ == "__main__":
    unittest.main()
