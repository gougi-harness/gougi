# SPDX-License-Identifier: Apache-2.0
import unittest
import tests  # noqa: F401  (shared fixture)

from gougi.core import fallback, progress_guard
from gougi.core.errors import (PermanentLaneError, QuotaError)
from gougi.providers.mock import MockProvider
from gougi.sandbox import bwrap


class FallbackTest(unittest.TestCase):
    def test_quota_walks_chain(self) -> None:
        a = MockProvider([QuotaError("429")])
        b = MockProvider(["ok"])
        provider, text = fallback.run_chain([a, b], "hi")
        self.assertIs(provider, b)
        self.assertEqual(text, "ok")

    def test_permanent_surfaces(self) -> None:
        a = MockProvider([PermanentLaneError("model not found")])
        b = MockProvider(["ok"])
        with self.assertRaises(PermanentLaneError):
            fallback.run_chain([a, b], "hi")

    def test_classify_404_model_not_found_is_permanent(self) -> None:
        err = fallback.classify_http(404, '{"error":"model not found"}')
        self.assertIsInstance(err, PermanentLaneError)


class SandboxTest(unittest.TestCase):
    def test_fail_closed_without_profile(self) -> None:
        with self.assertRaises(bwrap.SandboxUnavailable):
            bwrap.run(["/bin/true"])

    def test_args_hardened_and_secret_free(self) -> None:
        profile = bwrap.SandboxProfile(writable_dir="/tmp", home="/tmp")
        try:
            args = bwrap.build_args(
                profile, environ={"PATH": "/usr/bin",
                                  "CANARY_SECRET": "canary-value-123"})
        except bwrap.SandboxUnavailable:
            self.skipTest("bwrap not installed")
        for flag in ("--clearenv", "--unshare-pid", "--unshare-ipc",
                     "--unshare-net"):
            self.assertIn(flag, args)
        self.assertNotIn("canary-value-123", " ".join(args))
        self.assertEqual(args[-1], "--")


class EffortTest(unittest.TestCase):
    def test_lowered_effort(self) -> None:
        self.assertEqual(progress_guard.lowered_effort("high", 1), "high")
        self.assertEqual(progress_guard.lowered_effort("high", 2), "medium")
        self.assertEqual(progress_guard.lowered_effort("high", 9), "low")
        self.assertIsNone(progress_guard.lowered_effort(None, 3))


if __name__ == "__main__":
    unittest.main()
