# SPDX-License-Identifier: Apache-2.0
import unittest
import tests  # noqa: F401  (shared fixture)

import gougi


class SmokeTest(unittest.TestCase):
    def test_version(self) -> None:
        self.assertTrue(gougi.__version__)


if __name__ == "__main__":
    unittest.main()
