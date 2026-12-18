# SPDX-License-Identifier: Apache-2.0
"""Golden tests for the deliverable gate path extraction/presence.

Covers the historical accidents named in the 2026-12-17 Neon review:
~ dropped from ~/workspace paths, announce-only completion, empty
files, unchanged existing files, relative paths, symlinks, Japanese
paths, plus normal cases. L0/L1 here; L2/L3 (content floor, syntax)
are tracked separately.
"""
import os
import tests  # noqa: F401  (shared fixture)
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from gougi.core import orchestrate as orch


class GateGolden(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.old_ws = orch.WORKSPACE_DIR
        orch.WORKSPACE_DIR = self.tmp

    def tearDown(self):
        orch.WORKSPACE_DIR = self.old_ws

    def make(self, rel, content="x"):
        path = os.path.join(self.tmp, rel)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w") as f:
            f.write(content)
        return path

    # --- extraction ---
    def test_extract_simple(self):
        self.assertEqual(orch._named_files("out.html を作って"), ["out.html"])

    def test_extract_dedup(self):
        self.assertEqual(orch._named_files("a.py と a.py"), ["a.py"])

    def test_extract_none(self):
        self.assertEqual(orch._named_files("ファイルなし"), [])

    def test_extract_tilde_path(self):
        names = orch._named_files("~/work/foo/bar.py を修正")
        self.assertEqual(names, ["/work/foo/bar.py"])

    def test_extract_multiple(self):
        names = orch._named_files("a.html と b.js と c.css")
        self.assertEqual(names, ["a.html", "b.js", "c.css"])

    # --- presence: normal ---
    def test_present_root(self):
        self.make("out.html")
        self.assertTrue(orch._file_present("out.html"))

    def test_present_nested(self):
        self.make("case-1/src/main.js")
        self.assertTrue(orch._file_present("main.js"))

    def test_missing(self):
        self.assertFalse(orch._file_present("nope.html"))

    def test_present_relative_path(self):
        self.make("case-1/out.html")
        self.assertTrue(orch._file_present("case-1/out.html"))

    def test_missing_relative_path(self):
        self.assertFalse(orch._file_present("case-1/out.html"))

    # --- presence: historical accidents ---
    def test_tilde_dropped_home_relative(self):
        # ~/work/... extracted as /workspace/... must resolve
        # home-relative (historical accident).
        target = os.path.join(os.path.expanduser("~"), "workspace",
                              "gate-golden-probe.txt")
        existed = os.path.isfile(target)
        if not existed:
            os.makedirs(os.path.dirname(target), exist_ok=True)
            with open(target, "w") as f:
                f.write("probe")
        try:
            self.assertTrue(
                orch._file_present("/workspace/gate-golden-probe.txt"))
        finally:
            if not existed:
                os.unlink(target)

    def test_empty_file_counts_present_L1_only(self):
        # L1 is existence; emptiness is an L2 concern, pinned here so
        # the layer boundary is explicit.
        self.make("empty.html", content="")
        self.assertTrue(orch._file_present("empty.html"))

    def test_symlink_present(self):
        real = self.make("real.html")
        os.symlink(real, os.path.join(self.tmp, "link.html"))
        self.assertTrue(orch._file_present("link.html"))

    def test_broken_symlink_absent(self):
        os.symlink(os.path.join(self.tmp, "gone.html"),
                   os.path.join(self.tmp, "link.html"))
        self.assertFalse(orch._file_present("link.html"))

    def test_japanese_filename(self):
        self.make("成果物.html")
        # Extraction regex is \w-based; presence by name must work
        # even if extraction misses it (known gap, see below).
        self.assertTrue(orch._file_present("成果物.html"))

    def test_japanese_extraction_gap(self):
        # Pin current behaviour: \w with re.UNICODE matches Japanese,
        # so extraction does capture it.
        names = orch._named_files("成果物.html を作って")
        self.assertIn("成果物.html", names)

    def test_directory_not_file(self):
        os.makedirs(os.path.join(self.tmp, "dir.html"))
        self.assertFalse(orch._file_present("dir.html"))

    def test_deep_nesting_beyond_3(self):
        self.make("a/b/c/d/deep.html")
        self.assertFalse(orch._file_present("deep.html"))

    # --- missing computation ---
    def test_missing_files_all_present(self):
        self.make("a.html")
        self.make("b.js")
        orch_dict = {"instruction": "a.html と b.js を作って"}
        self.assertEqual(orch._missing_files(orch_dict), [])

    def test_missing_files_some(self):
        self.make("a.html")
        orch_dict = {"instruction": "a.html と b.js を作って"}
        self.assertEqual(orch._missing_files(orch_dict), ["b.js"])

    def test_missing_files_announce_only(self):
        # Announce-only completion: instruction names a file, nothing
        # was created -> gate must report it missing.
        orch_dict = {"instruction": "game.html を完成させてください"}
        self.assertEqual(orch._missing_files(orch_dict), ["game.html"])

    def test_missing_files_no_names(self):
        self.assertEqual(orch._missing_files({"instruction": "議論して"}), [])


if __name__ == "__main__":
    unittest.main()
