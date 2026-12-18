# SPDX-License-Identifier: Apache-2.0
"""Neon priority-1 remainder: stall triggers, handoff_state, gate L2/L3.

Covers the 2026-12-17 Neon review question 1 sections 1-3 pieces
that were not yet implemented: Read-streak trigger, THINKING_TIMEOUT_CUT
classification + degrade policy, <=2 KB handoff_state, and deliverable
gate L2 (content floor / stub) + L3 (lightweight syntax).
"""
import os
import tests  # noqa: F401  (shared fixture)
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from gougi.core import deliverable_gate as gate
from gougi.core import progress_guard as pg


def read_line(path):
    return "%s を読んでいます" % path


def write_line(path):
    return "%s を書いています" % path


def cmd_line(cmd):
    return "コマンドを実行しています：" + cmd


class ClassifyToolLineTest(unittest.TestCase):
    def test_read_write_edit_lines(self):
        self.assertEqual(pg.classify_tool_line(read_line("a.py")), "read")
        self.assertEqual(pg.classify_tool_line(write_line("a.py")),
                         "mutation")
        self.assertEqual(
            pg.classify_tool_line("a.py を編集しています"), "mutation")

    def test_read_commands(self):
        for cmd in ("cat a.py", "rg -n foo harness/", "ls -la",
                    "git status", "git diff HEAD", "grep -rn x . | head",
                    "find . -name '*.py'", "wc -l a.py", "echo hi"):
            self.assertEqual(pg.classify_tool_line(cmd_line(cmd)), "read",
                             cmd)

    def test_mutation_commands(self):
        for cmd in ("sed -i s/a/b/ a.py", "mkdir -p out", "rm x.tmp",
                    "echo hi > out.txt", "cat a.py >> b.py",
                    "git commit -m x", "pip install foo",
                    "python3 -m py_compile a.py",
                    "python3 -m unittest tests.test_x",
                    "find . -name '*.tmp' -delete"):
            self.assertEqual(pg.classify_tool_line(cmd_line(cmd)),
                             "mutation", cmd)

    def test_redirect_to_devnull_is_not_mutation(self):
        self.assertEqual(
            pg.classify_tool_line(cmd_line("rg foo . 2>/dev/null")),
            "read")

    def test_unknown_command_is_exec(self):
        self.assertEqual(
            pg.classify_tool_line(cmd_line("some-custom-tool --go")),
            "exec")

    def test_tool_name_lines(self):
        self.assertEqual(
            pg.classify_tool_line("ツール（Read）を実行しています"), "read")
        self.assertEqual(
            pg.classify_tool_line("ツール（Write）を実行しています"),
            "mutation")
        self.assertEqual(
            pg.classify_tool_line("ツール（Bash）を実行しています"), "exec")

    def test_other_lines(self):
        for line in ("ステップ：調査", "（失敗）timeout", "考え中です", ""):
            self.assertEqual(pg.classify_tool_line(line), "other", line)


class ReadStreakTest(unittest.TestCase):
    def test_twelve_reads_trigger(self):
        lines = [read_line("f%d.py" % i) for i in range(12)]
        verdict = pg.evaluate_tool_lines(lines)
        self.assertTrue(verdict["trigger"])
        self.assertEqual(verdict["read_streak"], 12)

    def test_eleven_reads_do_not_trigger(self):
        lines = [read_line("f%d.py" % i) for i in range(11)]
        self.assertFalse(pg.evaluate_tool_lines(lines)["trigger"])

    def test_mutation_resets_streak(self):
        lines = ([read_line("a.py")] * 11 + [write_line("out.py")]
                 + [read_line("b.py")] * 11)
        verdict = pg.evaluate_tool_lines(lines)
        self.assertFalse(verdict["trigger"])
        self.assertEqual(verdict["read_streak"], 11)

    def test_test_run_resets_streak(self):
        lines = ([read_line("a.py")] * 12
                 + [cmd_line("python3 -m unittest tests.test_x")])
        self.assertEqual(pg.read_streak(lines), 0)

    def test_thinking_lines_neither_count_nor_reset(self):
        lines = []
        for i in range(12):
            lines.append("思考テキスト %d" % i)
            lines.append(read_line("f%d.py" % i))
        self.assertTrue(pg.evaluate_tool_lines(lines)["trigger"])

    def test_read_commands_count_toward_streak(self):
        lines = [cmd_line("cat f%d.py" % i) for i in range(12)]
        self.assertTrue(pg.evaluate_tool_lines(lines)["trigger"])


class ThinkingTimeoutCutTest(unittest.TestCase):
    def test_classifies_at_threshold(self):
        self.assertEqual(
            pg.classify_attempt(180, True, 0, 0), "THINKING_TIMEOUT_CUT")
        self.assertEqual(
            pg.classify_attempt(270, True, 0, 0), "THINKING_TIMEOUT_CUT")

    def test_below_threshold_or_with_output_does_not_classify(self):
        self.assertIsNone(pg.classify_attempt(179, True, 0, 0))
        self.assertIsNone(pg.classify_attempt(270, False, 0, 0))
        self.assertIsNone(pg.classify_attempt(270, True, 10, 0))
        self.assertIsNone(pg.classify_attempt(270, True, 0, 1))

    def test_stream_cut_error_patterns(self):
        for text in ("stream_truncated", "Stream cut by upstream",
                     "incomplete stream", "ストリーム切断"):
            self.assertTrue(pg.is_stream_cut_error(text), text)
        for text in ("quota exhausted", "HTTP 429", "syntax error"):
            self.assertFalse(pg.is_stream_cut_error(text), text)

    def test_degrade_policy(self):
        self.assertIsNone(pg.degrade_action(0))
        self.assertEqual(pg.degrade_action(1), "retry_same")
        self.assertEqual(pg.degrade_action(2), "degrade")
        self.assertEqual(pg.degrade_action(3), "degrade")


class HandoffStateTest(unittest.TestCase):
    def test_structure_and_cap(self):
        lines = ([read_line("/very/long/path/to/file_%d.py" % i)
                  for i in range(40)]
                 + [write_line("out_%d.py" % i) for i in range(20)])
        state = pg.build_handoff_state(
            lines,
            failed_reasons=["THINKING_TIMEOUT_CUT: stream_truncated"])
        self.assertLessEqual(pg.handoff_state_bytes(state), 2048)
        self.assertIn("confirmed_files_read", state)
        self.assertIn("files_written", state)
        self.assertEqual(
            state["failed_attempts"][0]["do_not_repeat"],
            "全設計と実装の一括生成")
        self.assertTrue(state["next_atomic_action"])

    def test_dedupe_and_next_action(self):
        lines = [read_line("a.py"), read_line("a.py"), read_line("b.py")]
        state = pg.build_handoff_state(lines)
        paths = [e["path"] for e in state["confirmed_files_read"]]
        self.assertEqual(paths, ["a.py", "b.py"])
        self.assertIn("write", state["next_atomic_action"])

    def test_render_contains_json(self):
        state = pg.build_handoff_state([read_line("a.py")])
        rendered = pg.render_handoff_state(state)
        self.assertIn("handoff_state", rendered)
        self.assertIn("a.py", rendered)


class GateL2L3Test(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()

    def make(self, rel, content):
        path = os.path.join(self.tmp, rel)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(content)
        return path

    def test_l2_empty_and_whitespace(self):
        self.assertFalse(gate.check_content_floor(
            self.make("a.md", ""))[0])
        self.assertFalse(gate.check_content_floor(
            self.make("b.md", "   \n\n  "))[0])

    def test_l2_stub_only(self):
        self.assertFalse(gate.check_content_floor(
            self.make("a.py", "# TODO\npass\n"))[0])
        self.assertFalse(gate.check_content_floor(
            self.make("b.md", "TODO\n"))[0])

    def test_l2_real_content_passes(self):
        self.assertTrue(gate.check_content_floor(
            self.make("a.py", "# TODO: refine\nx = 1\n"))[0])
        self.assertTrue(gate.check_content_floor(
            self.make("b.md", "結論: 42 です。\n"))[0])

    def test_l2_min_bytes_floor(self):
        path = self.make("a.txt", "short")
        self.assertFalse(
            gate.check_content_floor(path, min_bytes=16)[0])
        self.assertTrue(gate.check_content_floor(path, min_bytes=1)[0])

    def test_l3_python_syntax(self):
        self.assertTrue(gate.check_syntax(
            self.make("ok.py", "x = 1\n"))[0])
        ok, reason = gate.check_syntax(self.make("bad.py", "def broken(:\n"))
        self.assertFalse(ok)
        self.assertTrue(reason.startswith("syntax"))

    def test_l3_json_syntax(self):
        self.assertTrue(gate.check_syntax(
            self.make("ok.json", '{"a": 1}'))[0])
        self.assertFalse(gate.check_syntax(
            self.make("bad.json", "{not json"))[0])

    def test_l3_shell_syntax(self):
        self.assertTrue(gate.check_syntax(
            self.make("ok.sh", "echo hello\n"))[0])
        self.assertFalse(gate.check_syntax(
            self.make("bad.sh", "if then fi\n"))[0])

    def test_l3_unknown_extension_passes(self):
        self.assertTrue(gate.check_syntax(
            self.make("a.song", "whatever (\n"))[0])

    def test_verify_required_files_layers(self):
        self.make("good.py", "x = 1\n")
        self.make("stub.py", "pass\n")
        self.make("bad.py", "def broken(:\n")
        result = gate.verify_required_files(
            ["good.py", "stub.py", "bad.py", "gone.py"],
            workspace_dir=self.tmp, workspace_root=self.tmp)
        self.assertFalse(result["ok"])
        self.assertEqual(result["present"], ["good.py"])
        self.assertEqual(
            sorted(result["missing"]), ["bad.py", "gone.py", "stub.py"])
        layers = {i["name"]: i["layer"] for i in result["invalid"]}
        self.assertEqual(layers, {"stub.py": "L2", "bad.py": "L3"})

    def test_invalid_files_named_in_instruction(self):
        self.make("stub.py", "# TODO\n")
        self.make("good.py", "x = 1\n")
        invalid = gate.invalid_files(
            {"instruction": "stub.py と good.py と gone.py を作って"},
            workspace_dir=self.tmp)
        self.assertEqual([i["name"] for i in invalid], ["stub.py"])
        self.assertEqual(invalid[0]["layer"], "L2")


if __name__ == "__main__":
    unittest.main()


class WorkerGuardWiringTest(unittest.TestCase):
    """worker._note_attempt_outcome against a real (temp) Store."""

    def setUp(self):
        from types import SimpleNamespace
        from gougi.core.store import Store, now_iso
        self.tmp = tempfile.mkdtemp()
        self.store = Store(os.path.join(self.tmp, "gougi.db"))
        with self.store.transaction() as cur:
            cur.execute(
                "INSERT INTO jobs (id, dispatch_id, job_type, status,"
                " attempts, max_attempts, created_at, updated_at)"
                " VALUES ('job1','disp1','turn','RUNNING',2,2,?,?)",
                (now_iso(), now_iso()))
        self.job = SimpleNamespace(id="job1", dispatch_id="disp1",
                                   lease_epoch=1)

    def max_attempts(self):
        return self.store.scalar(
            "SELECT max_attempts FROM jobs WHERE id='job1'")[0]

    def test_second_cut_grants_one_degrade_attempt(self):
        from gougi.core import worker
        exc = RuntimeError("stream_truncated")
        klass = worker._note_attempt_outcome(
            self.store, self.job, [], 270.0, exc)
        self.assertEqual(klass, "THINKING_TIMEOUT_CUT")
        self.assertEqual(self.max_attempts(), 2)  # retry_same: no grant
        klass = worker._note_attempt_outcome(
            self.store, self.job, [], 270.0, exc)
        self.assertEqual(klass, "THINKING_TIMEOUT_CUT")
        self.assertEqual(self.max_attempts(), 3)  # degrade: +1 attempt
        # Third cut: no further grants.
        worker._note_attempt_outcome(self.store, self.job, [], 270.0, exc)
        self.assertEqual(self.max_attempts(), 3)
        # Degrade instruction armed exactly once.
        snapshot = {"instruction": "do it"}
        worker._inject_degrade(self.store, self.job, snapshot)
        self.assertIn("縮退フェーズ", snapshot["instruction"])
        snapshot2 = {"instruction": "do it"}
        worker._inject_degrade(self.store, self.job, snapshot2)
        self.assertEqual(snapshot2["instruction"], "do it")

    def test_read_streak_records_event_once_per_hour(self):
        from gougi.core import worker
        lines = [read_line("f%d.py" % i) for i in range(12)]
        worker._note_attempt_outcome(self.store, self.job, lines, 10.0,
                                     None)
        worker._note_attempt_outcome(self.store, self.job, lines, 10.0,
                                     None)
        count = self.store.scalar(
            "SELECT COUNT(*) FROM events WHERE kind='stall_trigger'")[0]
        self.assertEqual(count, 1)

    def test_success_resets_cut_counter(self):
        from gougi.core import worker
        exc = RuntimeError("stream_truncated")
        worker._note_attempt_outcome(self.store, self.job, [], 270.0, exc)
        worker._note_attempt_outcome(self.store, self.job, [], 10.0, None)
        worker._note_attempt_outcome(self.store, self.job, [], 270.0, exc)
        # Counter restarted: this is cut #1 again, no degrade grant.
        self.assertEqual(self.max_attempts(), 2)
