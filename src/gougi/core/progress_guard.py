# SPDX-License-Identifier: Apache-2.0
"""Progress guard: Neon priority-1 stall triggers + handoff_state.

Implements the remaining pieces of the 2026-12-17 Neon review
(question 1, sections 1-2) that the existing mechanisms do not cover:

- Existing: no-event stagnation (orchestrate._is_stagnant, 90 min),
  queued-job watch (control.watch_stagnation), leg-cycle watcher
  (6+ leg starts over 30+ min, notify at most once per hour per
  case+cause). Total-elapsed-time stall judgement was explicitly
  rejected by the user (2026-12-15) and is NOT reintroduced here.
- Added trigger (a): READ_STREAK_LIMIT consecutive Read-class tool
  events since the last State Mutation (file write/edit, patch,
  test run, or any other Exec-class command).
- Added trigger (b): THINKING_TIMEOUT_CUT classification
  (>=180 s, stream cut, zero visible chars, zero tool calls).
  Same-condition retry is allowed once; a second consecutive cut
  moves to the degrade phase (split plan/write turns, compressed
  handoff). Effort lowering needs a lanes.py hook and is left to
  that lane; the degrade instruction here covers steps 2-3.
- handoff_state: structured <=2 KB replacement for replaying the
  raw trace tail into the next attempt (worker._inject_handover).

This module is pure logic over trace lines / attempt facts so it can
be unit-tested without a DB. Wiring lives in harness.worker.
"""
import json
import re

READ_STREAK_LIMIT = 12
THINKING_CUT_MIN_SECS = 180.0
HANDOFF_MAX_BYTES = 2048

# --------------------------------------------------------------------------
# Tool-line classification
#
# Trace lines are the human-readable strings lanes.py emits through the
# trace callback, e.g.:
#   "<path> を読んでいます" / "<path> を書いています" / "<path> を編集しています"
#   "コマンドを実行しています：<cmd>" / "ツール（Read）を実行しています"
#   "ステップ：<name>" / "（失敗）..." / thinking text
# Classes: "read" | "mutation" | "exec" | "other".
# "mutation" and "exec" both count as State Mutation for the streak
# (an unknown command may change state; treating it as a reset is the
# conservative direction against false stall alarms on research turns).
# --------------------------------------------------------------------------

_READ_CMDS = {
    "cat", "rg", "grep", "egrep", "fgrep", "ls", "head", "tail", "wc",
    "stat", "file", "du", "df", "ps", "date", "echo", "printf", "pwd",
    "which", "type", "env", "printenv", "less", "more", "diff", "cmp",
    "md5sum", "sha256sum", "readlink", "realpath", "basename", "dirname",
    "sort", "uniq", "cut", "tr", "awk", "jq", "column", "nl", "od",
    "xxd", "strings", "tree", "id", "whoami", "hostname", "uname",
}
_MUTATION_CMDS = {
    "mkdir", "rm", "rmdir", "mv", "cp", "touch", "chmod", "chown", "ln",
    "dd", "install", "tee", "patch", "make", "cmake", "ninja", "ffmpeg",
    "convert", "magick", "blender", "zip", "unzip", "tar", "gzip",
    "gunzip", "sqlite3",
}
_TEST_MARKERS = (
    "pytest", "unittest", "py_compile", "bash -n", "sh -n",
    "node --check", "npm test", "cargo test", "go test",
)
_GIT_READ = {"status", "log", "diff", "show", "branch", "remote",
             "rev-parse"}
_GIT_MUTATION = {
    "add", "commit", "checkout", "switch", "apply", "merge", "rebase",
    "reset", "stash", "push", "pull", "fetch", "clone", "init", "rm",
    "mv", "restore", "cherry-pick",
}
_TOOL_NAME_CLASS = {
    "Read": "read", "Grep": "read", "Glob": "read", "LS": "read",
    "NotebookRead": "read", "WebFetch": "read", "WebSearch": "read",
    "Write": "mutation", "Edit": "mutation", "MultiEdit": "mutation",
    "NotebookEdit": "mutation",
}
_REDIRECT_RE = re.compile(r"(?<![0-9&])>>?\s*(?!/dev/null\b|&)[^\s|;&]+")
_SEGMENT_SPLIT_RE = re.compile(r"\|\||&&|;|\|")
_WRAPPER_RE = re.compile(
    r"^(?:[A-Za-z_][A-Za-z0-9_]*=\S+\s+|sudo\s+|"
    r"timeout\s+(?:-\S+\s+)*\d+(?:\.\d+)?[smh]?\s+|"
    r"nice\s+(?:-n\s+\d+\s+)?|command\s+)")


def _classify_segment(segment):
    seg = segment.strip()
    if not seg:
        return "other"
    while True:
        m = _WRAPPER_RE.match(seg)
        if not m:
            break
        seg = seg[m.end():].lstrip()
    if not seg:
        return "other"
    if _REDIRECT_RE.search(seg):
        return "mutation"
    tokens = seg.split()
    cmd = tokens[0].rsplit("/", 1)[-1]
    if cmd in ("sed", "perl") and any(
            t == "-i" or t.startswith("-i") for t in tokens[1:]):
        return "mutation"
    if cmd == "find":
        if any(t in ("-delete", "-exec", "-execdir") for t in tokens):
            return "mutation"
        return "read"
    if cmd == "git":
        sub = next((t for t in tokens[1:] if not t.startswith("-")), "")
        if sub in _GIT_READ:
            return "read"
        if sub in _GIT_MUTATION:
            return "mutation"
        return "exec"
    if cmd in ("pip", "pip3", "npm", "yarn", "pnpm", "apt", "apt-get",
               "brew", "uv", "uvx"):
        if any(t in ("install", "add", "remove", "uninstall", "update",
                     "upgrade") for t in tokens[1:]):
            return "mutation"
        return "exec"
    if cmd in _MUTATION_CMDS:
        return "mutation"
    if cmd in _READ_CMDS:
        return "read"
    return "exec"


def classify_command(command):
    """Classify a shell command string: read | mutation | exec."""
    text = str(command or "").strip()
    if not text:
        return "other"
    lowered = text.lower()
    if any(marker in lowered for marker in _TEST_MARKERS):
        # A test/compile run is a State Mutation signal (test-result
        # change), per the Neon definition.
        return "mutation"
    classes = [_classify_segment(s) for s in _SEGMENT_SPLIT_RE.split(text)]
    if "mutation" in classes:
        return "mutation"
    if classes and all(c in ("read", "other") for c in classes):
        return "read"
    return "exec"


def classify_tool_line(line):
    """Classify one trace line: read | mutation | exec | other."""
    text = str(line or "").strip()
    if not text:
        return "other"
    if text.endswith("を書いています") or text.endswith("を編集しています"):
        return "mutation"
    if text.endswith("を読んでいます"):
        return "read"
    for prefix in ("コマンドを実行しています：", "コマンドを実行しています:"):
        if text.startswith(prefix):
            return classify_command(text[len(prefix):])
    if text == "コマンドを実行しています":
        return "exec"
    m = re.match(r"ツール（([^）]+)）を実行しています", text)
    if m:
        return _TOOL_NAME_CLASS.get(m.group(1).strip(), "exec")
    return "other"


def read_streak(lines):
    """Read-class tool events since the last State Mutation.

    "other" lines (thinking, step labels, failures) neither count
    nor reset: the trigger is about tool behaviour, not chatter.
    """
    streak = 0
    for line in lines or []:
        cls = classify_tool_line(line)
        if cls == "read":
            streak += 1
        elif cls in ("mutation", "exec"):
            streak = 0
    return streak


def evaluate_tool_lines(lines, limit=READ_STREAK_LIMIT):
    """Trigger (a): Read-only streak since last State Mutation."""
    streak = read_streak(lines)
    return {
        "trigger": streak >= int(limit),
        "reason": "read_streak" if streak >= int(limit) else "",
        "read_streak": streak,
        "limit": int(limit),
    }


# --------------------------------------------------------------------------
# Trigger (b): THINKING_TIMEOUT_CUT
# --------------------------------------------------------------------------

_STREAM_CUT_RE = re.compile(
    r"stream_truncated|stream[ _-]?cut|truncated stream|"
    r"incomplete stream|stream (?:ended|closed) (?:early|prematurely)|"
    r"connection (?:reset|closed) (?:by peer|mid)|"
    r"ストリーム切断|途中切断",
    re.IGNORECASE,
)


def is_stream_cut_error(text):
    return bool(_STREAM_CUT_RE.search(str(text or "")))


def classify_attempt(duration_s, stream_cut, visible_chars, tool_calls):
    """Return 'THINKING_TIMEOUT_CUT' or None (Neon thresholds verbatim)."""
    if (float(duration_s or 0) >= THINKING_CUT_MIN_SECS
            and stream_cut
            and int(visible_chars or 0) == 0
            and int(tool_calls or 0) == 0):
        return "THINKING_TIMEOUT_CUT"
    return None


def degrade_action(consecutive_cuts):
    """Retry policy after THINKING_TIMEOUT_CUTs.

    1 cut  -> one same-condition retry ("retry_same").
    2+     -> degrade phase ("degrade"): split plan/write turns and
              hand over via handoff_state instead of full history.
    """
    cuts = int(consecutive_cuts or 0)
    if cuts <= 0:
        return None
    if cuts == 1:
        return "retry_same"
    return "degrade"


DEGRADE_INSTRUCTION = (
    "\n\n【縮退フェーズ（THINKING_TIMEOUT_CUT 2回連続）】\n"
    "前回・前々回とも、可視出力・ツール呼び出しゼロのまま長時間思考で"
    "ストリームが切断されました。設計と書き出しを分離してください:\n"
    "1. まず10行以内の変更計画だけを確定する（この段階で長考しない）。\n"
    "2. 次に計画に沿って最小の1ファイル（骨格・関数シグネチャ程度、"
    "目安30〜100行）を write する。全文一括生成は禁止。\n"
    "3. 骨格が書けたら、残りを小さな単位で追記していく。\n"
    "引き継ぎは handoff_state の確定観測だけを根拠にし、"
    "failed_attempts の do_not_repeat を繰り返さないこと。"
)


# --------------------------------------------------------------------------
# handoff_state (<=2 KB structured handover)
# --------------------------------------------------------------------------

_READ_PATH_RE = re.compile(r"^(.+?)\s*を読んでいます$")
_WRITE_PATH_RE = re.compile(r"^(.+?)\s*を(?:書いています|編集しています)$")


def _dedupe_keep_last(items, limit):
    seen = []
    for item in items:
        if item in seen:
            seen.remove(item)
        seen.append(item)
    return seen[-limit:] if limit else seen


def _encode(state):
    return json.dumps(state, ensure_ascii=False,
                      separators=(",", ":")).encode("utf-8")


def build_handoff_state(lines, failed_reasons=(), next_action=None,
                        max_bytes=HANDOFF_MAX_BYTES):
    """Build the <=2 KB handoff_state dict from trace lines.

    Only confirmed observations cross the boundary: files actually
    read/written (from tool lines), failure reasons, and one atomic
    next action. The cut stream itself is never carried over.
    """
    read_paths, written_paths = [], []
    for line in lines or []:
        text = str(line or "").strip()
        m = _READ_PATH_RE.match(text)
        if m:
            read_paths.append(m.group(1).strip())
            continue
        m = _WRITE_PATH_RE.match(text)
        if m:
            written_paths.append(m.group(1).strip())
    failed = []
    for reason in failed_reasons or []:
        text = str(reason or "").strip()
        if not text:
            continue
        entry = {"reason": text[:160]}
        if "THINKING_TIMEOUT_CUT" in text:
            entry["do_not_repeat"] = "全設計と実装の一括生成"
        failed.append(entry)
    if not next_action:
        if written_paths:
            next_action = "書きかけの成果物を完成させ、検証結果を残す"
        elif read_paths:
            next_action = "まず最小の1ファイル（骨格）だけを write する"
        else:
            next_action = "対象ファイルを確認し、最小の1ファイルから書く"
    state = {
        "confirmed_files_read": [
            {"path": p, "key_facts": ""}
            for p in _dedupe_keep_last(read_paths, 12)
        ],
        "files_written": _dedupe_keep_last(written_paths, 12),
        "failed_attempts": failed[-4:],
        "next_atomic_action": str(next_action)[:200],
    }
    # Enforce the byte cap by shedding oldest observations first.
    while len(_encode(state)) > int(max_bytes):
        if len(state["confirmed_files_read"]) > 1:
            state["confirmed_files_read"].pop(0)
        elif len(state["files_written"]) > 1:
            state["files_written"].pop(0)
        elif len(state["failed_attempts"]) > 1:
            state["failed_attempts"].pop(0)
        elif state["confirmed_files_read"]:
            state["confirmed_files_read"].pop(0)
        elif state["files_written"]:
            state["files_written"].pop(0)
        else:
            state["next_atomic_action"] = state["next_atomic_action"][:80]
            break
    return state


def handoff_state_bytes(state):
    return len(_encode(state))


def render_handoff_state(state):
    """Instruction suffix carrying the handoff_state to the next attempt."""
    return (
        "\n\n【前任者の引き継ぎ（handoff_state）】\n"
        + json.dumps(state, ensure_ascii=False, indent=1)
        + "\n（確定観測は上記のみ。next_atomic_action から続きを"
          "行ってください）"
    )


_EFFORT_LADDER = ("max", "high", "medium", "low")


def lowered_effort(effort, consecutive_cuts):
    """Effort for the next attempt after THINKING_TIMEOUT_CUTs.

    One cut retries at the same effort; from the second cut the
    effort drops one rung per additional cut (floor: "low").
    Unknown/None effort passes through unchanged.
    """
    if effort not in _EFFORT_LADDER:
        return effort
    cuts = int(consecutive_cuts or 0)
    if cuts < 2:
        return effort
    index = min(_EFFORT_LADDER.index(effort) + (cuts - 1),
                len(_EFFORT_LADDER) - 1)
    return _EFFORT_LADDER[index]
