# SPDX-License-Identifier: Apache-2.0
"""Shared deliverable gate (SPEC-INVENTORY #2).

Single source of truth for deliverable filename extraction and presence checks
shared between orchestrate and parent_orchestrator.

Invariants preserved (SPEC-INVENTORY #2, test_deliverable_gate_golden.py):
- 3-candidate path check for slash-containing paths so a dropped leading '~'
  (a dropped leading '~') still resolves to the real
  file under $HOME or WORKSPACE_DIR.
- Bare filenames check WORKSPACE_DIR root first, then walk up to depth 3.
- Broken symlinks and directories are treated as absent (os.path.isfile()).
- Parent-orchestrator required_files checks additionally enforce realpath
  confinement under WORKSPACE_ROOT and non-zero file size.
- L2 (content floor) / L3 (lightweight syntax check), Neon priority-1
  (2026-12-17): verify_required_files() and invalid_files() reject
  empty/whitespace-only files, TODO/pass-only stubs, files at or under
  min_bytes, and files failing a one-shot syntax check for their
  extension (.py compile, .json parse, .sh/.bash `bash -n`,
  .js `node --check` when node exists). L1 presence semantics
  (file_present/missing_files) are unchanged: an empty file is still
  "present" at L1 and only fails at L2.
"""
import json
import os
import re
import shutil
import subprocess

from .store import now_iso

import os as _os
WORKSPACE_ROOT = _os.environ.get("GOUGI_WORKSPACE", ".")
WORKSPACE_DIR = _os.environ.get("GOUGI_SHARED_WORKSPACE", WORKSPACE_ROOT)

_FILE_RE = re.compile(
    r"[\w./\-]+\.(?:txt|md|py|js|ts|json|html|css|csv|tex|xml|"
    r"ya?ml|png|jpe?g|mp3|mp4|wav)"
)


def named_files(text):
    """Extract unique deliverable filenames mentioned in agenda/instruction text."""
    seen = []
    for match in _FILE_RE.findall(text or ""):
        if match not in seen:
            seen.append(match)
    return seen


def candidate_paths(name, *, workspace_dir=WORKSPACE_DIR):
    """Return the 3 candidate filesystem paths for a slash-containing path."""
    text = str(name or "").strip()
    if not text:
        return []
    stripped = text.lstrip("/")
    return [
        os.path.expanduser(text),
        os.path.join(os.path.expanduser("~"), stripped),
        os.path.join(workspace_dir, stripped),
    ]


def file_present(name, *, workspace_dir=WORKSPACE_DIR):
    """True when the named deliverable exists as a regular file (SPEC #2)."""
    if not name:
        return False
    if "/" in name:
        return any(
            os.path.isfile(c)
            for c in candidate_paths(name, workspace_dir=workspace_dir)
        )
    if os.path.isfile(os.path.join(workspace_dir, name)):
        return True
    try:
        for root, dirs, files in os.walk(workspace_dir):
            depth = root[len(workspace_dir):].count(os.sep)
            if depth >= 3:
                dirs[:] = []
            if name in files and os.path.isfile(os.path.join(root, name)):
                return True
    except OSError:
        pass
    return False


def missing_files(text_or_orch, *, workspace_dir=WORKSPACE_DIR):
    """Return named deliverable files not present in the workspace."""
    text = (
        text_or_orch.get("instruction")
        if isinstance(text_or_orch, dict)
        else text_or_orch
    )
    return [
        name for name in named_files(text)
        if not file_present(name, workspace_dir=workspace_dir)
    ]


def _within_root(path, root):
    real_root = os.path.realpath(root)
    real_path = os.path.realpath(path)
    return (
        real_path == real_root
        or real_path.startswith(real_root + os.sep)
    )


def resolve_workspace_file(path, *, workspace_dir=WORKSPACE_DIR,
                           workspace_root=WORKSPACE_ROOT):
    """Resolve a required_files entry confined to workspace_root.

    Tries as-written (with ~ expansion), home-relative (handles dropped ~),
    and workspace_dir-relative, returning the first existing regular file
    inside workspace_root (or the first normalized confined candidate when
    none exists yet). Rejects symlink escapes outside workspace_root.
    """
    text = str(path or "").strip()
    if not text:
        return None
    if "/" in text:
        raw_candidates = candidate_paths(text, workspace_dir=workspace_dir)
    else:
        raw_candidates = [os.path.join(workspace_dir, text)]

    first_confined = None
    for raw in raw_candidates:
        norm = os.path.normpath(raw)
        if not _within_root(norm, workspace_root):
            continue
        if first_confined is None:
            first_confined = norm
        if os.path.isfile(norm):
            return norm
    return first_confined


# ---------------------------------------------------------------------------
# L2 (content floor) / L3 (lightweight syntax check)
# ---------------------------------------------------------------------------

_TEXT_EXTS = {
    ".txt", ".md", ".py", ".js", ".ts", ".json", ".html", ".css", ".csv",
    ".tex", ".xml", ".yaml", ".yml", ".sh", ".bash",
}
# A file whose every non-empty line is one of these is a stub, not a
# deliverable (Neon L2: TODO/pass-only detection). Comment markers and
# trailing punctuation are stripped before matching.
_STUB_LINE_RE = re.compile(
    r"^(?:#|//|/\*+|\*+|<!--)?\s*"
    r"(?:todo|fixme|xxx|tbd|pass|\.\.\.|placeholder|coming soon|"
    r"未実装|後で書く|あとで書く)"
    r"\b[:：]?\s*(?:-->|\*/)?$",
    re.IGNORECASE,
)
_MAX_L2_READ_BYTES = 256 * 1024
_syntax_cache = {}
_SYNTAX_CACHE_MAX = 512


def _read_text_head(path):
    with open(path, "rb") as fh:
        raw = fh.read(_MAX_L2_READ_BYTES)
    return raw.decode("utf-8", errors="replace")


def check_content_floor(path, *, min_bytes=1):
    """L2: size floor + empty/stub detection. Returns (ok, reason)."""
    try:
        size = os.path.getsize(path)
    except OSError:
        return False, "unreadable"
    if size <= int(min_bytes):
        return False, "too_small:%d<=%d" % (size, int(min_bytes))
    ext = os.path.splitext(str(path))[1].lower()
    if ext in _TEXT_EXTS:
        try:
            text = _read_text_head(path)
        except OSError:
            return False, "unreadable"
        lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
        if not lines:
            return False, "empty_or_whitespace"
        if all(_STUB_LINE_RE.match(ln) for ln in lines):
            return False, "stub_only"
    return True, ""


def check_syntax(path):
    """L3: one-shot syntax check by extension. Returns (ok, reason).

    Unknown extensions pass (no checker). Results are cached by
    (path, mtime_ns, size) so advance-loop re-checks stay cheap.
    """
    ext = os.path.splitext(str(path))[1].lower()
    if ext not in (".py", ".json", ".sh", ".bash", ".js"):
        return True, ""
    try:
        st = os.stat(path)
    except OSError:
        return False, "unreadable"
    key = (os.path.realpath(path), st.st_mtime_ns, st.st_size)
    cached = _syntax_cache.get(key)
    if cached is not None:
        return cached
    result = _check_syntax_uncached(path, ext)
    if len(_syntax_cache) >= _SYNTAX_CACHE_MAX:
        _syntax_cache.clear()
    _syntax_cache[key] = result
    return result


def _check_syntax_uncached(path, ext):
    if ext == ".py":
        try:
            compile(_read_text_head(path), str(path), "exec")
        except SyntaxError as exc:
            return False, "syntax:%s" % (exc.msg or exc)
        except (OSError, ValueError) as exc:
            return False, "syntax:%s" % exc
        return True, ""
    if ext == ".json":
        try:
            with open(path, "r", encoding="utf-8") as fh:
                json.load(fh)
        except (OSError, ValueError) as exc:
            return False, "syntax:%s" % str(exc)[:120]
        return True, ""
    if ext in (".sh", ".bash"):
        return _run_syntax_cmd(["bash", "-n", "--", str(path)])
    if ext == ".js":
        node = shutil.which("node")
        if not node:
            return True, ""  # no checker available; do not fail closed
        return _run_syntax_cmd([node, "--check", "--", str(path)])
    return True, ""


def _run_syntax_cmd(argv):
    try:
        proc = subprocess.run(
            argv, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
            timeout=10, check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return False, "syntax_check_failed:%s" % exc
    if proc.returncode != 0:
        detail = (proc.stderr or b"").decode("utf-8", "replace").strip()
        return False, "syntax:%s" % detail.splitlines()[-1][:160] \
            if detail else "syntax:exit_%d" % proc.returncode
    return True, ""


def check_deliverable(path, *, min_bytes=1):
    """L2+L3 for one existing file. Returns (ok, layer, reason)."""
    ok, reason = check_content_floor(path, min_bytes=min_bytes)
    if not ok:
        return False, "L2", reason
    ok, reason = check_syntax(path)
    if not ok:
        return False, "L3", reason
    return True, "", ""


def invalid_files(text_or_orch, *, workspace_dir=WORKSPACE_DIR,
                  min_bytes=1):
    """Named deliverables that are present (L1) but fail L2/L3.

    Returns [{"name":..., "layer":"L2"|"L3", "reason":...}]. Missing
    files are missing_files()'s job and are not repeated here.
    """
    text = (
        text_or_orch.get("instruction")
        if isinstance(text_or_orch, dict)
        else text_or_orch
    )
    invalid = []
    for name in named_files(text):
        resolved = None
        if "/" in name:
            for cand in candidate_paths(name, workspace_dir=workspace_dir):
                if os.path.isfile(cand):
                    resolved = cand
                    break
        else:
            root = os.path.join(workspace_dir, name)
            if os.path.isfile(root):
                resolved = root
            else:
                for dirpath, dirs, files in os.walk(workspace_dir):
                    depth = dirpath[len(workspace_dir):].count(os.sep)
                    if depth >= 3:
                        dirs[:] = []
                    if name in files and os.path.isfile(
                            os.path.join(dirpath, name)):
                        resolved = os.path.join(dirpath, name)
                        break
        if resolved is None:
            continue
        ok, layer, reason = check_deliverable(
            resolved, min_bytes=min_bytes)
        if not ok:
            invalid.append(
                {"name": name, "layer": layer, "reason": reason})
    return invalid


def verify_required_files(paths, *, workspace_dir=WORKSPACE_DIR,
                          workspace_root=WORKSPACE_ROOT, min_bytes=1):
    """Verify required files: L1 presence + L2 floor + L3 syntax.

    "missing" keeps its historical meaning for callers (repair
    prompts list it) and therefore also contains L2/L3-invalid
    files; "invalid" carries the per-file layer/reason detail.
    """
    missing = []
    present = []
    invalid = []
    for path in paths or []:
        resolved = resolve_workspace_file(
            path, workspace_dir=workspace_dir, workspace_root=workspace_root,
        )
        if not (resolved and os.path.isfile(resolved)):
            missing.append(path)
            continue
        ok, layer, reason = check_deliverable(
            resolved, min_bytes=min_bytes)
        if ok:
            present.append(path)
        else:
            missing.append(path)
            invalid.append(
                {"name": path, "layer": layer, "reason": reason})
    return {
        "ok": not missing,
        "present": present,
        "missing": missing,
        "invalid": invalid,
        "checked_at": now_iso(),
    }
