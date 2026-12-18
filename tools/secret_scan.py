# SPDX-License-Identifier: Apache-2.0
"""Fail if secret-like or personal-operation traces appear in the tree.

Detection only: never rewrite files. Removal is manual, followed by
AST verification, so masking cannot silently break syntax.
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

PATTERNS = {
    "api_key_like": re.compile(
        r"(sk-[A-Za-z0-9_-]{16,}|ghp_[A-Za-z0-9]{20,}|xoxb-[A-Za-z0-9-]{10,}"
        r"|AKIA[A-Z0-9]{16}|-----BEGIN [A-Z ]*PRIVATE KEY-----)"
    ),
    "bearer_literal": re.compile(r"Bearer\s+[A-Za-z0-9._-]{20,}"),
    "cred_assign": re.compile(
        r"(?i)(api[_-]?key|token|secret|password)\s*=\s*[\"'][^\"']{8,}[\"']"
    ),
    "home_path": re.compile(r"(/home/[a-z]|/Users/|~/workspace/)"),
    "localhost_port": re.compile(r"127\.0\.0\.1:\\d{4,}"),
    "personal_trace": re.compile(
        r"(trial-ids\.json|\.bottoken|\.admintoken|local\.env)"
    ),
}
SKIP_DIRS = {".git", "__pycache__", ".venv", "venv", "node_modules"}
SELF = Path(__file__).resolve()


def scan(root: Path) -> list[str]:
    hits: list[str] = []
    for path in sorted(root.rglob("*")):
        if not path.is_file() or SKIP_DIRS & set(path.parts):
            continue
        if path.resolve() == SELF:
            continue
        try:
            text = path.read_text(encoding="utf-8", errors="ignore")
        except OSError:
            continue
        for name, pattern in PATTERNS.items():
            for match in pattern.finditer(text):
                line = text.count("\n", 0, match.start()) + 1
                hits.append(f"{path.relative_to(root)}:{line}: {name}")
    return hits


def main() -> int:
    root = Path(sys.argv[1] if len(sys.argv) > 1 else ".").resolve()
    hits = scan(root)
    if hits:
        print("secret scan FAILED:")
        print("\n".join(hits))
        return 1
    print("secret scan OK: 0 hits")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
