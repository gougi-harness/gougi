# SPDX-License-Identifier: Apache-2.0
"""Reply command prefixes (bridge design 2026-12-10 sec.2.2, D4).

The bridge between conversation and work is triggered by fixed
command words at the START of a reply, never by natural language
(natural language only earns a confirmation prompt). The canonical
forms are the Japanese prefixes; slash forms exist only as
/harness subcommands (control.py), because unregistered slash
commands are not guaranteed to reach the inbox as posts.

This module is a pure parser: it decides nothing and touches no
state. Wiring lives in inbox.py (stage 0 uses only "new"; promote
and consult are stage 1+).

parse_command(text) -> (kind, body)
  kind: "new" | "promote" | "promote_separate" | "consult" |
        "approve" | "amend" | "none"
  body: the rest of the first line after the prefix, stripped
        (the full normalized text when kind is "none").

Rules (impl plan 0-1):
- NFKC normalization first, so full-width variants (e.g. ：) fold.
- Leading whitespace and leading @mention tokens are stripped.
- Only the first line is examined; a prefix on line 2+ is prose.
- The prefix must be followed by ":" (folded) or end the token:
  「相談してから決めたい」 is prose, not a consult command.
"""
import re
import unicodedata

_MENTION = re.compile(r"^@\S+\s+")

_PREFIXES = (
    ("別件で作業:", "promote_separate"),
    ("作業:", "promote"),
    ("相談:", "consult"),
    ("新規:", "new"),
    ("修正:", "amend"),
)


def _first_line(text):
    if not isinstance(text, str):
        return ""
    normalized = unicodedata.normalize("NFKC", text)
    line = normalized.split("\n", 1)[0].strip()
    while True:
        match = _MENTION.match(line)
        if not match:
            return line
        line = line[match.end():].lstrip()


def parse_command(text):
    line = _first_line(text)
    if not line:
        return "none", ""
    for prefix, kind in _PREFIXES:
        if line.startswith(prefix):
            return kind, line[len(prefix):].strip()
    if line == "承認" or line.startswith("承認 "):
        return "approve", line[2:].strip()
    return "none", line
