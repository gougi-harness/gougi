# SPDX-License-Identifier: Apache-2.0
"""Presets for existing CLI agent harnesses.

If the user already has a CLI harness installed and signed in
(Claude Code, Codex, Gemini CLI, OpenCode, Aider), gougi rides on it
as-is: no API key needs to be handed to gougi. The prompt goes to the
CLI's stdin/argument interface; API keys, when used, stay in the
environment variables the CLI itself already reads.
"""
from __future__ import annotations

import shutil

from .cli_agent import CliAgentProvider

# argv templates; "{prompt}" is replaced, otherwise prompt goes to stdin.
CLI_HARNESSES = {
    "claude-code": ["claude", "-p"],
    "codex": ["codex", "exec", "-"],
    "gemini-cli": ["gemini", "-p", "{prompt}"],
    "opencode": ["opencode", "run", "{prompt}"],
    "aider": ["aider", "--message", "{prompt}", "--yes-always"],
}


def available_cli_harnesses():
    """Names of CLI harnesses found on PATH."""
    return [name for name, argv in CLI_HARNESSES.items()
            if shutil.which(argv[0])]


def cli_harness(name, *, profile=None, allow_unsandboxed=False):
    if name not in CLI_HARNESSES:
        raise ValueError(
            f"unknown CLI harness {name!r}; "
            f"choose from {sorted(CLI_HARNESSES)}")
    return CliAgentProvider(
        name, CLI_HARNESSES[name], profile=profile,
        allow_unsandboxed=allow_unsandboxed)
