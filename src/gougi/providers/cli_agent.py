# SPDX-License-Identifier: Apache-2.0
"""CLI-agent provider: runs an external agent command in the sandbox.

The prompt is passed on stdin. Environment reaches the child only
through the sandbox allowlist; without a profile the call refuses
unless the host explicitly opts out of sandboxing.
"""
from __future__ import annotations

import subprocess

from ..core.errors import LaneError, ProviderUnavailableError
from ..sandbox import bwrap


class CliAgentProvider:
    def __init__(self, name, argv, *, profile=None,
                 allow_unsandboxed=False):
        self.name = name
        self.argv = list(argv)
        self.profile = profile
        self.allow_unsandboxed = allow_unsandboxed

    def run(self, prompt, *, timeout_s=600.0, effort=None):
        argv = list(self.argv)
        if effort:
            argv += ["--effort", str(effort)]
        if self.profile is None and not self.allow_unsandboxed:
            raise bwrap.SandboxUnavailable(
                "CLI agent requires a sandbox profile "
                "(or allow_unsandboxed=True)")
        argv = [a.replace("{prompt}", str(prompt)) for a in argv]
        cmd = argv if self.profile is None else \
            bwrap.build_args(self.profile) + argv
        proc = subprocess.Popen(cmd, stdin=subprocess.PIPE,
                                stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE)
        try:
            proc.stdin.write(str(prompt).encode())
            proc.stdin.close()
            raw = proc.stdout.read(bwrap.MAX_OUTPUT_BYTES + 1)
            proc.wait(timeout=timeout_s)
        except subprocess.TimeoutExpired:
            proc.kill()
            raise ProviderUnavailableError("CLI agent timed out") from None
        if proc.returncode != 0:
            err = proc.stderr.read(500).decode("utf-8", "replace")
            raise LaneError(f"CLI agent exit {proc.returncode}: {err}")
        return raw[:bwrap.MAX_OUTPUT_BYTES].decode("utf-8", "replace")
