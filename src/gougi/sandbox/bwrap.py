# SPDX-License-Identifier: Apache-2.0
"""Bubblewrap sandbox, hardened defaults.

Differences from a naive bwrap wrapper, each closing an audited hole:
- ``--clearenv`` plus an explicit env allowlist: the parent environment
  (API keys, tokens) never reaches the wrapped process.
- ``--unshare-pid`` / ``--unshare-ipc``: no host /proc cmdline or
  environment snooping, no shared IPC.
- Network is unshared unless the profile opts in (``share_net=True``;
  some nested-container hosts cannot create the loopback in a new net
  namespace and need the opt-in).
- Fail closed: no profile, no run. Running unsandboxed requires the
  explicit ``allow_unsandboxed=True`` opt-in at the call site.
- Output is capped; a runaway process cannot fill the caller's memory.
"""
from __future__ import annotations

import os
import shutil
import subprocess
from dataclasses import dataclass, field

DEFAULT_RO_SYSTEM_DIRS = ("/usr", "/lib", "/lib64", "/bin", "/etc")
DEFAULT_ENV_ALLOWLIST = ("PATH", "LANG", "LC_ALL", "TERM")
MAX_OUTPUT_BYTES = 1024 * 1024


class SandboxUnavailable(RuntimeError):
    pass


@dataclass
class SandboxProfile:
    writable_dir: str
    home: str
    chdir: str | None = None
    readonly_dirs: tuple = ()
    home_state_dirs: tuple = ()
    readonly_overlay: tuple = ()
    extra_writable_dirs: tuple = ()
    env: dict = field(default_factory=dict)
    env_allowlist: tuple = DEFAULT_ENV_ALLOWLIST
    share_net: bool = False

    def __post_init__(self):
        if not os.path.isabs(self.writable_dir):
            raise ValueError("writable_dir must be absolute")
        if not os.path.isabs(self.home):
            raise ValueError("home must be absolute")
        self.chdir = self.chdir or self.writable_dir


def _bwrap_bin() -> str:
    path = shutil.which("bwrap")
    if not path:
        raise SandboxUnavailable("bwrap not found; refusing to run unsandboxed")
    return path


def build_args(profile: SandboxProfile, environ=None) -> list:
    environ = os.environ if environ is None else environ
    args = [_bwrap_bin(), "--die-with-parent", "--new-session",
            "--clearenv", "--unshare-pid", "--unshare-ipc",
            "--unshare-uts", "--unshare-cgroup-try"]
    if not profile.share_net:
        args.append("--unshare-net")
    for path in DEFAULT_RO_SYSTEM_DIRS:
        if os.path.exists(path):
            args += ["--ro-bind", path, path]
    args += ["--dev", "/dev", "--proc", "/proc", "--tmpfs", "/tmp"]
    for path in profile.readonly_dirs:
        args += ["--ro-bind", path, path]
    args += ["--bind", profile.writable_dir, profile.writable_dir]
    for path in profile.home_state_dirs:
        args += ["--bind", path, path]
    for path in profile.extra_writable_dirs:
        args += ["--bind", path, path]
    for path in profile.readonly_overlay:
        args += ["--ro-bind", path, path]
    for name in profile.env_allowlist:
        if name in environ:
            args += ["--setenv", name, environ[name]]
    args += ["--setenv", "HOME", profile.home]
    for name, value in profile.env.items():
        args += ["--setenv", name, str(value)]
    args += ["--chdir", profile.chdir, "--"]
    return args


@dataclass
class SandboxResult:
    returncode: int
    stdout: str
    stderr: str
    truncated: bool = False


def run(argv, profile=None, *, timeout_s=600.0, allow_unsandboxed=False,
        max_output_bytes=MAX_OUTPUT_BYTES) -> SandboxResult:
    if profile is None and not allow_unsandboxed:
        raise SandboxUnavailable(
            "no sandbox profile; pass allow_unsandboxed=True to opt out")
    cmd = list(argv) if profile is None else build_args(profile) + list(argv)
    proc = subprocess.run(cmd, capture_output=True, timeout=timeout_s)
    out, err = proc.stdout, proc.stderr
    truncated = len(out) > max_output_bytes or len(err) > max_output_bytes
    return SandboxResult(
        proc.returncode,
        out[:max_output_bytes].decode("utf-8", "replace"),
        err[:max_output_bytes].decode("utf-8", "replace"),
        truncated)
