# SPDX-License-Identifier: Apache-2.0
"""Configuration loading: JSON always, YAML when PyYAML is installed.

Secrets are referenced by environment-variable name (``*_env`` keys),
never stored as values in the config file.
"""
from __future__ import annotations

import json
import os
from pathlib import Path

from .core import seats


def load_config(path):
    text = Path(path).read_text(encoding="utf-8")
    if str(path).endswith((".yaml", ".yml")):
        try:
            import yaml
        except ImportError:
            raise RuntimeError(
                "YAML config needs the optional dependency: "
                "pip install 'gougi[yaml]'") from None
        data = yaml.safe_load(text) or {}
    else:
        data = json.loads(text)
    if not isinstance(data, dict):
        raise ValueError("config root must be a mapping")
    return data


def apply_config(data):
    """Apply the parts core owns (seats). Returns the config dict."""
    if data.get("seats"):
        seats.configure(data["seats"])
    workspace = data.get("workspace")
    if workspace:
        os.environ.setdefault("GOUGI_WORKSPACE", str(workspace))
    return data
