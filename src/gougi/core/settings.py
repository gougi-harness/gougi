# SPDX-License-Identifier: Apache-2.0
"""Environment-based settings. No personal defaults."""
from __future__ import annotations

import json
import os

DB_PATH = os.environ.get("GOUGI_DB", "gougi.db")
WORKSPACE_ROOT = os.environ.get("GOUGI_WORKSPACE", ".")
NON_ASSIGNABLE_SEATS = frozenset(
    s for s in os.environ.get("GOUGI_NON_ASSIGNABLE", "").split(",") if s)


def channel_ids() -> dict:
    raw = os.environ.get("GOUGI_CHANNELS", "{}")
    try:
        value = json.loads(raw)
        return value if isinstance(value, dict) else {}
    except ValueError:
        return {}


VALVE_SEAT = os.environ.get("GOUGI_VALVE_SEAT", "valve")
NON_CONSULTABLE = frozenset(
    s for s in os.environ.get("GOUGI_NON_CONSULTABLE", "").split(",") if s)


def shared_workspace() -> str:
    return os.environ.get("GOUGI_SHARED_WORKSPACE", WORKSPACE_ROOT)


def admin_token():
    return os.environ.get("GOUGI_ADMIN_TOKEN")

DEFAULT_SEAT = os.environ.get("GOUGI_DEFAULT_SEAT", "main")
