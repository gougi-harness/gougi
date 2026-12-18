# SPDX-License-Identifier: Apache-2.0
"""Seat registry: who the seats are. Hosts configure seats; core ships none.

Configure via ``configure({seat_id: {...}})`` or the ``GOUGI_SEATS``
environment variable (JSON object). Row keys used by core: ``aliases``
(list), ``lane`` (provider family), ``call_timeout_s``, ``chunk_dispatch``,
``integrator_ok``, ``allowed_targets``, ``assignable`` (default True).
"""
from __future__ import annotations

import contextvars
import json
import os

_MAX_TURN_TIMEOUT_S = 7200.0
SEATS: dict = {}


def configure(seats: dict) -> None:
    SEATS.clear()
    for seat_id, row in (seats or {}).items():
        row = dict(row or {})
        row.setdefault("aliases", [])
        row.setdefault("lane", seat_id)
        row.setdefault("call_timeout_s", 1800)
        SEATS[str(seat_id)] = row


def _load_env() -> None:
    raw = os.environ.get("GOUGI_SEATS")
    if raw:
        try:
            configure(json.loads(raw))
        except (ValueError, TypeError):
            pass


_load_env()


def seat_ids() -> list:
    return list(SEATS)


def is_seat(name) -> bool:
    return isinstance(name, str) and name in SEATS


def is_resident(name) -> bool:
    return is_seat(name)


def get(seat) -> dict:
    row = dict(SEATS[seat])
    row.setdefault("display", seat[:1].upper() + seat[1:])
    return row


def allowed_targets(seat) -> list:
    row = SEATS.get(seat) or {}
    declared = row.get("allowed_targets")
    if declared is not None:
        return [t for t in declared if t in SEATS and t != seat]
    return [s for s in SEATS if s != seat]


def chunk_dispatch(seat) -> bool:
    try:
        return bool(get(seat).get("chunk_dispatch", False))
    except Exception:
        return False


def integrator_eligible(seat) -> bool:
    try:
        return bool(get(seat).get("integrator_ok", True))
    except Exception:
        return False


def dispatch_snapshot(snapshot, resident):
    seat = resolve(resident) or resident
    return {**snapshot, "resident": seat, "lane": seat,
            "allowed_targets": allowed_targets(seat),
            "timeout_s": lane_timeout_s(seat) if is_seat(seat) else None}


_LANE_OVERRIDE = contextvars.ContextVar("gougi_lane_override", default=None)


def set_lane_override(seat, cfg):
    return _LANE_OVERRIDE.set((seat, cfg))


def reset_lane_override(token) -> None:
    _LANE_OVERRIDE.reset(token)


def effective_cfg(seat) -> dict:
    override = _LANE_OVERRIDE.get()
    if override is not None and override[0] == seat:
        return dict(override[1])
    return get(seat)


def lane_family(seat):
    override = _LANE_OVERRIDE.get()
    if override is not None and override[0] == seat:
        return override[1]["lane"]
    return SEATS[seat]["lane"]


def lane_timeout_s(seat) -> float:
    return min(float(SEATS[seat]["call_timeout_s"]), _MAX_TURN_TIMEOUT_S)


def resolve(name):
    if not isinstance(name, str):
        return None
    if is_seat(name):
        return name
    for seat, row in SEATS.items():
        if name in row.get("aliases", []):
            return seat
    return None
