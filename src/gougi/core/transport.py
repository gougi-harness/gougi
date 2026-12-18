# SPDX-License-Identifier: Apache-2.0
"""Transport identity hooks. Concrete transports live in adapters."""
from __future__ import annotations

_resolver = None
_users = None


def register_resolver(fn) -> None:
    global _resolver
    _resolver = fn


def register_users(fn) -> None:
    global _users
    _users = fn


def resident_user_id(seat):
    if _resolver is not None:
        return _resolver(seat)
    users = resident_users()
    return users.get(seat, seat)


def resident_users() -> dict:
    return dict(_users()) if _users is not None else {}


def all_bot_user_ids() -> set:
    return set(resident_users().values())

_client_factory = None


def register_client_factory(fn) -> None:
    global _client_factory
    _client_factory = fn


def client_for_resident(seat):
    if _client_factory is None:
        raise RuntimeError("no transport client factory registered")
    return _client_factory(seat)
