# SPDX-License-Identifier: Apache-2.0
"""Host-injected hooks replacing personal-operation modules.

Core calls these only when the host registered them; defaults are inert
or fail-closed. Register with ``hooks.register(name, obj)``.
"""
from __future__ import annotations

_registry: dict = {}


def register(name: str, obj) -> None:
    _registry[name] = obj


def get(name: str):
    return _registry.get(name)


class _Inert:
    """Attribute access returns a no-op callable."""

    def __getattr__(self, _name):
        return lambda *a, **k: None


def inert(name: str):
    return _registry.get(name) or _Inert()


class _PermissiveLedger:
    """Default budget ledger: everything allowed, nothing recorded."""

    CAPS = {"generation": 10 ** 9, "supply": 10 ** 9}

    def load(self, store, case_id):
        return {"generation": 0, "supply": 0}

    def allowed(self, store, case_id, kind):
        return True

    def record(self, store, case_id, kind):
        return None

    def supply_exhausted(self, store):
        return False

    def set_supply_exhausted(self, store):
        return None

    def clear_supply(self, store):
        return None


def budget_ledger():
    return _registry.get("budget_ledger") or _PermissiveLedger()
