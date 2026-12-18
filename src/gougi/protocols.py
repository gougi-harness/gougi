# SPDX-License-Identifier: Apache-2.0
"""Adapter contracts. Core depends on these, never on concrete adapters."""
from __future__ import annotations

from typing import Any, Iterable, Mapping, Optional, Protocol, runtime_checkable


@runtime_checkable
class SeatRegistry(Protocol):
    """Who the seats are and what each can take on."""

    def seats(self) -> Iterable[str]: ...
    def is_available(self, seat: str) -> bool: ...
    def fallback_chain(self, seat: str) -> list[str]: ...


@runtime_checkable
class ProviderAdapter(Protocol):
    """One model route. Raises on failure; classification is core-side."""

    name: str

    def run(self, prompt: str, *, timeout_s: float,
            effort: Optional[str] = None) -> str: ...


@runtime_checkable
class TransportAdapter(Protocol):
    """Where humans and seats talk (chat, CLI, memory, ...)."""

    def post(self, channel: str, text: str,
             root_id: Optional[str] = None) -> str: ...
    def poll(self, channel: str, since_id: Optional[str]) -> list[Mapping[str, Any]]: ...


@runtime_checkable
class SandboxRunner(Protocol):
    """Runs a command isolated; must fail closed when unconfigured."""

    def run(self, argv: list[str], *, timeout_s: float,
            env_allowlist: Iterable[str] = ()) -> Any: ...
