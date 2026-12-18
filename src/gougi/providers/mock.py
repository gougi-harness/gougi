# SPDX-License-Identifier: Apache-2.0
"""Deterministic mock provider for demos and tests. No network, no keys."""
from __future__ import annotations


class MockProvider:
    name = "mock"

    def __init__(self, replies=None):
        self.replies = list(replies or [])
        self.calls = []

    def run(self, prompt, *, timeout_s=600.0, effort=None):
        self.calls.append({"prompt": prompt, "effort": effort})
        if self.replies:
            reply = self.replies.pop(0)
            if isinstance(reply, Exception):
                raise reply
            return reply
        return "mock reply to: " + str(prompt)[:80]
