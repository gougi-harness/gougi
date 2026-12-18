# SPDX-License-Identifier: Apache-2.0
"""Fallback chains and provider error classification.

Semantics preserved from production use:
- Quota/supply errors park; they never burn an attempt or draft budget.
- Permanent errors (deterministic rejection, model-not-found 404)
  surface immediately; a fallback leg's transient error must not mask
  them as quota.
- Transient errors walk the chain; the last error surfaces.
"""
from __future__ import annotations

import json
import re

from .errors import (CreditsExhaustedError, LaneError, PermanentLaneError,
                     ProviderUnavailableError, QuotaError)

_PERMANENT_HINTS = ("model not found", "model_not_found", "no such model",
                    "invalid model", "context_length_exceeded",
                    "maximum context", "request was not sent")


def classify_http(status: int, body: str = "") -> LaneError:
    text = (body or "").lower()
    if status == 429:
        return QuotaError(f"HTTP 429: {body[:200]}")
    if status == 402:
        return CreditsExhaustedError(f"HTTP 402: {body[:200]}")
    if status == 404 and any(h in text for h in _PERMANENT_HINTS):
        return PermanentLaneError(f"HTTP 404 model-not-found: {body[:200]}")
    if status in (400, 404, 422) and any(h in text for h in _PERMANENT_HINTS):
        return PermanentLaneError(f"HTTP {status}: {body[:200]}")
    if status >= 500:
        return ProviderUnavailableError(f"HTTP {status}: {body[:200]}")
    return LaneError(f"HTTP {status}: {body[:200]}")


def run_chain(providers, prompt, *, timeout_s=600.0, effort=None):
    """Try providers in order. Returns (provider, text)."""
    last = None
    for provider in providers:
        try:
            return provider, provider.run(prompt, timeout_s=timeout_s,
                                          effort=effort)
        except PermanentLaneError:
            raise
        except LaneError as exc:
            last = exc
            continue
    if last is not None:
        raise last
    raise LaneError("empty provider chain")


def neutralize_mentions(text) -> str:
    """Prevent free-form model text from becoming a chat mention."""
    return str(text).replace("@", "＠")


def parse_dispatches(text, allowed_targets) -> list:
    """Extract only explicit, validated dispatch records from JSON output."""
    allowed = {t for t in (allowed_targets or ()) if isinstance(t, str)}
    for match in re.finditer(r"\{", str(text)):
        try:
            value, _ = json.JSONDecoder().raw_decode(str(text)[match.start():])
        except json.JSONDecodeError:
            continue
        if not isinstance(value, dict):
            continue
        directives = value.get("dispatches")
        if directives is None and ("target_resident" in value
                                   or "instruction" in value):
            directives = [value]
        if not isinstance(directives, list):
            continue
        result = []
        for item in directives:
            if not isinstance(item, dict):
                continue
            target = item.get("target_resident")
            instruction = item.get("instruction")
            if (isinstance(target, str) and target in allowed
                    and isinstance(instruction, str) and instruction.strip()):
                result.append({"target_resident": target,
                               "instruction": instruction.strip()})
        if result:
            return result
    return []
