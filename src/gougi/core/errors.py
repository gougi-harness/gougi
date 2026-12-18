# SPDX-License-Identifier: Apache-2.0
"""Provider error taxonomy shared by core and provider adapters."""


class LaneError(Exception):
    """Base class for provider-route failures."""

    def __init__(self, *args, retry_after_s=None):
        super().__init__(*args)
        self.retry_after_s = retry_after_s


class QuotaError(LaneError):
    """Supply exhausted; park and retry later, do not burn budget."""


class CreditsExhaustedError(QuotaError):
    pass


class PermanentLaneError(LaneError):
    """Deterministic failure (e.g. model not found); do not retry as-is."""


class ProviderUnavailableError(LaneError):
    pass


# Backwards-compatible alias for the original route-specific name.
DeepaiUnavailableError = ProviderUnavailableError


from dataclasses import dataclass


@dataclass
class LaneResult:
    text: str
    model_used: str
    tokens_in: int = 0
    tokens_out: int = 0
    structured: object = None
