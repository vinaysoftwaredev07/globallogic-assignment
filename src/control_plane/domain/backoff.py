from __future__ import annotations

import secrets
from typing import Protocol


class BackoffStrategy(Protocol):
    """Computes retry delays in seconds."""

    def delay(self, attempt: int) -> float: ...


class ExponentialJitterBackoff:
    """Bounded exponential backoff with random jitter."""

    def __init__(
        self,
        *,
        base_seconds: float = 1.0,
        max_seconds: float = 30.0,
        jitter_min_seconds: float = 0.05,
        jitter_max_seconds: float = 0.5,
    ) -> None:
        if base_seconds <= 0 or max_seconds < base_seconds:
            raise ValueError("Require 0 < base_seconds <= max_seconds")
        if jitter_min_seconds < 0 or jitter_max_seconds < jitter_min_seconds:
            raise ValueError("Require 0 <= jitter_min <= jitter_max")
        self._base = base_seconds
        self._max = max_seconds
        self._jitter_min = jitter_min_seconds
        self._jitter_max = jitter_max_seconds

    def delay(self, attempt: int) -> float:
        exponent = max(0, min(attempt - 1, 10))
        exponential = min(self._base * (2**exponent), self._max)
        jitter_ms = int((self._jitter_max - self._jitter_min) * 1000)
        jitter = self._jitter_min + (
            secrets.randbelow(jitter_ms + 1) / 1000.0 if jitter_ms > 0 else 0.0
        )
        return float(min(exponential + jitter, self._max + self._jitter_max))
