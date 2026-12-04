from __future__ import annotations

import threading
import time
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass
from math import ceil
from typing import Protocol


@dataclass(frozen=True, slots=True)
class RateLimitRule:
    capacity: int
    window_seconds: float

    def __post_init__(self) -> None:
        if self.capacity < 1:
            raise ValueError("RateLimitRule capacity must be >= 1")
        if self.window_seconds <= 0:
            raise ValueError("RateLimitRule window_seconds must be > 0")


@dataclass(frozen=True, slots=True)
class RateLimitDecision:
    allowed: bool
    limit: int
    remaining: int
    reset_after_seconds: int
    retry_after_seconds: int


class RateLimiter(Protocol):
    def consume(self, key: str, rule: RateLimitRule) -> RateLimitDecision: ...


class TokenBucketRateLimiter:
    """Thread-safe bounded in-memory token-bucket rate limiter with LRU eviction."""

    def __init__(
        self,
        *,
        max_buckets: int = 10_000,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if max_buckets < 1:
            raise ValueError("max_buckets must be >= 1")
        self._max_buckets = max_buckets
        self._clock = clock
        self._lock = threading.Lock()
        self._buckets: OrderedDict[str, tuple[float, float]] = OrderedDict()

    def consume(self, key: str, rule: RateLimitRule) -> RateLimitDecision:
        now = self._clock()
        refill_rate = rule.capacity / rule.window_seconds

        with self._lock:
            entry = self._buckets.get(key)
            if entry is None:
                tokens = float(rule.capacity)
            else:
                prev_tokens, last_ts = entry
                elapsed = max(0.0, now - last_ts)
                tokens = min(float(rule.capacity), prev_tokens + elapsed * refill_rate)

            if tokens >= 1.0:
                tokens -= 1.0
                self._store(key, tokens, now)
                missing = float(rule.capacity) - tokens
                reset_after = max(1, ceil(missing / refill_rate)) if missing > 0 else 0
                return RateLimitDecision(
                    allowed=True,
                    limit=rule.capacity,
                    remaining=int(tokens),
                    reset_after_seconds=reset_after,
                    retry_after_seconds=0,
                )

            self._store(key, tokens, now)
            retry_after = max(1, ceil((1.0 - tokens) / refill_rate))
            reset_after = max(1, ceil((float(rule.capacity) - tokens) / refill_rate))
            return RateLimitDecision(
                allowed=False,
                limit=rule.capacity,
                remaining=0,
                reset_after_seconds=reset_after,
                retry_after_seconds=retry_after,
            )

    def _store(self, key: str, tokens: float, timestamp: float) -> None:
        if key in self._buckets:
            self._buckets.move_to_end(key)
        elif len(self._buckets) >= self._max_buckets:
            self._buckets.popitem(last=False)
        self._buckets[key] = (tokens, timestamp)
