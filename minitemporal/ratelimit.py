"""Token bucket rate limiting.

A bucket holds up to `capacity` tokens and refills continuously at `rate`
tokens/second. A request spends one token; if none is available it is rejected
and told how long to wait. The refill is computed lazily from elapsed time, so
there is no background timer: each check is O(1).

Burst vs. sustained: `capacity` bounds bursts, `rate` bounds the long-run average.

Scope: buckets live in process memory. With K API replicas the effective
limit is K x rate; a shared store (Redis/Postgres) can implement the same
`RateLimiter.check` contract if exact global limits are needed.
"""

from __future__ import annotations

import math
import time
from collections import OrderedDict
from collections.abc import Callable


class TokenBucket:
    __slots__ = ("capacity", "rate", "tokens", "updated")

    def __init__(self, rate: float, capacity: float, now: float) -> None:
        if rate < 0 or capacity <= 0:
            raise ValueError("rate must be >= 0 and capacity > 0")
        self.rate = rate
        self.capacity = capacity
        self.tokens = capacity  # start full
        self.updated = now

    def _refill(self, now: float) -> None:
        elapsed = max(0.0, now - self.updated)  # monotonic clocks only, but be defensive
        self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)
        self.updated = now

    def try_acquire(self, now: float, cost: float = 1.0) -> float:
        """Spend `cost` tokens. Returns 0.0 on success, otherwise the number of
        seconds until enough tokens will be available (nothing is spent)."""
        self._refill(now)
        if self.tokens >= cost:
            self.tokens -= cost
            return 0.0
        if self.rate == 0 or cost > self.capacity:
            return math.inf
        return (cost - self.tokens) / self.rate


class RateLimiter:
    """Many named buckets (one per tenant / user), LRU-bounded so an attacker
    cycling through keys cannot exhaust memory.

    No awaits inside `check`, so under asyncio it is atomic without a lock."""

    def __init__(self, clock: Callable[[], float] = time.monotonic, max_keys: int = 100_000) -> None:
        self._clock = clock
        self._max_keys = max_keys
        self._buckets: OrderedDict[str, TokenBucket] = OrderedDict()

    def check(self, key: str, rate: float, capacity: float, cost: float = 1.0) -> float:
        now = self._clock()
        bucket = self._buckets.get(key)
        if bucket is None:
            bucket = TokenBucket(rate, capacity, now)
            self._buckets[key] = bucket
            if len(self._buckets) > self._max_keys:
                self._buckets.popitem(last=False)
        else:
            self._buckets.move_to_end(key)
            if bucket.rate != rate or bucket.capacity != capacity:  # limits changed
                bucket._refill(now)
                bucket.rate, bucket.capacity = rate, capacity
                bucket.tokens = min(bucket.tokens, capacity)
        return bucket.try_acquire(now, cost)
