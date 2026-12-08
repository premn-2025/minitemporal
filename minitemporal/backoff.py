"""Exponential backoff with optional "equal jitter".

delay(n) = min(max_interval, initial * coefficient ** (n - 1))
with jitter: uniform in [delay/2, delay]  -> spreads retry storms (thundering herd)
while still guaranteeing at least half the intended wait.
"""

from __future__ import annotations

import random
from collections.abc import Callable


def compute_backoff(
    attempt: int,
    *,
    initial_interval: float,
    backoff_coefficient: float,
    max_interval: float,
    jitter: bool,
    rng: Callable[[], float] = random.random,
) -> float:
    if attempt < 1:
        raise ValueError("attempt is 1-based")
    # Cap the exponent to avoid float overflow for silly attempt counts.
    exp = min(attempt - 1, 64)
    delay = min(max_interval, initial_interval * (backoff_coefficient**exp))
    if jitter and delay > 0:
        delay = delay / 2 + rng() * (delay / 2)
    return delay
