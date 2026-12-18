"""Exponential backoff with full jitter.

Why full jitter (sleep = uniform(0, min(cap, base·2^n))): after a Binance-side outage every
client reconnects at once; randomising the whole interval spreads them out best (AWS
Architecture Blog, "Exponential Backoff and Jitter"). It also keeps us far below the
300 connection attempts / 5 min / IP limit.
"""

from __future__ import annotations

import random
from collections.abc import Callable


class Backoff:
    def __init__(
        self,
        base_s: float = 1.0,
        cap_s: float = 60.0,
        rand: Callable[[float, float], float] = random.uniform,
    ) -> None:
        self.base_s = base_s
        self.cap_s = cap_s
        self._rand = rand
        self.attempt = 0

    def ceiling(self) -> float:
        """Upper bound for the current attempt (before jitter)."""
        # min() before the power would overflow for huge attempt counts; clamp the exponent.
        return min(self.cap_s, self.base_s * 2 ** min(self.attempt, 32))

    def next_delay(self) -> float:
        delay = self._rand(0.0, self.ceiling())
        self.attempt += 1
        return delay

    def reset(self) -> None:
        """Called once a connection has been stable long enough to trust the link again."""
        self.attempt = 0
