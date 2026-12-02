from __future__ import annotations

import time
from collections.abc import Callable


class LocalTokenBucket:
    """In-process token bucket, used only while Redis is unreachable."""

    def __init__(
        self,
        capacity: float,
        rate_per_sec: float,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if capacity <= 0 or rate_per_sec <= 0:
            raise ValueError(
                f"capacity and rate must be positive, got capacity={capacity} rate={rate_per_sec}"
            )
        self._capacity = float(capacity)
        self._rate = float(rate_per_sec)
        self._clock = clock
        self._tokens = self._capacity
        self._last = clock()

    def try_take(self, cost: float) -> float:
        if cost > self._capacity:
            raise ValueError(f"cost {cost} exceeds bucket capacity {self._capacity}")
        now = self._clock()
        self._tokens = min(self._capacity, self._tokens + (now - self._last) * self._rate)
        self._last = now
        if self._tokens >= cost:
            self._tokens -= cost
            return 0.0
        return (cost - self._tokens) / self._rate
