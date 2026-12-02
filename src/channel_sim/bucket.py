from __future__ import annotations

import math
from collections.abc import Callable


class LeakyBucket:
    """Admits requests while the level stays under capacity; the level drains over time.

    The clock is injected so tests can move time forward without sleeping.
    """

    def __init__(self, clock: Callable[[], float]) -> None:
        self._clock = clock
        self._level = 0.0
        self._last = clock()

    def try_take(self, capacity: float, leak_per_sec: float) -> int | None:
        """Admit one request if it fits; otherwise return the Retry-After in whole seconds."""
        now = self._clock()
        self._level = max(0.0, self._level - (now - self._last) * leak_per_sec)
        self._last = now
        if self._level + 1 <= capacity:
            self._level += 1
            return None
        return max(1, math.ceil((self._level + 1 - capacity) / leak_per_sec))

    def reset(self) -> None:
        self._level = 0.0
        self._last = self._clock()
