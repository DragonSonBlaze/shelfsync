from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from pathlib import Path

from redis.asyncio import Redis
from redis.exceptions import RedisError

from shelfsync.log import get_logger
from shelfsync.ratelimit.local import LocalTokenBucket

log = get_logger(__name__)

BUCKET_LUA = Path(__file__).with_name("bucket.lua").read_text()

# Stay just inside the channel's own limit so the channel never answers 429 in steady state.
HEADROOM_RATE_FACTOR = 0.95
RETRY_REDIS_AFTER_SECONDS = 5.0
_REDIS_ERRORS = (RedisError, OSError)


@dataclass
class _Fallback:
    bucket: LocalTokenBucket
    retry_redis_at: float


def _bucket_key(channel_id: str) -> str:
    return f"bucket:{channel_id}"


def _pause_key(channel_id: str) -> str:
    return f"pause:{channel_id}"


class RateLimiter:
    """Paces calls to each channel with one Redis bucket shared by all processes.

    If Redis fails, each channel falls back to a local bucket sized for this
    process's share of the limit, so a Redis outage slows pushes but never raises.
    """

    def __init__(self, redis: Redis, processes: int = 1) -> None:
        if processes < 1:
            raise ValueError(f"processes must be at least 1, got {processes}")
        self._redis = redis
        self._processes = processes
        self._bucket_script = redis.register_script(BUCKET_LUA)
        self._fallbacks: dict[str, _Fallback] = {}

    async def acquire(self, channel_id: str, capacity: int, rate_per_sec: float, cost: int = 1) -> None:
        redis_capacity = max(1, capacity - 1)
        redis_rate = rate_per_sec * HEADROOM_RATE_FACTOR
        if cost > redis_capacity:
            raise ValueError(
                f"cost {cost} exceeds the usable capacity {redis_capacity} of channel {channel_id}"
            )
        while True:
            fallback = self._fallbacks.get(channel_id)
            if fallback is not None and time.monotonic() < fallback.retry_redis_at:
                wait = fallback.bucket.try_take(cost)
            else:
                try:
                    wait = await self._redis_wait(channel_id, redis_capacity, redis_rate, cost)
                except _REDIS_ERRORS as exc:
                    self._enter_fallback(channel_id, capacity, rate_per_sec, exc)
                    continue
                self._fallbacks.pop(channel_id, None)
            if wait == 0:
                return
            await asyncio.sleep(wait)

    async def pause(self, channel_id: str, seconds: float) -> None:
        px = max(1, int(seconds * 1000))
        try:
            await self._redis.set(_pause_key(channel_id), 1, px=px)
        except _REDIS_ERRORS as exc:
            log.warning(
                "ratelimit_pause_failed",
                extra={"channel_id": channel_id, "error": repr(exc)},
            )

    async def _redis_wait(self, channel_id: str, capacity: float, rate: float, cost: int) -> float:
        pause_ms = await self._redis.pttl(_pause_key(channel_id))
        if pause_ms > 0:
            return pause_ms / 1000
        wait_ms = await self._bucket_script(
            keys=[_bucket_key(channel_id)], args=[capacity, rate, cost]
        )
        return int(wait_ms) / 1000

    def _enter_fallback(self, channel_id: str, capacity: int, rate_per_sec: float, exc: Exception) -> None:
        retry_at = time.monotonic() + RETRY_REDIS_AFTER_SECONDS
        existing = self._fallbacks.get(channel_id)
        if existing is not None:
            existing.retry_redis_at = retry_at
            return
        self._fallbacks[channel_id] = _Fallback(
            bucket=LocalTokenBucket(
                max(1, (capacity - 1) // self._processes),
                rate_per_sec * HEADROOM_RATE_FACTOR / self._processes,
            ),
            retry_redis_at=retry_at,
        )
        log.warning(
            "ratelimit_fallback",
            extra={"channel_id": channel_id, "error": repr(exc)},
        )
