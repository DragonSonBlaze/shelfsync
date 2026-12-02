from __future__ import annotations

import asyncio
import logging
import time

import pytest
from redis.asyncio import Redis as AsyncRedis

from shelfsync.ratelimit import LocalTokenBucket, RateLimiter
from shelfsync.ratelimit.limiter import BUCKET_LUA

CLOSED_PORT_URL = "redis://localhost:6399/0"


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def _unreachable_redis() -> AsyncRedis:
    return AsyncRedis.from_url(CLOSED_PORT_URL, socket_timeout=0.2, socket_connect_timeout=0.2)


def test_lua_bucket_grants_burst_then_waits_then_grants(redis_client):
    script = redis_client.register_script(BUCKET_LUA)
    keys = ["bucket:lua-burst"]
    args = [5, 10, 1]

    for _ in range(5):
        assert script(keys=keys, args=args) == 0

    wait_ms = script(keys=keys, args=args)
    assert 0 < wait_ms <= 100

    time.sleep(wait_ms / 1000 + 0.02)
    assert script(keys=keys, args=args) == 0


def test_lua_bucket_state_expires_after_twice_the_fill_time(redis_client):
    script = redis_client.register_script(BUCKET_LUA)
    key = "bucket:lua-expiry"

    # Capacity 5 at 10 per second fills in 0.5 s, so the state lives for 1 s.
    assert script(keys=[key], args=[5, 10, 1]) == 0

    assert 0 < redis_client.pttl(key) <= 1000


def test_local_bucket_grants_burst_then_waits():
    clock = FakeClock()
    bucket = LocalTokenBucket(2, 1, clock=clock)

    assert bucket.try_take(1) == 0
    assert bucket.try_take(1) == 0
    assert bucket.try_take(1) == pytest.approx(1.0)

    clock.now += 0.5
    assert bucket.try_take(1) == pytest.approx(0.5)

    clock.now += 0.5
    assert bucket.try_take(1) == 0


def test_local_bucket_refill_never_exceeds_capacity():
    clock = FakeClock()
    bucket = LocalTokenBucket(2, 1, clock=clock)
    assert bucket.try_take(2) == 0

    clock.now += 100

    assert bucket.try_take(2) == 0
    assert bucket.try_take(1) == pytest.approx(1.0)


def test_local_bucket_rejects_bad_arguments():
    with pytest.raises(ValueError):
        LocalTokenBucket(0, 1)
    with pytest.raises(ValueError):
        LocalTokenBucket(1, 0)
    with pytest.raises(ValueError):
        LocalTokenBucket(2, 1).try_take(3)


async def test_acquire_paces_calls_at_the_configured_rate(async_redis):
    limiter = RateLimiter(async_redis)

    # Capacity 5 gives a headroom capacity of 4, and 100 per second gives 95 per second.
    start = time.monotonic()
    for _ in range(20):
        await limiter.acquire("paced", capacity=5, rate_per_sec=100)
    elapsed = time.monotonic() - start

    expected = (20 - 4) / 95
    assert 0.75 * expected <= elapsed <= 1.25 * expected, f"elapsed {elapsed:.3f}s, expected {expected:.3f}s"


async def test_two_limiters_share_one_bucket(async_redis):
    first = RateLimiter(async_redis)
    second = RateLimiter(async_redis)

    async def run(limiter: RateLimiter) -> None:
        for _ in range(10):
            await limiter.acquire("shared", capacity=5, rate_per_sec=100)

    start = time.monotonic()
    await asyncio.gather(run(first), run(second))
    elapsed = time.monotonic() - start

    expected = (20 - 4) / 95
    assert 0.75 * expected <= elapsed <= 1.25 * expected, f"elapsed {elapsed:.3f}s, expected {expected:.3f}s"


async def test_pause_makes_acquire_wait(async_redis):
    limiter = RateLimiter(async_redis)
    await limiter.pause("paused", 0.2)

    start = time.monotonic()
    await limiter.acquire("paused", capacity=5, rate_per_sec=100)
    elapsed = time.monotonic() - start

    assert elapsed >= 0.19


async def test_acquire_rejects_cost_above_usable_capacity(async_redis):
    limiter = RateLimiter(async_redis)

    with pytest.raises(ValueError):
        await limiter.acquire("too-big", capacity=1, rate_per_sec=10, cost=2)


async def test_unreachable_redis_falls_back_to_local_bucket(caplog):
    caplog.set_level(logging.WARNING)
    client = _unreachable_redis()
    limiter = RateLimiter(client, processes=2)

    # Local share: capacity (3 - 1) // 2 = 1 at 100 * 0.95 / 2 = 47.5 per second.
    start = time.monotonic()
    for _ in range(5):
        await limiter.acquire("down", capacity=3, rate_per_sec=100)
    elapsed = time.monotonic() - start
    await client.aclose()

    expected = 4 / 47.5
    assert 0.75 * expected <= elapsed <= 1.25 * expected, f"elapsed {elapsed:.3f}s, expected {expected:.3f}s"
    fallback_logs = [r for r in caplog.records if r.getMessage() == "ratelimit_fallback"]
    assert len(fallback_logs) == 1


async def test_unreachable_redis_pause_does_not_raise(caplog):
    caplog.set_level(logging.WARNING)
    client = _unreachable_redis()
    limiter = RateLimiter(client)

    await limiter.pause("down", 1.0)
    await client.aclose()

    assert any(r.getMessage() == "ratelimit_pause_failed" for r in caplog.records)
