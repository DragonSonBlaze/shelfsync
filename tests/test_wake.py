from __future__ import annotations

import asyncio
import logging
import os
import time

from redis.asyncio import Redis as AsyncRedis

from shelfsync.wake import wait_for_wake, wake_sync

CLOSED_PORT_URL = "redis://localhost:6399/0"


def _redis_url() -> str:
    return os.environ["REDIS_URL"]


async def test_wake_sync_then_wait_returns_true(async_redis):
    wake_sync(_redis_url(), ["t-wake"])

    assert await wait_for_wake(async_redis, "t-wake", 1.0) is True


async def test_wait_returns_true_when_woken_during_the_wait(async_redis):
    waiter = asyncio.create_task(wait_for_wake(async_redis, "t-late", 2.0))
    await asyncio.sleep(0.1)

    start = time.monotonic()
    wake_sync(_redis_url(), ["t-late"])
    result = await waiter
    elapsed = time.monotonic() - start

    assert result is True
    assert elapsed < 1.0


async def test_wait_returns_false_after_the_timeout(async_redis):
    start = time.monotonic()
    result = await wait_for_wake(async_redis, "t-quiet", 0.5)
    elapsed = time.monotonic() - start

    # BRPOP's server-side timeout adds a few tens of milliseconds, so the upper bound is loose.
    assert result is False
    assert 0.4 <= elapsed <= 0.75, f"elapsed {elapsed:.3f}s, expected about 0.5s"


async def test_wake_list_is_trimmed_to_100(redis_client):
    wake_sync(_redis_url(), ["t-trim"] * 150)

    assert redis_client.llen("wake:t-trim") == 100


def test_wake_sync_swallows_redis_errors(caplog):
    caplog.set_level(logging.WARNING)

    wake_sync(CLOSED_PORT_URL, ["t-down"])

    assert any(r.getMessage() == "wake_failed" for r in caplog.records)


async def test_wait_for_wake_on_unreachable_redis_returns_false_after_timeout(caplog):
    caplog.set_level(logging.WARNING)
    client = AsyncRedis.from_url(CLOSED_PORT_URL, socket_timeout=0.2, socket_connect_timeout=0.2)

    start = time.monotonic()
    result = await wait_for_wake(client, "t-down", 0.3)
    elapsed = time.monotonic() - start
    await client.aclose()

    assert result is False
    assert 0.225 <= elapsed <= 0.375, f"elapsed {elapsed:.3f}s, expected about 0.3s"
    assert any(r.getMessage() == "wake_wait_failed" for r in caplog.records)
