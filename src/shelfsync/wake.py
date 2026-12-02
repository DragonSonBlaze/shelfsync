from __future__ import annotations

import asyncio
import threading
from collections.abc import Iterable

from redis import Redis
from redis.asyncio import Redis as AsyncRedis
from redis.exceptions import RedisError

from shelfsync.log import get_logger

log = get_logger(__name__)

WAKE_LIST_MAX_LENGTH = 100
_sync_clients: dict[str, Redis] = {}
_sync_clients_lock = threading.Lock()


def _wake_key(channel_id: str) -> str:
    return f"wake:{channel_id}"


def _sync_client(redis_url: str) -> Redis:
    # One client per URL, short timeouts, so a wake-up never stalls the order worker.
    with _sync_clients_lock:
        client = _sync_clients.get(redis_url)
        if client is None:
            client = Redis.from_url(redis_url, socket_timeout=0.2, socket_connect_timeout=0.2)
            _sync_clients[redis_url] = client
        return client


def wake_sync(redis_url: str, channel_ids: Iterable[str]) -> None:
    channels = list(channel_ids)
    if not channels:
        return
    try:
        pipe = _sync_client(redis_url).pipeline(transaction=False)
        for channel_id in channels:
            key = _wake_key(channel_id)
            pipe.lpush(key, 1)
            # Only the newest wake-ups matter, so the list is capped to keep Redis small.
            pipe.ltrim(key, 0, WAKE_LIST_MAX_LENGTH - 1)
        pipe.execute()
    except (RedisError, OSError) as exc:
        log.warning("wake_failed", extra={"channel_ids": channels, "error": repr(exc)})


async def wait_for_wake(redis: AsyncRedis, channel_id: str, timeout: float = 1.0) -> bool:
    try:
        popped = await redis.brpop(_wake_key(channel_id), timeout=timeout)
    except (RedisError, OSError) as exc:
        log.warning("wake_wait_failed", extra={"channel_id": channel_id, "error": repr(exc)})
        await asyncio.sleep(timeout)
        return False
    return popped is not None
