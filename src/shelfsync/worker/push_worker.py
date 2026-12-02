from __future__ import annotations

import asyncio
import random
import signal
import uuid
from dataclasses import dataclass
from typing import Any

import httpx
from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool
from redis.asyncio import Redis

from shelfsync import db, wake
from shelfsync.channels import make_client
from shelfsync.channels.base import PushResult
from shelfsync.config import get_settings
from shelfsync.log import get_logger
from shelfsync.ratelimit import RateLimiter

log = get_logger(__name__)

WAKE_WAIT_SECONDS = 1.0
# The wake client must time out after the BRPOP wait, not during it.
WAKE_SOCKET_TIMEOUT = 3.0
LIMITER_SOCKET_TIMEOUT = 0.2
LANE_ERROR_BACKOFF_SECONDS = 1.0
RETRY_CEILING_SECONDS = 60.0

# Leases the next listing with work. Low stock goes first. SKIP LOCKED lets lanes of the
# same channel pick different listings instead of queueing behind each other.
CLAIM_LEASE_SQL = """
WITH cand AS (
  SELECT l.sku_id, l.channel_id
    FROM listing l JOIN sku s USING (sku_id)
   WHERE l.channel_id = %(ch)s AND l.state = 'ok'
     AND (l.lease_until IS NULL OR l.lease_until < now())
     AND ( EXISTS (SELECT 1 FROM push_batch b
                    WHERE b.sku_id = l.sku_id AND b.channel_id = l.channel_id
                      AND b.status = 'pending' AND b.next_attempt_at <= now())
        OR ( NOT EXISTS (SELECT 1 FROM push_batch b
                          WHERE b.sku_id = l.sku_id AND b.channel_id = l.channel_id AND b.status = 'pending')
             AND EXISTS (SELECT 1 FROM pending_delta d
                          WHERE d.sku_id = l.sku_id AND d.channel_id = l.channel_id AND d.batch_id IS NULL)))
   ORDER BY s.on_hand ASC, l.sku_id
   LIMIT 1
   FOR UPDATE OF l SKIP LOCKED)
UPDATE listing SET lease_owner = %(owner)s, lease_until = now() + make_interval(secs => %(lease)s)
  FROM cand WHERE listing.sku_id = cand.sku_id AND listing.channel_id = cand.channel_id
RETURNING listing.sku_id, listing.channel_id, listing.external_ref
"""


@dataclass(frozen=True)
class LaneDeps:
    apool: AsyncConnectionPool
    http: httpx.AsyncClient
    limiter: RateLimiter
    wake_redis: Redis
    stop: asyncio.Event
    worker_id: str
    lease_seconds: int


async def claim_job(
    apool: AsyncConnectionPool, channel_id: str, owner: str, lease_seconds: int
) -> dict[str, Any] | None:
    async with apool.connection() as conn, conn.transaction():
        listing = await _lease_next_listing(conn, channel_id, owner, lease_seconds)
        if listing is None:
            return None
        pending = await _pending_batch(conn, listing)
        if pending is not None:
            # A retry sends the same key and body, so the batch is never rebuilt.
            return _job(listing, pending)
        return await _build_batch(conn, listing, owner)


async def record_result(
    apool: AsyncConnectionPool,
    job: dict[str, Any],
    result: PushResult,
    owner: str,
    limiter: RateLimiter,
) -> str:
    pause_seconds: float | None = None
    async with apool.connection() as conn, conn.transaction():
        if result.kind == "ok":
            await _mark_sent(conn, job, result)
        elif result.kind == "rate_limited":
            pause_seconds = result.retry_after if result.retry_after is not None else 1.0
            await _schedule_retry(conn, job, result, pause_seconds)
        elif result.kind == "retry":
            if await _batch_too_old(conn, job):
                await _park(conn, job, result)
            else:
                await _schedule_retry(conn, job, result, _retry_delay(job["attempts"]))
        else:
            await _park(conn, job, result)
        # Fenced by owner: a worker whose lease expired must not clear a newer owner's lease.
        await _release_lease(conn, job, owner)
    if pause_seconds is not None:
        await limiter.pause(job["channel_id"], pause_seconds)
    if result.kind != "ok":
        log.warning(
            "push_result_not_ok",
            extra={
                "batch_id": str(job["batch_id"]),
                "channel_id": job["channel_id"],
                "result": result.kind,
                "http_status": result.http_status,
                "attempts": job["attempts"] + 1,
            },
        )
    return result.kind


async def channel_lane(channel: dict[str, Any], lane: int, deps: LaneDeps) -> None:
    channel_id = channel["channel_id"]
    owner = f"{deps.worker_id}:{channel_id}:{lane}"
    client = make_client(channel, deps.http)
    capacity = int(channel["rate_capacity"])
    rate = float(channel["rate_per_sec"])
    while not deps.stop.is_set():
        try:
            job = await claim_job(deps.apool, channel_id, owner, deps.lease_seconds)
            if job is None:
                await wake.wait_for_wake(deps.wake_redis, channel_id, WAKE_WAIT_SECONDS)
                continue
            # The channel call runs with no transaction or connection held.
            await deps.limiter.acquire(channel_id, capacity, rate)
            result = await client.adjust(job["external_ref"], job["delta"], str(job["batch_id"]))
            await record_result(deps.apool, job, result, owner, deps.limiter)
        except Exception:
            # An unexpected error must not kill the lane. A lease left behind by it expires on its own.
            log.exception("push_lane_error", extra={"channel_id": channel_id, "lane": lane})
            await asyncio.sleep(LANE_ERROR_BACKOFF_SECONDS)


async def run(stop: asyncio.Event) -> None:
    settings = get_settings()
    apool = await db.get_async_pool()
    http = httpx.AsyncClient(timeout=settings.channel_call_timeout)
    limiter_redis = Redis.from_url(
        settings.redis_url,
        socket_timeout=LIMITER_SOCKET_TIMEOUT,
        socket_connect_timeout=LIMITER_SOCKET_TIMEOUT,
    )
    wake_redis = Redis.from_url(
        settings.redis_url,
        socket_timeout=WAKE_SOCKET_TIMEOUT,
        socket_connect_timeout=LIMITER_SOCKET_TIMEOUT,
    )
    try:
        channels = await _load_sim_channels(apool)
        deps = LaneDeps(
            apool=apool,
            http=http,
            limiter=RateLimiter(limiter_redis, settings.push_processes),
            wake_redis=wake_redis,
            stop=stop,
            worker_id=settings.worker_id,
            lease_seconds=settings.lease_seconds,
        )
        log.info(
            "push_worker_started",
            extra={
                "channels": [channel["channel_id"] for channel in channels],
                "lanes_per_channel": settings.push_lanes_per_channel,
            },
        )
        async with asyncio.TaskGroup() as group:
            for channel in channels:
                for lane in range(settings.push_lanes_per_channel):
                    group.create_task(channel_lane(channel, lane, deps))
    finally:
        await http.aclose()
        await limiter_redis.aclose()
        await wake_redis.aclose()
        await db.close_async_pool()


def main() -> None:
    asyncio.run(_serve())


async def _serve() -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    await run(stop)


async def _load_sim_channels(apool: AsyncConnectionPool) -> list[dict[str, Any]]:
    async with apool.connection() as conn:
        cur = await conn.execute(
            "SELECT channel_id, kind, base_url, rate_capacity, rate_per_sec "
            "FROM channel WHERE kind = 'sim' ORDER BY channel_id"
        )
        return await cur.fetchall()


async def _lease_next_listing(
    conn: AsyncConnection, channel_id: str, owner: str, lease_seconds: int
) -> dict[str, Any] | None:
    cur = await conn.execute(
        CLAIM_LEASE_SQL, {"ch": channel_id, "owner": owner, "lease": lease_seconds}
    )
    return await cur.fetchone()


async def _pending_batch(conn: AsyncConnection, listing: dict[str, Any]) -> dict[str, Any] | None:
    cur = await conn.execute(
        "SELECT batch_id, delta, attempts, created_at FROM push_batch "
        "WHERE sku_id = %(sku)s AND channel_id = %(ch)s AND status = 'pending'",
        {"sku": listing["sku_id"], "ch": listing["channel_id"]},
    )
    return await cur.fetchone()


async def _build_batch(conn: AsyncConnection, listing: dict[str, Any], owner: str) -> dict[str, Any] | None:
    params = {"sku": listing["sku_id"], "ch": listing["channel_id"]}
    cur = await conn.execute(
        "SELECT id, delta FROM pending_delta "
        "WHERE sku_id = %(sku)s AND channel_id = %(ch)s AND batch_id IS NULL "
        "ORDER BY id FOR UPDATE",
        params,
    )
    rows = await cur.fetchall()
    if not rows:
        await _release_lease(conn, listing, owner)
        return None

    total = sum(row["delta"] for row in rows)
    net_zero = total == 0
    batch_id = uuid.uuid4()
    cur = await conn.execute(
        "INSERT INTO push_batch (batch_id, sku_id, channel_id, delta, status, sent_at) "
        "VALUES (%(batch_id)s, %(sku)s, %(ch)s, %(delta)s, %(status)s, "
        "        CASE WHEN %(net_zero)s THEN now() END) "
        "RETURNING batch_id, delta, attempts, created_at",
        {
            "batch_id": batch_id,
            "sku": listing["sku_id"],
            "ch": listing["channel_id"],
            "delta": total,
            "status": "sent" if net_zero else "pending",
            "net_zero": net_zero,
        },
    )
    batch = await cur.fetchone()
    # Assign by id, not by "batch_id IS NULL": an order worker may insert deltas after the SELECT above,
    # and those must stay out of this batch.
    await conn.execute(
        "UPDATE pending_delta SET batch_id = %(batch_id)s WHERE id = ANY(%(ids)s)",
        {"batch_id": batch_id, "ids": [row["id"] for row in rows]},
    )
    if net_zero:
        # Nothing to tell the channel, so the batch is sent already and the lease is released here.
        await _release_lease(conn, listing, owner)
        return None
    return _job(listing, batch)


async def _mark_sent(conn: AsyncConnection, job: dict[str, Any], result: PushResult) -> None:
    await conn.execute(
        "UPDATE push_batch SET status = 'sent', sent_at = now(), attempts = attempts + 1, "
        "last_http_status = %(http)s, last_error = NULL WHERE batch_id = %(batch_id)s",
        {"http": result.http_status, "batch_id": job["batch_id"]},
    )


async def _schedule_retry(
    conn: AsyncConnection, job: dict[str, Any], result: PushResult, delay_seconds: float
) -> None:
    await conn.execute(
        "UPDATE push_batch SET attempts = attempts + 1, "
        "next_attempt_at = now() + make_interval(secs => %(delay)s), "
        "last_http_status = %(http)s, last_error = %(error)s WHERE batch_id = %(batch_id)s",
        {
            "delay": delay_seconds,
            "http": result.http_status,
            "error": result.error,
            "batch_id": job["batch_id"],
        },
    )


async def _batch_too_old(conn: AsyncConnection, job: dict[str, Any]) -> bool:
    cur = await conn.execute(
        "SELECT now() - created_at > make_interval(secs => %(max_age)s) AS too_old "
        "FROM push_batch WHERE batch_id = %(batch_id)s",
        {"max_age": get_settings().batch_max_age_seconds, "batch_id": job["batch_id"]},
    )
    row = await cur.fetchone()
    return bool(row["too_old"])


async def _park(conn: AsyncConnection, job: dict[str, Any], result: PushResult) -> None:
    # Parking the listing as well as the batch stops new batches for it, so the stuck
    # deltas stay visible until the reconciler repairs the listing.
    error = result.error or f"parked after {result.kind}"
    await conn.execute(
        "UPDATE push_batch SET status = 'parked', attempts = attempts + 1, "
        "last_http_status = %(http)s, last_error = %(error)s WHERE batch_id = %(batch_id)s",
        {"http": result.http_status, "error": error, "batch_id": job["batch_id"]},
    )
    await conn.execute(
        "UPDATE listing SET state = 'parked', last_error = %(error)s "
        "WHERE sku_id = %(sku)s AND channel_id = %(ch)s",
        {"error": error, "sku": job["sku_id"], "ch": job["channel_id"]},
    )


async def _release_lease(conn: AsyncConnection, job_or_listing: dict[str, Any], owner: str) -> None:
    await conn.execute(
        "UPDATE listing SET lease_owner = NULL, lease_until = NULL "
        "WHERE sku_id = %(sku)s AND channel_id = %(ch)s AND lease_owner = %(owner)s",
        {"sku": job_or_listing["sku_id"], "ch": job_or_listing["channel_id"], "owner": owner},
    )


def _job(listing: dict[str, Any], batch: dict[str, Any]) -> dict[str, Any]:
    return {
        "batch_id": batch["batch_id"],
        "sku_id": listing["sku_id"],
        "channel_id": listing["channel_id"],
        "external_ref": listing["external_ref"],
        "delta": batch["delta"],
        "attempts": batch["attempts"],
        "created_at": batch["created_at"],
    }


def _retry_delay(attempts: int) -> float:
    # Full jitter: a random wait below an exponential ceiling, so lanes don't retry in step.
    # The exponent is capped so the float ceiling can't overflow.
    ceiling = min(RETRY_CEILING_SECONDS, 0.5 * 2.0 ** min(attempts, 30))
    return random.uniform(0.0, ceiling)
