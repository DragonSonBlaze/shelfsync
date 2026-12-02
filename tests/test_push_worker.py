from __future__ import annotations

import asyncio
import os
import time
from collections import Counter
from collections.abc import Awaitable, Callable
from typing import Any

import httpx
import pytest_asyncio
from fastapi import FastAPI
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from channel_sim.app import create_app
from shelfsync import ledger
from shelfsync.channels.base import PushResult
from shelfsync.ledger import OrderLine
from shelfsync.ratelimit import RateLimiter
from shelfsync.worker.push_worker import LaneDeps, channel_lane, claim_job, record_result

OWNER = "owner-1"
CHANNEL_IDS = ("a", "b", "c")


def base_url(channel_id: str) -> str:
    return f"http://sim-{channel_id}:8000"


class FakeLimiter:
    def __init__(self) -> None:
        self.pauses: list[tuple[str, float]] = []

    async def acquire(self, channel_id: str, capacity: int, rate_per_sec: float, cost: int = 1) -> None:
        return None

    async def pause(self, channel_id: str, seconds: float) -> None:
        self.pauses.append((channel_id, seconds))


class RoutingTransport(httpx.AsyncBaseTransport):
    """Sends each request to the in-process simulator app for its host, so no server runs."""

    def __init__(self, apps: dict[str, FastAPI]) -> None:
        self._by_host = {f"sim-{ch}": httpx.ASGITransport(app=app) for ch, app in apps.items()}

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        return await self._by_host[request.url.host].handle_async_request(request)


@pytest_asyncio.fixture
async def apool():
    # Async pools are bound to the event loop that opened them, so each test gets its own.
    pool = AsyncConnectionPool(
        conninfo=os.environ["DATABASE_URL"],
        kwargs={"row_factory": dict_row},
        min_size=1,
        max_size=10,
        open=False,
    )
    await pool.open()
    yield pool
    await pool.close()


def make_sim_factory(tmp_path) -> Callable[..., FastAPI]:
    def build(channel_id: str, **env: str) -> FastAPI:
        environ = {
            "SIM_CHANNEL_ID": channel_id,
            "SIM_LOG_PATH": str(tmp_path / f"sim-{channel_id}.jsonl"),
            "SIM_BUCKET_CAPACITY": "100000",
            "SIM_LEAK_PER_SEC": "100000",
            **env,
        }
        return create_app(environ, clock=time.monotonic)

    return build


# Sync helpers for seeding and inspection. The pool fixture is session-scoped and sync.


def seed_world(pool, stock: dict[str, int]) -> None:
    with pool.connection() as conn, conn.transaction():
        for ch in CHANNEL_IDS:
            ledger.create_channel(conn, ch, "sim", base_url(ch), f"whsec_{ch}")
        for sku, on_hand in stock.items():
            ledger.create_sku(conn, sku, sku, on_hand)
            for ch in CHANNEL_IDS:
                ledger.add_listing(conn, sku, ch, sku)


def place_order(pool, external_id: str, lines: list[OrderLine]) -> None:
    with pool.connection() as conn, conn.transaction():
        ledger.apply_order(conn, "a", external_id, lines, None)


def adjust_stock(pool, sku: str, delta: int, ref: str) -> None:
    with pool.connection() as conn, conn.transaction():
        ledger.apply_adjustment(conn, sku, delta, ref)


def execute_sql(pool, sql: str, params: tuple = ()) -> None:
    with pool.connection() as conn, conn.transaction():
        conn.execute(sql, params)


def query_rows(pool, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    with pool.connection() as conn:
        return conn.execute(sql, params).fetchall()


def query_one(pool, sql: str, params: tuple = ()) -> dict[str, Any]:
    return query_rows(pool, sql, params)[0]


def channel_row(pool, channel_id: str) -> dict[str, Any]:
    return query_one(
        pool,
        "SELECT channel_id, kind, base_url, rate_capacity, rate_per_sec FROM channel WHERE channel_id = %s",
        (channel_id,),
    )


def seconds_until_next_attempt(pool, batch_id) -> float:
    row = query_one(
        pool,
        "SELECT extract(epoch FROM next_attempt_at - now()) AS s FROM push_batch WHERE batch_id = %s",
        (batch_id,),
    )
    return float(row["s"])


# Async helpers for the lanes and the queue state.


def make_deps(apool, http: httpx.AsyncClient, redis) -> LaneDeps:
    return LaneDeps(
        apool=apool,
        http=http,
        limiter=RateLimiter(redis, processes=1),
        wake_redis=redis,
        stop=asyncio.Event(),
        worker_id="test-worker",
        lease_seconds=30,
    )


def start_lanes(deps: LaneDeps, channels: list[dict[str, Any]], lanes: int = 2) -> list[asyncio.Task]:
    return [asyncio.create_task(channel_lane(ch, lane, deps)) for ch in channels for lane in range(lanes)]


async def stop_lanes(deps: LaneDeps, tasks: list[asyncio.Task]) -> None:
    deps.stop.set()
    await asyncio.gather(*tasks)


async def wait_until(check: Callable[[], Awaitable[bool]], timeout: float = 20.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not await check():
        if loop.time() > deadline:
            raise AssertionError(f"condition not met within {timeout} seconds")
        await asyncio.sleep(0.05)


async def queue_is_empty(apool) -> bool:
    async with apool.connection() as conn:
        cur = await conn.execute(
            "SELECT (SELECT count(*) FROM pending_delta WHERE batch_id IS NULL) "
            "     + (SELECT count(*) FROM push_batch WHERE status = 'pending') AS open_work"
        )
        row = await cur.fetchone()
    return row["open_work"] == 0


async def some_batches_retried(apool) -> bool:
    async with apool.connection() as conn:
        cur = await conn.execute(
            "SELECT count(*) AS n FROM push_batch WHERE channel_id IN ('b', 'c') AND attempts >= 1"
        )
        row = await cur.fetchone()
    return row["n"] >= 2


async def drain(apool, deps: LaneDeps, channels: list[dict[str, Any]], lanes: int = 2) -> None:
    tasks = start_lanes(deps, channels, lanes)
    try:
        await wait_until(lambda: queue_is_empty(apool))
    finally:
        await stop_lanes(deps, tasks)


async def reset_sims(http: httpx.AsyncClient, stock: dict[str, int], channel_ids: list[str]) -> None:
    for ch in channel_ids:
        response = await http.post(f"{base_url(ch)}/admin/reset", json={"stock": stock})
        assert response.status_code == 200


async def set_sim_config(http: httpx.AsyncClient, channel_id: str, **updates: float) -> None:
    response = await http.post(f"{base_url(channel_id)}/admin/config", json=updates)
    assert response.status_code == 200


async def displayed(http: httpx.AsyncClient, channel_id: str, sku: str) -> int:
    response = await http.get(f"{base_url(channel_id)}/inventory/{sku}")
    return response.json()["quantity"]


async def applied_keys(http: httpx.AsyncClient, channel_id: str) -> list[str]:
    response = await http.get(f"{base_url(channel_id)}/admin/log", params={"since": 0})
    return [event["key"] for event in response.json()["events"] if event["type"] == "adjust_applied"]


async def claim_for_b(apool) -> dict[str, Any] | None:
    return await claim_job(apool, "b", OWNER, 30)


# Claim tests


async def test_claim_creates_a_batch_from_unbatched_deltas(pool, clean_db, apool):
    seed_world(pool, {"X": 10})
    place_order(pool, "ext-1", [OrderLine("X", 2)])

    job = await claim_for_b(apool)

    assert job is not None
    assert job["delta"] == -2
    assert job["external_ref"] == "X"
    assert job["attempts"] == 0
    batch = query_one(pool, "SELECT status, delta FROM push_batch WHERE batch_id = %s", (job["batch_id"],))
    assert batch == {"status": "pending", "delta": -2}
    linked = query_one(
        pool, "SELECT count(*) AS n FROM pending_delta WHERE batch_id = %s", (job["batch_id"],)
    )
    assert linked["n"] == 1


async def test_retry_returns_the_same_batch_and_ignores_later_deltas(pool, clean_db, apool):
    seed_world(pool, {"X": 10})
    place_order(pool, "ext-1", [OrderLine("X", 2)])
    first = await claim_for_b(apool)
    place_order(pool, "ext-2", [OrderLine("X", 1)])
    execute_sql(pool, "UPDATE listing SET lease_owner = NULL, lease_until = NULL WHERE channel_id = 'b'")

    second = await claim_for_b(apool)

    assert second is not None
    assert second["batch_id"] == first["batch_id"]
    assert second["delta"] == -2
    unbatched = query_one(
        pool, "SELECT count(*) AS n FROM pending_delta WHERE channel_id = 'b' AND batch_id IS NULL"
    )
    assert unbatched["n"] == 1


async def test_two_concurrent_claimers_never_lease_the_same_listing(pool, clean_db, apool):
    seed_world(pool, {"X": 10})
    place_order(pool, "ext-1", [OrderLine("X", 1)])

    results = await asyncio.gather(
        claim_job(apool, "b", "owner-1", 30), claim_job(apool, "b", "owner-2", 30)
    )

    assert sum(result is not None for result in results) == 1


async def test_claim_skips_a_batch_that_is_not_due(pool, clean_db, apool):
    seed_world(pool, {"X": 10})
    place_order(pool, "ext-1", [OrderLine("X", 2)])
    job = await claim_for_b(apool)
    execute_sql(pool, "UPDATE listing SET lease_owner = NULL, lease_until = NULL WHERE channel_id = 'b'")
    execute_sql(
        pool,
        "UPDATE push_batch SET next_attempt_at = now() + interval '1 hour' WHERE batch_id = %s",
        (job["batch_id"],),
    )
    assert await claim_for_b(apool) is None

    execute_sql(
        pool,
        "UPDATE push_batch SET next_attempt_at = now() - interval '1 second' WHERE batch_id = %s",
        (job["batch_id"],),
    )
    again = await claim_for_b(apool)
    assert again is not None
    assert again["batch_id"] == job["batch_id"]


async def test_claim_prefers_the_lowest_stock(pool, clean_db, apool):
    seed_world(pool, {"HIGH": 50, "LOW": 3})
    place_order(pool, "ext-1", [OrderLine("HIGH", 1), OrderLine("LOW", 1)])

    job = await claim_for_b(apool)

    assert job is not None
    assert job["sku_id"] == "LOW"


async def test_net_zero_batch_is_sent_without_a_call(pool, clean_db, apool):
    seed_world(pool, {"X": 10})
    place_order(pool, "ext-1", [OrderLine("X", 1)])
    adjust_stock(pool, "X", 1, "adj-1")

    assert await claim_for_b(apool) is None

    batch = query_one(pool, "SELECT status, delta FROM push_batch WHERE channel_id = 'b' AND sku_id = 'X'")
    assert batch == {"status": "sent", "delta": 0}
    unbatched = query_one(
        pool, "SELECT count(*) AS n FROM pending_delta WHERE channel_id = 'b' AND batch_id IS NULL"
    )
    assert unbatched["n"] == 0
    lease = query_one(pool, "SELECT lease_owner FROM listing WHERE channel_id = 'b' AND sku_id = 'X'")
    assert lease["lease_owner"] is None


# record_result tests


async def leased_batch_for_b(pool, apool) -> dict[str, Any]:
    seed_world(pool, {"X": 10})
    place_order(pool, "ext-1", [OrderLine("X", 2)])
    job = await claim_for_b(apool)
    assert job is not None
    return job


async def test_ok_marks_the_batch_sent_and_releases_the_lease(pool, clean_db, apool):
    job = await leased_batch_for_b(pool, apool)

    kind = await record_result(apool, job, PushResult("ok", 200), OWNER, FakeLimiter())

    assert kind == "ok"
    batch = query_one(
        pool,
        "SELECT status, sent_at IS NOT NULL AS has_sent_at, last_http_status "
        "FROM push_batch WHERE batch_id = %s",
        (job["batch_id"],),
    )
    assert batch == {"status": "sent", "has_sent_at": True, "last_http_status": 200}
    lease = query_one(pool, "SELECT lease_owner, lease_until FROM listing WHERE channel_id = 'b'")
    assert lease == {"lease_owner": None, "lease_until": None}


async def test_rate_limited_pauses_the_channel_and_delays_the_batch(pool, clean_db, apool):
    job = await leased_batch_for_b(pool, apool)
    limiter = FakeLimiter()

    kind = await record_result(apool, job, PushResult("rate_limited", 429, retry_after=3.0), OWNER, limiter)

    assert kind == "rate_limited"
    assert limiter.pauses == [("b", 3.0)]
    batch = query_one(pool, "SELECT status, attempts FROM push_batch WHERE batch_id = %s", (job["batch_id"],))
    assert batch == {"status": "pending", "attempts": 1}
    assert 2.0 < seconds_until_next_attempt(pool, job["batch_id"]) <= 3.0


async def test_retry_schedules_a_jittered_retry_within_the_ceiling(pool, clean_db, apool):
    job = await leased_batch_for_b(pool, apool)

    kind = await record_result(apool, job, PushResult("retry", 503, error="HTTP 503"), OWNER, FakeLimiter())

    assert kind == "retry"
    batch = query_one(
        pool,
        "SELECT status, attempts, last_error FROM push_batch WHERE batch_id = %s",
        (job["batch_id"],),
    )
    assert batch == {"status": "pending", "attempts": 1, "last_error": "HTTP 503"}
    # The first retry waits at most 0.5 s (0.5 * 2**0), so the next attempt is due soon.
    assert seconds_until_next_attempt(pool, job["batch_id"]) <= 0.5


async def test_retry_older_than_the_max_age_parks_the_batch_and_listing(pool, clean_db, apool):
    job = await leased_batch_for_b(pool, apool)
    execute_sql(
        pool,
        "UPDATE push_batch SET created_at = now() - interval '2 hours' WHERE batch_id = %s",
        (job["batch_id"],),
    )

    kind = await record_result(apool, job, PushResult("retry", 503, error="HTTP 503"), OWNER, FakeLimiter())

    assert kind == "retry"
    batch = query_one(pool, "SELECT status FROM push_batch WHERE batch_id = %s", (job["batch_id"],))
    assert batch == {"status": "parked"}
    listing = query_one(pool, "SELECT state, last_error FROM listing WHERE channel_id = 'b'")
    assert listing == {"state": "parked", "last_error": "HTTP 503"}


async def test_permanent_404_parks_the_batch_and_the_listing(pool, clean_db, apool):
    job = await leased_batch_for_b(pool, apool)

    kind = await record_result(
        apool, job, PushResult("permanent", 404, error="HTTP 404: UNKNOWN_SKU"), OWNER, FakeLimiter()
    )

    assert kind == "permanent"
    batch = query_one(
        pool, "SELECT status, last_http_status, last_error FROM push_batch WHERE batch_id = %s", (job["batch_id"],)
    )
    assert batch == {"status": "parked", "last_http_status": 404, "last_error": "HTTP 404: UNKNOWN_SKU"}
    listing = query_one(pool, "SELECT state, last_error FROM listing WHERE channel_id = 'b'")
    assert listing == {"state": "parked", "last_error": "HTTP 404: UNKNOWN_SKU"}


async def test_release_is_fenced_by_owner(pool, clean_db, apool):
    seed_world(pool, {"X": 10})
    place_order(pool, "ext-1", [OrderLine("X", 2)])
    stale = await claim_job(apool, "b", "owner-A", 30)
    assert stale is not None
    # Owner A's lease runs out, and owner B takes the same batch.
    execute_sql(
        pool,
        "UPDATE listing SET lease_until = now() - interval '1 second' WHERE channel_id = 'b'",
    )
    current = await claim_job(apool, "b", "owner-B", 30)
    assert current is not None
    assert current["batch_id"] == stale["batch_id"]

    await record_result(apool, stale, PushResult("ok", 200), "owner-A", FakeLimiter())

    lease = query_one(pool, "SELECT lease_owner FROM listing WHERE channel_id = 'b'")
    assert lease == {"lease_owner": "owner-B"}


# End to end, in process


async def test_orders_on_a_reach_b_and_c_as_batched_deltas(pool, clean_db, apool, async_redis, tmp_path):
    seed_world(pool, {"X": 10, "Y": 10})
    place_order(pool, "ext-1", [OrderLine("X", 2), OrderLine("Y", 1)])
    place_order(pool, "ext-2", [OrderLine("X", 3)])
    make_sim = make_sim_factory(tmp_path)
    apps = {"b": make_sim("b"), "c": make_sim("c")}

    async with httpx.AsyncClient(transport=RoutingTransport(apps)) as http:
        await reset_sims(http, {"X": 10, "Y": 10}, ["b", "c"])
        deps = make_deps(apool, http, async_redis)
        await drain(apool, deps, [channel_row(pool, "b"), channel_row(pool, "c")])

        for ch in ("b", "c"):
            assert await displayed(http, ch, "X") == 5
            assert await displayed(http, ch, "Y") == 9
    assert query_one(pool, "SELECT on_hand FROM sku WHERE sku_id = 'X'") == {"on_hand": 5}


async def test_apply_then_500_applies_each_batch_exactly_once(pool, clean_db, apool, async_redis, tmp_path):
    seed_world(pool, {"X": 10, "Y": 10})
    place_order(pool, "ext-1", [OrderLine("X", 2), OrderLine("Y", 1)])
    place_order(pool, "ext-2", [OrderLine("X", 3)])
    make_sim = make_sim_factory(tmp_path)
    apps = {ch: make_sim(ch, SIM_APPLY_THEN_500_PROB="1.0") for ch in ("b", "c")}

    async with httpx.AsyncClient(transport=RoutingTransport(apps)) as http:
        await reset_sims(http, {"X": 10, "Y": 10}, ["b", "c"])
        deps = make_deps(apool, http, async_redis)
        await drain(apool, deps, [channel_row(pool, "b"), channel_row(pool, "c")])

        for ch in ("b", "c"):
            batch_ids = [
                str(row["batch_id"])
                for row in query_rows(pool, "SELECT batch_id FROM push_batch WHERE channel_id = %s", (ch,))
            ]
            # Each batch key is applied once, even though every first call returned 500.
            assert Counter(await applied_keys(http, ch)) == Counter(batch_ids)
            assert await displayed(http, ch, "X") == 5


async def test_batches_retry_through_channel_errors_then_succeed(pool, clean_db, apool, async_redis, tmp_path):
    seed_world(pool, {"X": 10})
    place_order(pool, "ext-1", [OrderLine("X", 2)])
    make_sim = make_sim_factory(tmp_path)
    apps = {ch: make_sim(ch, SIM_ERROR_PROB="1.0") for ch in ("b", "c")}

    async with httpx.AsyncClient(transport=RoutingTransport(apps)) as http:
        await reset_sims(http, {"X": 10}, ["b", "c"])
        deps = make_deps(apool, http, async_redis)
        tasks = start_lanes(deps, [channel_row(pool, "b"), channel_row(pool, "c")])
        try:
            await wait_until(lambda: some_batches_retried(apool))
            # A new order lands while the first batch is still failing. It must go in a new batch.
            place_order(pool, "ext-2", [OrderLine("X", 1)])
            await set_sim_config(http, "b", error_prob=0.0)
            await set_sim_config(http, "c", error_prob=0.0)
            await wait_until(lambda: queue_is_empty(apool))
        finally:
            await stop_lanes(deps, tasks)

        for ch in ("b", "c"):
            batch_ids = [
                str(row["batch_id"])
                for row in query_rows(pool, "SELECT batch_id FROM push_batch WHERE channel_id = %s", (ch,))
            ]
            assert len(batch_ids) == 2
            assert Counter(await applied_keys(http, ch)) == Counter(batch_ids)
            assert await displayed(http, ch, "X") == 7
