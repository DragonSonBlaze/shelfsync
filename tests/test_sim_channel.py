from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Callable
from pathlib import Path

import httpx
import pytest
import pytest_asyncio
from fastapi import FastAPI

from channel_sim.app import create_app
from shelfsync.channels import SimChannel, make_client
from shelfsync.channels.base import PushResult

BASE_URL = "http://sim"


@pytest.fixture
def build_app(tmp_path: Path) -> Callable[..., FastAPI]:
    def build(**env: str) -> FastAPI:
        environ = {"SIM_LOG_PATH": str(tmp_path / "sim.jsonl"), **env}
        return create_app(environ, clock=time.monotonic)

    return build


@pytest_asyncio.fixture
async def open_clients() -> AsyncIterator[list[httpx.AsyncClient]]:
    clients: list[httpx.AsyncClient] = []
    yield clients
    for client in clients:
        await client.aclose()


def in_process(app: FastAPI, clients: list[httpx.AsyncClient]) -> tuple[SimChannel, httpx.AsyncClient]:
    http = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=BASE_URL)
    clients.append(http)
    return SimChannel(BASE_URL, http), http


async def set_stock(http: httpx.AsyncClient, stock: dict[str, int]) -> None:
    response = await http.post("/admin/reset", json={"stock": stock})
    assert response.status_code == 200


async def test_200_is_ok_and_applies_the_delta(build_app, open_clients):
    channel, http = in_process(build_app(), open_clients)
    await set_stock(http, {"SKU-1": 10})

    result = await channel.adjust("SKU-1", -3, "key-1")

    assert result == PushResult("ok", 200)
    assert await channel.get_quantity("SKU-1") == 7


async def test_get_quantity_is_none_for_unknown_sku(build_app, open_clients):
    channel, http = in_process(build_app(), open_clients)
    await set_stock(http, {"SKU-1": 10})

    assert await channel.get_quantity("NOPE") is None


async def test_429_is_rate_limited_with_retry_after(build_app, open_clients):
    channel, http = in_process(build_app(SIM_BUCKET_CAPACITY="1", SIM_LEAK_PER_SEC="0.5"), open_clients)
    await set_stock(http, {"SKU-1": 10})
    assert (await channel.adjust("SKU-1", -1, "key-1")).kind == "ok"

    result = await channel.adjust("SKU-1", -1, "key-2")

    assert result.kind == "rate_limited"
    assert result.http_status == 429
    assert result.retry_after == 2.0


async def test_409_for_a_key_still_in_progress_is_retry(build_app, open_clients):
    channel, http = in_process(build_app(SIM_ADJUST_LATENCY="0.3"), open_clients)
    await set_stock(http, {"SKU-1": 10})

    first = asyncio.create_task(channel.adjust("SKU-1", -1, "key-1"))
    await asyncio.sleep(0.05)
    second = await channel.adjust("SKU-1", -1, "key-1")

    assert second.kind == "retry"
    assert second.http_status == 409
    assert (await first).kind == "ok"


async def test_503_is_retry_and_changes_nothing(build_app, open_clients):
    channel, http = in_process(build_app(SIM_ERROR_PROB="1.0"), open_clients)
    await set_stock(http, {"SKU-1": 10})

    result = await channel.adjust("SKU-1", -1, "key-1")

    assert result.kind == "retry"
    assert result.http_status == 503
    assert await channel.get_quantity("SKU-1") == 10


async def test_500_after_applying_is_retry_and_the_change_stays(build_app, open_clients):
    channel, http = in_process(build_app(SIM_APPLY_THEN_500_PROB="1.0"), open_clients)
    await set_stock(http, {"SKU-1": 10})

    result = await channel.adjust("SKU-1", -1, "key-1")

    assert result.kind == "retry"
    assert result.http_status == 500
    assert await channel.get_quantity("SKU-1") == 9


async def test_404_unknown_sku_is_permanent(build_app, open_clients):
    channel, http = in_process(build_app(), open_clients)
    await set_stock(http, {"SKU-1": 10})

    result = await channel.adjust("NOPE", -1, "key-1")

    assert result.kind == "permanent"
    assert result.http_status == 404
    assert result.error is not None


async def test_422_same_key_different_body_is_permanent(build_app, open_clients):
    channel, http = in_process(build_app(), open_clients)
    await set_stock(http, {"SKU-1": 10})
    assert (await channel.adjust("SKU-1", -1, "key-1")).kind == "ok"

    result = await channel.adjust("SKU-1", -2, "key-1")

    assert result.kind == "permanent"
    assert result.http_status == 422
    assert await channel.get_quantity("SKU-1") == 9


class RaisingTransport(httpx.AsyncBaseTransport):
    def __init__(self, error: Exception) -> None:
        self._error = error

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        raise self._error


@pytest.mark.parametrize("error", [httpx.ConnectError("connection refused"), httpx.ReadTimeout("too slow")])
async def test_timeouts_and_connection_errors_are_retry(error):
    http = httpx.AsyncClient(transport=RaisingTransport(error), base_url=BASE_URL)
    try:
        result = await SimChannel(BASE_URL, http).adjust("SKU-1", -1, "key-1")
    finally:
        await http.aclose()

    assert result.kind == "retry"
    assert result.http_status is None
    assert result.error is not None


async def test_make_client_picks_sim_for_sim_kind(open_clients):
    http = httpx.AsyncClient()
    open_clients.append(http)

    client = make_client({"channel_id": "b", "kind": "sim", "base_url": BASE_URL}, http)

    assert isinstance(client, SimChannel)


async def test_make_client_rejects_unknown_kind(open_clients):
    http = httpx.AsyncClient()
    open_clients.append(http)

    with pytest.raises(ValueError, match="shopify"):
        make_client({"channel_id": "b", "kind": "shopify", "base_url": BASE_URL}, http)
