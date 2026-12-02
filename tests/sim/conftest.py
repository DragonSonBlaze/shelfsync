from __future__ import annotations

import time
from collections.abc import Callable, Iterable

import httpx
import pytest
from fastapi import FastAPI

from channel_sim.app import create_app

FAST_ENV = {
    "SIM_DELAY_MIN": "0",
    "SIM_DELAY_MAX": "0",
    "SIM_RETRY_BASE": "0",
    "SIM_DUP_PROB": "0",
    "SIM_DUP_NEW_ID_PROB": "0",
    "SIM_DROP_PROB": "0",
}


class FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class Receiver:
    """Stands in for the ShelfSync webhook endpoint. Each outcome is an HTTP status or an exception."""

    def __init__(self, outcomes: Iterable[int | BaseException] = ()) -> None:
        self._outcomes = list(outcomes)
        self.calls: list[tuple[str, dict[str, str], bytes]] = []

    async def __call__(self, url: str, headers: dict[str, str], body: bytes) -> int:
        self.calls.append((url, dict(headers), body))
        outcome: int | BaseException = self._outcomes.pop(0) if self._outcomes else 200
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome


@pytest.fixture
def make_app(tmp_path) -> Callable[..., FastAPI]:
    def build(
        clock: Callable[[], float] | None = None,
        outcomes: Iterable[int | BaseException] = (),
        **env: str,
    ) -> FastAPI:
        environ = {**FAST_ENV, "SIM_LOG_PATH": str(tmp_path / "sim.jsonl"), **env}
        app = create_app(environ, clock=clock if clock is not None else time.monotonic)
        app.state.sender = Receiver(outcomes)
        return app

    return build


@pytest.fixture
def client_for() -> Callable[[FastAPI], httpx.AsyncClient]:
    def build(app: FastAPI) -> httpx.AsyncClient:
        return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://sim")

    return build


@pytest.fixture
def fake_clock() -> FakeClock:
    return FakeClock()
