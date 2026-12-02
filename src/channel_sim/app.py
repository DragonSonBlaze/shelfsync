from __future__ import annotations

import hashlib
import json
import os
import time
from collections.abc import Callable, Mapping
from datetime import datetime, timezone
from typing import Any

import uvicorn
from fastapi import Body, FastAPI, Header
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from channel_sim.config import Config, ConfigError
from channel_sim.delivery import make_http_sender
from channel_sim.state import Reply, SimState


class LineItemIn(BaseModel):
    sku: str
    quantity: int = Field(ge=1)


class OrderIn(BaseModel):
    id: str | None = None
    line_items: list[LineItemIn] = Field(min_length=1)


class AdjustIn(BaseModel):
    sku: str
    delta: int


class SetIn(BaseModel):
    sku: str
    quantity: int
    change_from: int | None = None


class ResetIn(BaseModel):
    stock: dict[str, int] = Field(default_factory=dict)


def create_app(
    environ: Mapping[str, str] | None = None,
    *,
    clock: Callable[[], float] = time.monotonic,
) -> FastAPI:
    config = Config.from_env(os.environ if environ is None else environ)
    app = FastAPI(title="channel-sim")
    app.state.sender = make_http_sender()
    state = SimState(config, clock, sender_source=lambda: app.state.sender)
    app.state.sim = state

    def reply_json(reply: Reply) -> JSONResponse:
        return JSONResponse(status_code=reply.status, content=reply.body, headers=reply.headers)

    @app.post("/admin/reset")
    async def admin_reset(payload: ResetIn) -> JSONResponse:
        return reply_json(await state.reset(payload.stock))

    @app.post("/admin/config")
    async def admin_config(updates: dict[str, Any] = Body(...)) -> JSONResponse:
        try:
            effective = state.update_config(updates)
        except ConfigError as exc:
            return JSONResponse(status_code=422, content={"error": "INVALID_CONFIG", "detail": str(exc)})
        return JSONResponse(content=effective)

    @app.get("/admin/log")
    async def admin_log(since: int = 0) -> dict[str, Any]:
        return {"events": state.log.since(since)}

    @app.post("/orders")
    async def create_order(payload: OrderIn) -> JSONResponse:
        lines = [(item.sku, item.quantity) for item in payload.line_items]
        return reply_json(await state.place_order(payload.id, lines))

    @app.post("/orders/{order_id}/cancel")
    async def cancel_order(order_id: str) -> JSONResponse:
        return reply_json(await state.cancel_order(order_id))

    @app.get("/orders")
    async def list_orders(since: datetime | None = None) -> JSONResponse:
        if since is not None and since.tzinfo is None:
            since = since.replace(tzinfo=timezone.utc)
        return reply_json(await state.list_orders(since))

    @app.post("/inventory/adjust")
    async def adjust(
        payload: AdjustIn,
        idempotency_key: str | None = Header(default=None),
    ) -> JSONResponse:
        if not idempotency_key:
            return JSONResponse(status_code=400, content={"error": "IDEMPOTENCY_KEY_REQUIRED"})
        return reply_json(
            await state.adjust(payload.sku, payload.delta, idempotency_key, _fingerprint(payload))
        )

    @app.post("/inventory/set")
    async def set_inventory(payload: SetIn) -> JSONResponse:
        return reply_json(await state.set_quantity(payload.sku, payload.quantity, payload.change_from))

    @app.get("/inventory")
    async def get_inventory() -> JSONResponse:
        return reply_json(await state.inventory())

    @app.get("/inventory/{sku}")
    async def get_inventory_item(sku: str) -> JSONResponse:
        return reply_json(await state.inventory_item(sku))

    return app


def _fingerprint(payload: BaseModel) -> str:
    canonical = json.dumps(payload.model_dump(), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


app = create_app()


def main() -> None:
    uvicorn.run(app, host="0.0.0.0", port=8000)
