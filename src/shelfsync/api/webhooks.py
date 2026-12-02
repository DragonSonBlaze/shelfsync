from __future__ import annotations

import json
from typing import Any

from fastapi import APIRouter, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse
from psycopg.types.json import Jsonb

from shelfsync import db
from shelfsync.hmac_sig import verify

router = APIRouter()

ALLOWED_TOPICS = frozenset({"orders/create", "orders/cancelled"})
MAX_DELIVERY_ID_LENGTH = 200


def _channel_secret(channel_id: str) -> str | None:
    with db.get_pool().connection() as conn:
        row = conn.execute(
            "SELECT webhook_secret FROM channel WHERE channel_id = %s", (channel_id,)
        ).fetchone()
    return None if row is None else row["webhook_secret"]


def _store_event(channel_id: str, delivery_id: str, topic: str, payload: dict[str, Any]) -> bool:
    # The unique key on (channel, delivery) makes a redelivery a no-op. Only the insert
    # happens here: the ledger is updated later by the order worker.
    with db.get_pool().connection() as conn, conn.transaction():
        row = conn.execute(
            "INSERT INTO inbound_event (channel_id, delivery_id, topic, payload) "
            "VALUES (%s, %s, %s, %s) "
            "ON CONFLICT (channel_id, delivery_id) DO NOTHING RETURNING id",
            (channel_id, delivery_id, topic, Jsonb(payload)),
        ).fetchone()
    return row is not None


def _bad_request(message: str) -> JSONResponse:
    return JSONResponse(status_code=400, content={"error": message})


@router.post("/webhooks/{channel_id}")
async def receive_webhook(channel_id: str, request: Request) -> JSONResponse:
    body = await request.body()

    secret = await run_in_threadpool(_channel_secret, channel_id)
    if secret is None:
        return JSONResponse(status_code=404, content={"error": "unknown_channel"})

    if not verify(secret, body, request.headers.get("X-Channel-Hmac-Sha256")):
        return JSONResponse(status_code=401, content={"error": "invalid_signature"})

    topic = request.headers.get("X-Channel-Topic")
    if topic not in ALLOWED_TOPICS:
        return _bad_request("invalid_topic")

    delivery_id = request.headers.get("X-Channel-Delivery-Id", "")
    if not 1 <= len(delivery_id) <= MAX_DELIVERY_ID_LENGTH:
        return _bad_request("invalid_delivery_id")

    try:
        payload = json.loads(body)
    except ValueError:
        return _bad_request("invalid_json")
    if not isinstance(payload, dict):
        return _bad_request("payload_not_an_object")

    inserted = await run_in_threadpool(_store_event, channel_id, delivery_id, topic, payload)
    status = "accepted" if inserted else "duplicate"
    return JSONResponse(status_code=200, content={"status": status})
