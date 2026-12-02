from __future__ import annotations

import json

import pytest
from fastapi.testclient import TestClient

from shelfsync import ledger
from shelfsync.api.app import app
from shelfsync.hmac_sig import sign, verify

SECRET = "whsec_a"
ORDER = {"id": 1001, "created_at": "2026-12-02T10:00:00Z", "line_items": [{"sku": "X", "quantity": 2}]}


def _body(payload: dict) -> bytes:
    return json.dumps(payload).encode("utf-8")


def _headers(body: bytes, *, secret: str = SECRET, topic: str = "orders/create", delivery_id: str = "delivery-1") -> dict[str, str]:
    return {
        "Content-Type": "application/json",
        "X-Channel-Topic": topic,
        "X-Channel-Delivery-Id": delivery_id,
        "X-Channel-Hmac-Sha256": sign(secret, body),
    }


@pytest.fixture
def client(pool, clean_db) -> TestClient:
    with pool.connection() as conn, conn.transaction():
        ledger.create_channel(conn, "a", "sim", "http://sim-a:8000", SECRET)
    return TestClient(app)


def _count_events(pool) -> int:
    with pool.connection() as conn:
        return conn.execute("SELECT COUNT(*) AS n FROM inbound_event").fetchone()["n"]


def _count_orders(pool) -> int:
    with pool.connection() as conn:
        return conn.execute("SELECT COUNT(*) AS n FROM orders").fetchone()["n"]


def test_valid_signature_is_accepted_and_stored_without_ledger_work(client, pool):
    body = _body(ORDER)

    response = client.post("/webhooks/a", content=body, headers=_headers(body))

    assert response.status_code == 200
    assert response.json() == {"status": "accepted"}
    assert _count_events(pool) == 1
    assert _count_orders(pool) == 0
    with pool.connection() as conn:
        row = conn.execute(
            "SELECT channel_id, delivery_id, topic, payload, status FROM inbound_event"
        ).fetchone()
    assert row["channel_id"] == "a"
    assert row["delivery_id"] == "delivery-1"
    assert row["topic"] == "orders/create"
    assert row["payload"] == ORDER
    assert row["status"] == "new"


def test_same_delivery_id_again_is_a_duplicate(client, pool):
    body = _body(ORDER)

    first = client.post("/webhooks/a", content=body, headers=_headers(body))
    second = client.post("/webhooks/a", content=body, headers=_headers(body))

    assert first.json() == {"status": "accepted"}
    assert second.status_code == 200
    assert second.json() == {"status": "duplicate"}
    assert _count_events(pool) == 1


def test_different_delivery_id_is_a_new_event(client, pool):
    body = _body(ORDER)

    client.post("/webhooks/a", content=body, headers=_headers(body, delivery_id="d-1"))
    second = client.post("/webhooks/a", content=body, headers=_headers(body, delivery_id="d-2"))

    assert second.json() == {"status": "accepted"}
    assert _count_events(pool) == 2


def test_wrong_secret_is_rejected_with_401(client, pool):
    body = _body(ORDER)

    response = client.post("/webhooks/a", content=body, headers=_headers(body, secret="whsec_other"))

    assert response.status_code == 401
    assert _count_events(pool) == 0


def test_missing_signature_is_rejected_with_401(client, pool):
    body = _body(ORDER)
    headers = _headers(body)
    del headers["X-Channel-Hmac-Sha256"]

    response = client.post("/webhooks/a", content=body, headers=headers)

    assert response.status_code == 401
    assert _count_events(pool) == 0


def test_tampered_body_is_rejected_with_401(client, pool):
    body = _body(ORDER)
    tampered = _body({**ORDER, "line_items": [{"sku": "X", "quantity": 9}]})

    response = client.post("/webhooks/a", content=tampered, headers=_headers(body))

    assert response.status_code == 401
    assert _count_events(pool) == 0


def test_unknown_channel_is_404(client, pool):
    body = _body(ORDER)

    response = client.post("/webhooks/nope", content=body, headers=_headers(body, secret="whsec_nope"))

    assert response.status_code == 404
    assert _count_events(pool) == 0


def test_cancel_topic_is_accepted(client, pool):
    body = _body({"id": 1001, "cancelled_at": "2026-12-02T11:00:00Z"})

    response = client.post(
        "/webhooks/a", content=body, headers=_headers(body, topic="orders/cancelled", delivery_id="c-1")
    )

    assert response.status_code == 200
    assert response.json() == {"status": "accepted"}


def test_unknown_topic_is_400(client, pool):
    body = _body(ORDER)

    response = client.post("/webhooks/a", content=body, headers=_headers(body, topic="orders/paid"))

    assert response.status_code == 400
    assert _count_events(pool) == 0


def test_missing_topic_is_400(client, pool):
    body = _body(ORDER)
    headers = _headers(body)
    del headers["X-Channel-Topic"]

    response = client.post("/webhooks/a", content=body, headers=headers)

    assert response.status_code == 400
    assert _count_events(pool) == 0


@pytest.mark.parametrize("delivery_id", ["", "x" * 201])
def test_bad_delivery_id_is_400(client, pool, delivery_id):
    body = _body(ORDER)

    response = client.post("/webhooks/a", content=body, headers=_headers(body, delivery_id=delivery_id))

    assert response.status_code == 400
    assert _count_events(pool) == 0


def test_missing_delivery_id_is_400(client, pool):
    body = _body(ORDER)
    headers = _headers(body)
    del headers["X-Channel-Delivery-Id"]

    response = client.post("/webhooks/a", content=body, headers=headers)

    assert response.status_code == 400
    assert _count_events(pool) == 0


@pytest.mark.parametrize("raw", [b"not json", b"[1, 2]", b'"just a string"'])
def test_body_must_be_a_json_object(client, pool, raw):
    response = client.post("/webhooks/a", content=raw, headers=_headers(raw))

    assert response.status_code == 400
    assert _count_events(pool) == 0


def test_signature_helpers_round_trip():
    body = b'{"id": 1}'

    assert verify(SECRET, body, sign(SECRET, body)) is True
    assert verify(SECRET, body, sign("whsec_other", body)) is False
    assert verify(SECRET, b'{"id": 2}', sign(SECRET, body)) is False
    assert verify(SECRET, body, None) is False
    assert verify(SECRET, body, "not-base64-é") is False
