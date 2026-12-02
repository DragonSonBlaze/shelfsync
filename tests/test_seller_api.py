from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor

import pytest
from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb

from shelfsync import auth, ledger, seed
from shelfsync.api.app import app
from shelfsync.ledger import OrderLine

CHANNELS = ["a", "b", "c"]


@pytest.fixture
def seller(pool, clean_db):
    with pool.connection() as conn, conn.transaction():
        for channel_id in CHANNELS:
            ledger.create_channel(conn, channel_id, "sim", f"http://sim-{channel_id}:8000", f"whsec_{channel_id}")
        ledger.create_sku(conn, "X", "Widget", 10)
        ledger.create_sku(conn, "Y", "Gadget", 10)
        for sku_id in ["X", "Y"]:
            for channel_id in CHANNELS:
                ledger.add_listing(conn, sku_id, channel_id, sku_id)
        raw_key = auth.create_api_key(conn, "test")
    return {"key": raw_key, "headers": {"Authorization": f"Bearer {raw_key}"}}


def adjustment_count(pool, ref: str | None = None) -> int:
    with pool.connection() as conn:
        if ref is None:
            row = conn.execute("SELECT COUNT(*) AS n FROM stock_movement WHERE reason = 'adjust'").fetchone()
        else:
            row = conn.execute(
                "SELECT COUNT(*) AS n FROM stock_movement WHERE reason = 'adjust' AND ref = %s", (ref,)
            ).fetchone()
    return row["n"]


def on_hand(pool, sku_id: str) -> int:
    with pool.connection() as conn:
        return conn.execute("SELECT on_hand FROM sku WHERE sku_id = %s", (sku_id,)).fetchone()["on_hand"]


def test_requests_without_a_valid_key_get_401(pool, seller):
    client = TestClient(app)
    assert client.get("/v1/skus/X").status_code == 401
    assert client.get("/v1/skus/X", headers={"Authorization": "Bearer not-a-key"}).status_code == 401
    assert client.get("/v1/skus/X", headers={"Authorization": "Basic abc"}).status_code == 401
    response = client.post(
        "/v1/skus/X/adjustments", json={"delta": 1}, headers={"Idempotency-Key": "k-noauth"}
    )
    assert response.status_code == 401
    assert adjustment_count(pool) == 0


def test_adjustment_returns_201_and_moves_stock(pool, seller):
    client = TestClient(app)
    response = client.post(
        "/v1/skus/X/adjustments",
        json={"delta": 5, "note": "restock"},
        headers={**seller["headers"], "Idempotency-Key": "k1"},
    )

    assert response.status_code == 201
    body = response.json()
    assert body["sku_id"] == "X"
    assert body["on_hand"] == 15
    assert isinstance(body["movement_id"], int)
    assert "idempotent-replayed" not in response.headers
    assert on_hand(pool, "X") == 15


def test_same_key_and_body_replays_the_response(pool, seller):
    client = TestClient(app)
    headers = {**seller["headers"], "Idempotency-Key": "k-replay"}
    first = client.post("/v1/skus/X/adjustments", json={"delta": 5}, headers=headers)
    second = client.post("/v1/skus/X/adjustments", json={"delta": 5}, headers=headers)

    assert first.status_code == 201
    assert second.status_code == 201
    assert second.json() == first.json()
    assert second.headers["idempotent-replayed"] == "true"
    assert adjustment_count(pool, f"adj:{_api_key_id(pool, seller)}:k-replay") == 1
    assert on_hand(pool, "X") == 15


def test_same_key_with_a_different_body_is_422(pool, seller):
    client = TestClient(app)
    headers = {**seller["headers"], "Idempotency-Key": "k-mismatch"}
    assert client.post("/v1/skus/X/adjustments", json={"delta": 5}, headers=headers).status_code == 201

    response = client.post("/v1/skus/X/adjustments", json={"delta": 7}, headers=headers)

    assert response.status_code == 422
    assert response.json() == {"error": "idempotency_key_mismatch"}
    assert on_hand(pool, "X") == 15


def test_two_concurrent_identical_requests_apply_once(pool, seller):
    barrier = threading.Barrier(2)
    headers = {**seller["headers"], "Idempotency-Key": "k-concurrent"}

    def send() -> tuple[int, dict]:
        client = TestClient(app)
        barrier.wait()
        response = client.post("/v1/skus/X/adjustments", json={"delta": 4}, headers=headers)
        return response.status_code, response.json()

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = [future.result() for future in [executor.submit(send), executor.submit(send)]]

    assert [status for status, _ in results] == [201, 201]
    assert results[0][1] == results[1][1]
    assert adjustment_count(pool, f"adj:{_api_key_id(pool, seller)}:k-concurrent") == 1
    assert on_hand(pool, "X") == 14


def test_unknown_sku_is_404_and_its_replay_is_the_same_404(pool, seller):
    client = TestClient(app)
    headers = {**seller["headers"], "Idempotency-Key": "k-unknown"}

    first = client.post("/v1/skus/NOPE/adjustments", json={"delta": 1}, headers=headers)
    second = client.post("/v1/skus/NOPE/adjustments", json={"delta": 1}, headers=headers)

    assert first.status_code == 404
    assert first.json() == {"error": "unknown_sku"}
    assert second.status_code == 404
    assert second.json() == {"error": "unknown_sku"}
    assert adjustment_count(pool) == 0


def test_adjustment_below_zero_is_422(pool, seller):
    client = TestClient(app)
    response = client.post(
        "/v1/skus/X/adjustments",
        json={"delta": -11},
        headers={**seller["headers"], "Idempotency-Key": "k-negative"},
    )

    assert response.status_code == 422
    assert response.json() == {"error": "invalid_adjustment"}
    assert on_hand(pool, "X") == 10
    assert adjustment_count(pool) == 0


def test_adjustment_without_idempotency_key_is_400(pool, seller):
    client = TestClient(app)
    response = client.post("/v1/skus/X/adjustments", json={"delta": 1}, headers=seller["headers"])
    assert response.status_code == 400


def test_get_sku_shows_pending_deltas_per_listing(pool, seller):
    client = TestClient(app)
    client.post(
        "/v1/skus/X/adjustments",
        json={"delta": 5},
        headers={**seller["headers"], "Idempotency-Key": "k-view"},
    )

    response = client.get("/v1/skus/X", headers=seller["headers"])

    assert response.status_code == 200
    body = response.json()
    assert body["sku_id"] == "X"
    assert body["title"] == "Widget"
    assert body["on_hand"] == 15
    assert [listing["channel_id"] for listing in body["listings"]] == CHANNELS
    assert all(listing["unbatched_delta"] == 5 for listing in body["listings"])
    assert all(listing["pending_batch"] is None for listing in body["listings"])
    assert all(listing["state"] == "ok" for listing in body["listings"])

    missing = client.get("/v1/skus/NOPE", headers=seller["headers"])
    assert missing.status_code == 404
    assert missing.json() == {"error": "unknown_sku"}


def test_shortfall_orders_paginate_with_next_cursor(pool, seller):
    # X starts at 10. Five orders of 3 leave two orders short: 2 units and 3 units.
    with pool.connection() as conn, conn.transaction():
        for i in range(1, 6):
            ledger.apply_order(conn, "a", f"sf-{i}", [OrderLine("X", 3)], None)

    client = TestClient(app)
    headers = seller["headers"]
    first = client.get("/v1/orders", params={"shortfall": "true", "limit": 1}, headers=headers).json()
    assert [item["external_order_id"] for item in first["items"]] == ["sf-5"]
    assert first["items"][0]["short_units"] == 3
    assert first["next_cursor"] is not None

    second = client.get(
        "/v1/orders",
        params={"shortfall": "true", "limit": 1, "cursor": first["next_cursor"]},
        headers=headers,
    ).json()
    assert [item["external_order_id"] for item in second["items"]] == ["sf-4"]
    assert second["items"][0]["lines"] == [{"sku_id": "X", "qty": 3, "short_qty": 2}]
    assert second["next_cursor"] is None

    everything = client.get("/v1/orders", params={"limit": 50}, headers=headers).json()
    assert len(everything["items"]) == 5
    assert everything["next_cursor"] is None


def test_sync_status_reports_counts(pool, seller):
    with pool.connection() as conn, conn.transaction():
        ledger.apply_order(conn, "a", "st-1", [OrderLine("X", 2)], None)
        conn.execute(
            "INSERT INTO inbound_event (channel_id, delivery_id, topic, payload, status) "
            "VALUES ('a', 'd-new', 'orders/create', %s, 'new'), "
            "('a', 'd-dead', 'orders/create', %s, 'dead'), "
            "('a', 'd-done', 'orders/create', %s, 'done')",
            (Jsonb({}), Jsonb({}), Jsonb({})),
        )

    response = TestClient(app).get("/v1/sync-status", headers=seller["headers"])

    assert response.status_code == 200
    body = response.json()
    channels = {channel["channel_id"]: channel for channel in body["channels"]}
    assert set(channels) == set(CHANNELS)
    # The order on channel a queues one delta for b and one for c, and none for a.
    assert channels["a"]["unbatched_deltas"] == 0
    assert channels["b"]["unbatched_deltas"] == 1
    assert channels["c"]["unbatched_deltas"] == 1
    assert channels["b"]["pending_batches"] == 0
    assert channels["b"]["oldest_pending_age_s"] >= 0
    assert channels["a"]["oldest_pending_age_s"] is None
    assert all(channel["parked_listings"] == 0 for channel in body["channels"])
    assert body["inbound"] == {"new": 1, "dead": 1}


def test_fresh_adjustment_wakes_listed_channels_and_replay_does_not(pool, seller, redis_client):
    client = TestClient(app)
    headers = {**seller["headers"], "Idempotency-Key": "k-wake"}
    wake_keys = [f"wake:{channel_id}" for channel_id in CHANNELS]

    first = client.post("/v1/skus/X/adjustments", json={"delta": 2}, headers=headers)
    assert first.status_code == 201
    assert [redis_client.llen(key) for key in wake_keys] == [1, 1, 1]

    replay = client.post("/v1/skus/X/adjustments", json={"delta": 2}, headers=headers)
    assert replay.status_code == 201
    assert replay.headers["idempotent-replayed"] == "true"
    assert [redis_client.llen(key) for key in wake_keys] == [1, 1, 1]


def _api_key_id(pool, seller) -> int:
    with pool.connection() as conn:
        return auth.authenticate(conn, seller["key"])


def test_create_api_key_stores_only_the_hash(pool, clean_db):
    with pool.connection() as conn, conn.transaction():
        raw_key = auth.create_api_key(conn, "hash-check")
        stored = conn.execute("SELECT key_hash, label FROM api_key").fetchone()
        assert auth.authenticate(conn, raw_key) is not None
        assert auth.authenticate(conn, raw_key + "x") is None
    assert bytes(stored["key_hash"]) != raw_key.encode()
    assert len(bytes(stored["key_hash"])) == 32
    assert stored["label"] == "hash-check"


def test_seed_creates_channels_skus_listings_and_resets_simulators(pool, clean_db):
    posts: list[tuple[str, dict]] = []

    def post(url: str, body: dict) -> None:
        posts.append((url, body))

    summary = seed.main(
        [
            "--channels",
            "a=http://sim-a:8000,b=http://sim-b:8000",
            "--skus",
            "3",
            "--stock",
            "4",
            "--reset-sims",
        ],
        post=post,
    )

    assert summary == {"channels": ["a", "b"], "skus": 3, "listings": 6, "reset_sims": True}
    with pool.connection() as conn:
        channels = conn.execute("SELECT channel_id, kind, base_url, webhook_secret FROM channel ORDER BY channel_id").fetchall()
        assert [(c["channel_id"], c["kind"], c["base_url"], c["webhook_secret"]) for c in channels] == [
            ("a", "sim", "http://sim-a:8000", "whsec_a"),
            ("b", "sim", "http://sim-b:8000", "whsec_b"),
        ]
        skus = conn.execute("SELECT sku_id, on_hand FROM sku ORDER BY sku_id").fetchall()
        assert [(s["sku_id"], s["on_hand"]) for s in skus] == [
            ("SKU-0001", 4),
            ("SKU-0002", 4),
            ("SKU-0003", 4),
        ]
        listings = conn.execute("SELECT COUNT(*) AS n FROM listing WHERE external_ref = sku_id").fetchone()
        assert listings["n"] == 6
        initial = conn.execute(
            "SELECT COUNT(*) AS n FROM stock_movement WHERE reason = 'initial' AND delta = 4"
        ).fetchone()
        assert initial["n"] == 3

    expected_stock = {"SKU-0001": 4, "SKU-0002": 4, "SKU-0003": 4}
    assert posts == [
        ("http://sim-a:8000/admin/reset", {"stock": expected_stock}),
        ("http://sim-b:8000/admin/reset", {"stock": expected_stock}),
    ]


def test_seed_from_stock_file_without_reset_posts_nothing(pool, clean_db, tmp_path):
    stock_file = tmp_path / "stock.json"
    stock_file.write_text('{"WIDGET-1": 7, "WIDGET-2": 0}', encoding="utf-8")
    posts: list[tuple[str, dict]] = []

    summary = seed.main(
        ["--channels", "c=http://sim-c:8000", "--stock-file", str(stock_file)],
        post=lambda url, body: posts.append((url, body)),
    )

    assert summary["reset_sims"] is False
    assert summary["skus"] == 2
    assert posts == []
    with pool.connection() as conn:
        rows = conn.execute("SELECT sku_id, on_hand FROM sku ORDER BY sku_id").fetchall()
    assert [(r["sku_id"], r["on_hand"]) for r in rows] == [("WIDGET-1", 7), ("WIDGET-2", 0)]


def test_seed_needs_a_stock_source(pool, clean_db):
    with pytest.raises(SystemExit):
        seed.main(["--channels", "a=http://sim-a:8000", "--skus", "3"])
