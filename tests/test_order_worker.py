from __future__ import annotations

import os
import threading
from concurrent.futures import ThreadPoolExecutor

from psycopg.types.json import Jsonb

from shelfsync import ledger
from shelfsync.worker.order_worker import claim_events, process_event

CHANNELS = ["a", "b", "c"]


def _redis_url() -> str:
    return os.environ["REDIS_URL"]


def seed_world(pool, stock: dict[str, int]) -> None:
    with pool.connection() as conn, conn.transaction():
        for channel_id in CHANNELS:
            ledger.create_channel(conn, channel_id, "sim", f"http://sim-{channel_id}:8000", f"whsec_{channel_id}")
        for sku_id, on_hand in stock.items():
            ledger.create_sku(conn, sku_id, sku_id, on_hand)
            for channel_id in CHANNELS:
                ledger.add_listing(conn, sku_id, channel_id, sku_id)


def insert_event(pool, channel_id: str, delivery_id: str, topic: str, payload: dict) -> int:
    with pool.connection() as conn, conn.transaction():
        return conn.execute(
            "INSERT INTO inbound_event (channel_id, delivery_id, topic, payload) "
            "VALUES (%s, %s, %s, %s) RETURNING id",
            (channel_id, delivery_id, topic, Jsonb(payload)),
        ).fetchone()["id"]


def order_payload(order_id: int, lines: list[tuple[str, int]]) -> dict:
    return {
        "id": order_id,
        "created_at": "2026-12-02T10:00:00Z",
        "line_items": [{"sku": sku, "quantity": qty} for sku, qty in lines],
    }


def cancel_payload(order_id: int) -> dict:
    return {"id": order_id, "cancelled_at": "2026-12-02T11:00:00Z"}


def claim(pool, limit: int = 10) -> list[dict]:
    with pool.connection() as conn:
        return claim_events(conn, limit)


def make_due(pool, event_id: int) -> None:
    with pool.connection() as conn, conn.transaction():
        conn.execute("UPDATE inbound_event SET next_attempt_at = now() WHERE id = %s", (event_id,))


def event_row(pool, event_id: int) -> dict:
    with pool.connection() as conn:
        return conn.execute("SELECT * FROM inbound_event WHERE id = %s", (event_id,)).fetchone()


def on_hand(pool, sku_id: str) -> int:
    with pool.connection() as conn:
        return conn.execute("SELECT on_hand FROM sku WHERE sku_id = %s", (sku_id,)).fetchone()["on_hand"]


def count(pool, sql: str, params: tuple = ()) -> int:
    with pool.connection() as conn:
        return conn.execute(sql, params).fetchone()["n"]


def test_create_event_applies_order_marks_done_and_wakes_other_channels(pool, clean_db, redis_client):
    seed_world(pool, {"X": 10, "Y": 10})
    event_id = insert_event(pool, "a", "d-1", "orders/create", order_payload(1001, [("X", 2), ("Y", 1)]))

    (event,) = claim(pool)
    outcome = process_event(pool, event, _redis_url())

    assert outcome == "done"
    row = event_row(pool, event_id)
    assert row["status"] == "done"
    assert row["processed_at"] is not None
    assert row["last_error"] is None
    assert on_hand(pool, "X") == 8
    assert on_hand(pool, "Y") == 9
    assert count(pool, "SELECT COUNT(*) AS n FROM orders WHERE status = 'accepted'") == 1
    assert redis_client.llen("wake:b") >= 1
    assert redis_client.llen("wake:c") >= 1
    assert redis_client.llen("wake:a") == 0


def test_cancel_event_restores_stock(pool, clean_db, redis_client):
    seed_world(pool, {"X": 10})
    insert_event(pool, "a", "d-1", "orders/create", order_payload(1001, [("X", 3)]))
    (create,) = claim(pool)
    assert process_event(pool, create, _redis_url()) == "done"
    redis_client.flushdb()

    cancel_id = insert_event(pool, "a", "d-2", "orders/cancelled", cancel_payload(1001))
    (cancel,) = claim(pool)
    outcome = process_event(pool, cancel, _redis_url())

    assert outcome == "done"
    assert event_row(pool, cancel_id)["status"] == "done"
    assert on_hand(pool, "X") == 10
    assert count(pool, "SELECT COUNT(*) AS n FROM orders WHERE status = 'cancelled'") == 1
    assert redis_client.llen("wake:b") >= 1
    assert redis_client.llen("wake:a") == 0


def test_poison_event_is_retried_then_dead(pool, clean_db):
    seed_world(pool, {"X": 10})
    event_id = insert_event(pool, "a", "d-1", "orders/create", order_payload(2001, [("NOPE", 1)]))
    max_attempts = 3

    outcomes = []
    for _ in range(max_attempts):
        make_due(pool, event_id)
        (event,) = claim(pool)
        outcomes.append(process_event(pool, event, _redis_url(), max_attempts=max_attempts))

    assert outcomes == ["failed", "failed", "dead"]
    row = event_row(pool, event_id)
    assert row["status"] == "dead"
    assert row["attempts"] == 3
    assert "UnknownSku" in row["last_error"]
    assert count(pool, "SELECT COUNT(*) AS n FROM orders WHERE external_order_id = '2001'") == 0
    assert on_hand(pool, "X") == 10

    make_due(pool, event_id)
    assert claim(pool) == []


def test_failed_event_waits_before_its_next_attempt(pool, clean_db):
    seed_world(pool, {"X": 10})
    event_id = insert_event(pool, "a", "d-1", "orders/create", order_payload(2002, [("NOPE", 1)]))

    (event,) = claim(pool)
    assert process_event(pool, event, _redis_url(), max_attempts=8) == "failed"

    assert claim(pool) == []


def test_malformed_payload_is_recorded_as_failed(pool, clean_db):
    seed_world(pool, {"X": 10})
    event_id = insert_event(pool, "a", "d-1", "orders/create", {"line_items": []})

    (event,) = claim(pool)
    outcome = process_event(pool, event, _redis_url(), max_attempts=8)

    assert outcome == "failed"
    row = event_row(pool, event_id)
    assert row["status"] == "new"
    assert "KeyError" in row["last_error"]


def test_event_claimed_by_a_dead_worker_is_reclaimed_and_processed_once(pool, clean_db):
    seed_world(pool, {"X": 10})
    event_id = insert_event(pool, "a", "d-1", "orders/create", order_payload(3001, [("X", 2)]))

    (claimed,) = claim(pool)
    assert claimed["id"] == event_id
    assert claim(pool) == []

    make_due(pool, event_id)
    (reclaimed,) = claim(pool)
    assert reclaimed["attempts"] == 2
    assert process_event(pool, reclaimed, _redis_url()) == "done"

    assert on_hand(pool, "X") == 8
    assert count(pool, "SELECT COUNT(*) AS n FROM orders WHERE external_order_id = '3001'") == 1
    assert count(pool, "SELECT COUNT(*) AS n FROM stock_movement WHERE reason = 'order'") == 1


def test_two_deliveries_of_the_same_order_apply_once(pool, clean_db):
    seed_world(pool, {"X": 10, "Y": 10})
    payload = order_payload(4001, [("X", 2), ("Y", 1)])
    insert_event(pool, "a", "d-1", "orders/create", payload)
    insert_event(pool, "a", "d-2", "orders/create", payload)

    events = claim(pool)
    outcomes = [process_event(pool, event, _redis_url()) for event in events]

    assert outcomes == ["done", "done"]
    assert count(pool, "SELECT COUNT(*) AS n FROM orders WHERE external_order_id = '4001'") == 1
    assert count(pool, "SELECT COUNT(*) AS n FROM stock_movement WHERE reason = 'order' AND sku_id = 'X'") == 1
    assert count(pool, "SELECT COUNT(*) AS n FROM stock_movement WHERE reason = 'order' AND sku_id = 'Y'") == 1
    assert on_hand(pool, "X") == 8
    assert on_hand(pool, "Y") == 9


def test_concurrent_claims_never_return_the_same_event(pool, clean_db):
    seed_world(pool, {"X": 100})
    inserted = [
        insert_event(pool, "a", f"d-{i}", "orders/create", order_payload(5000 + i, [("X", 1)]))
        for i in range(20)
    ]
    barrier = threading.Barrier(2)

    def claim_all_one_at_a_time() -> list[int]:
        barrier.wait()
        claimed: list[int] = []
        while True:
            batch = claim(pool, limit=1)
            if not batch:
                return claimed
            claimed.extend(event["id"] for event in batch)

    with ThreadPoolExecutor(max_workers=2) as executor:
        first = executor.submit(claim_all_one_at_a_time)
        second = executor.submit(claim_all_one_at_a_time)
        claimed = first.result() + second.result()

    assert sorted(claimed) == sorted(inserted)
    assert len(claimed) == len(set(claimed))
    assert count(pool, "SELECT COUNT(*) AS n FROM inbound_event WHERE attempts <> 1") == 0
