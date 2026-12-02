from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor

import pytest

from shelfsync import ledger
from shelfsync.ledger import InvalidAdjustment, OrderLine, UnknownSku

CHANNELS = ["a", "b", "c"]


def seed_world(pool, stock: dict[str, int]) -> None:
    with pool.connection() as conn, conn.transaction():
        for channel_id in CHANNELS:
            ledger.create_channel(conn, channel_id, "sim", f"http://sim-{channel_id}:8000", f"whsec_{channel_id}")
        for sku_id, on_hand in stock.items():
            ledger.create_sku(conn, sku_id, sku_id, on_hand)
            for channel_id in CHANNELS:
                ledger.add_listing(conn, sku_id, channel_id, sku_id)


def place_order(pool, channel_id: str, external_id: str, lines: list[OrderLine]) -> ledger.OrderResult:
    with pool.connection() as conn, conn.transaction():
        return ledger.apply_order(conn, channel_id, external_id, lines, None)


def on_hand(pool, sku_id: str) -> int:
    with pool.connection() as conn:
        return conn.execute("SELECT on_hand FROM sku WHERE sku_id = %s", (sku_id,)).fetchone()["on_hand"]


def count(pool, sql: str, params: tuple = ()) -> int:
    with pool.connection() as conn:
        return conn.execute(sql, params).fetchone()["n"]


def assert_i1(pool) -> None:
    with pool.connection() as conn:
        rows = conn.execute(
            "SELECT s.sku_id, s.on_hand, COALESCE(SUM(m.delta), 0) AS total "
            "FROM sku s LEFT JOIN stock_movement m ON m.sku_id = s.sku_id "
            "GROUP BY s.sku_id, s.on_hand"
        ).fetchall()
    for row in rows:
        assert row["on_hand"] == row["total"], f"I1 broken for {row['sku_id']}"


def test_fifty_concurrent_single_unit_orders_oversell_cleanly(pool, clean_db):
    seed_world(pool, {"X": 10})

    def place(i: int) -> ledger.OrderResult:
        return place_order(pool, "a", f"ext-{i}", [OrderLine("X", 1)])

    with ThreadPoolExecutor(max_workers=10) as executor:
        results = list(executor.map(place, range(50)))

    assert all(result.status == "applied" for result in results)
    assert on_hand(pool, "X") == -40
    assert sum(result.short_units for result in results) == 40
    assert count(pool, "SELECT COUNT(*) AS n FROM orders") == 50
    assert count(pool, "SELECT COUNT(*) AS n FROM stock_movement WHERE reason = 'order'") == 50


def test_opposite_baskets_never_deadlock(pool, clean_db):
    seed_world(pool, {"X": 1000, "Y": 1000})

    def run_basket(lines: list[OrderLine], prefix: str) -> None:
        for i in range(200):
            result = place_order(pool, "a", f"{prefix}-{i}", lines)
            assert result.status == "applied"

    with ThreadPoolExecutor(max_workers=2) as executor:
        first = executor.submit(run_basket, [OrderLine("X", 1), OrderLine("Y", 1)], "xy")
        second = executor.submit(run_basket, [OrderLine("Y", 1), OrderLine("X", 1)], "yx")
        first.result()
        second.result()

    assert on_hand(pool, "X") == 600
    assert on_hand(pool, "Y") == 600
    assert_i1(pool)


def test_same_order_applied_twice_is_a_duplicate(pool, clean_db):
    seed_world(pool, {"X": 10, "Y": 10})
    lines = [OrderLine("X", 2), OrderLine("Y", 1)]

    first = place_order(pool, "a", "dup-1", lines)
    second = place_order(pool, "a", "dup-1", lines)

    assert first.status == "applied"
    assert second.status == "duplicate"
    assert second.channels_to_wake == []
    assert count(pool, "SELECT COUNT(*) AS n FROM stock_movement WHERE reason = 'order' AND sku_id = 'X'") == 1
    assert count(pool, "SELECT COUNT(*) AS n FROM stock_movement WHERE reason = 'order' AND sku_id = 'Y'") == 1
    assert on_hand(pool, "X") == 8
    assert on_hand(pool, "Y") == 9


def test_cancel_before_create_tombstones_and_the_create_is_ignored(pool, clean_db):
    seed_world(pool, {"X": 10})

    with pool.connection() as conn, conn.transaction():
        cancel = ledger.apply_cancel(conn, "a", "late-1")
    assert cancel.status == "tombstoned"

    created = place_order(pool, "a", "late-1", [OrderLine("X", 4)])

    assert created.status == "cancelled_before_create"
    assert created.order_id is None
    assert on_hand(pool, "X") == 10
    assert count(pool, "SELECT COUNT(*) AS n FROM stock_movement WHERE reason IN ('order', 'cancel')") == 0
    assert count(pool, "SELECT COUNT(*) AS n FROM pending_delta") == 0


def test_create_then_cancel_restores_stock_and_queues_only_other_channels(pool, clean_db):
    seed_world(pool, {"X": 10, "Y": 10})
    created = place_order(pool, "a", "cx-1", [OrderLine("X", 3), OrderLine("Y", 2)])
    assert created.status == "applied"

    with pool.connection() as conn, conn.transaction():
        cancel = ledger.apply_cancel(conn, "a", "cx-1")
    assert cancel.status == "restored"
    assert cancel.channels_to_wake == ["b", "c"]
    assert on_hand(pool, "X") == 10
    assert on_hand(pool, "Y") == 10

    with pool.connection() as conn:
        rows = conn.execute(
            "SELECT p.sku_id, p.channel_id, p.delta FROM pending_delta p "
            "JOIN stock_movement m ON m.id = p.movement_id WHERE m.reason = 'cancel' "
            "ORDER BY p.sku_id, p.channel_id"
        ).fetchall()
    assert [(r["sku_id"], r["channel_id"], r["delta"]) for r in rows] == [
        ("X", "b", 3),
        ("X", "c", 3),
        ("Y", "b", 2),
        ("Y", "c", 2),
    ]

    with pool.connection() as conn, conn.transaction():
        again = ledger.apply_cancel(conn, "a", "cx-1")
    assert again.status == "already_cancelled"


def test_order_queues_negative_deltas_for_other_channels_only(pool, clean_db):
    seed_world(pool, {"X": 10})
    result = place_order(pool, "a", "q-1", [OrderLine("X", 2)])

    assert result.status == "applied"
    assert result.channels_to_wake == ["b", "c"]
    with pool.connection() as conn:
        rows = conn.execute(
            "SELECT channel_id, delta FROM pending_delta ORDER BY channel_id"
        ).fetchall()
    assert [(r["channel_id"], r["delta"]) for r in rows] == [("b", -2), ("c", -2)]


def test_adjustment_queues_delta_for_every_channel(pool, clean_db):
    seed_world(pool, {"X": 10})
    with pool.connection() as conn, conn.transaction():
        new_on_hand, movement_id, channels = ledger.apply_adjustment(conn, "X", 5, "adj:test:1")

    assert new_on_hand == 15
    assert channels == ["a", "b", "c"]
    with pool.connection() as conn:
        rows = conn.execute(
            "SELECT channel_id, delta, movement_id FROM pending_delta ORDER BY channel_id"
        ).fetchall()
    assert [(r["channel_id"], r["delta"]) for r in rows] == [("a", 5), ("b", 5), ("c", 5)]
    assert all(r["movement_id"] == movement_id for r in rows)


def test_unknown_sku_raises_and_nothing_is_written(pool, clean_db):
    seed_world(pool, {"X": 10})

    with pytest.raises(UnknownSku):
        with pool.connection() as conn, conn.transaction():
            ledger.apply_order(conn, "a", "ghost-1", [OrderLine("X", 1), OrderLine("NOPE", 1)], None)

    assert count(pool, "SELECT COUNT(*) AS n FROM orders") == 0
    assert count(pool, "SELECT COUNT(*) AS n FROM order_line") == 0
    assert count(pool, "SELECT COUNT(*) AS n FROM stock_movement WHERE reason = 'order'") == 0
    assert on_hand(pool, "X") == 10


def test_adjustment_rules(pool, clean_db):
    seed_world(pool, {"X": 10})

    with pytest.raises(InvalidAdjustment):
        with pool.connection() as conn, conn.transaction():
            ledger.apply_adjustment(conn, "X", 0, "adj:zero")
    with pytest.raises(InvalidAdjustment):
        with pool.connection() as conn, conn.transaction():
            ledger.apply_adjustment(conn, "X", -11, "adj:negative")
    with pytest.raises(UnknownSku):
        with pool.connection() as conn, conn.transaction():
            ledger.apply_adjustment(conn, "NOPE", 1, "adj:ghost")

    assert on_hand(pool, "X") == 10
    assert count(pool, "SELECT COUNT(*) AS n FROM stock_movement WHERE reason = 'adjust'") == 0


def test_order_rejects_empty_or_non_positive_lines(pool, clean_db):
    seed_world(pool, {"X": 10})
    with pytest.raises(ValueError):
        place_order(pool, "a", "empty", [])
    with pytest.raises(ValueError):
        place_order(pool, "a", "zero", [OrderLine("X", 0)])
    assert count(pool, "SELECT COUNT(*) AS n FROM orders") == 0


def test_mixed_sequence_keeps_invariant_i1(pool, clean_db):
    seed_world(pool, {"X": 5, "Y": 5})
    place_order(pool, "a", "m-1", [OrderLine("X", 4), OrderLine("Y", 1)])
    place_order(pool, "b", "m-2", [OrderLine("X", 3)])
    with pool.connection() as conn, conn.transaction():
        ledger.apply_cancel(conn, "a", "m-1")
    with pool.connection() as conn, conn.transaction():
        ledger.apply_adjustment(conn, "Y", -2, "adj:mixed")
    with pool.connection() as conn, conn.transaction():
        ledger.apply_cancel(conn, "c", "m-3")
    place_order(pool, "c", "m-3", [OrderLine("Y", 1)])

    assert_i1(pool)
    assert on_hand(pool, "X") == 2
    assert on_hand(pool, "Y") == 3
