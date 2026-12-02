from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal

import psycopg


@dataclass(frozen=True)
class OrderLine:
    sku_id: str
    qty: int


@dataclass(frozen=True)
class OrderResult:
    status: Literal["applied", "duplicate", "cancelled_before_create"]
    order_id: int | None
    short_units: int
    channels_to_wake: list[str]


@dataclass(frozen=True)
class CancelResult:
    status: Literal["restored", "tombstoned", "already_cancelled"]
    order_id: int | None
    channels_to_wake: list[str]


class UnknownSku(Exception):
    """Raised when a SKU id is not in the sku table. The caller's transaction must roll back."""


class InvalidAdjustment(Exception):
    """Raised when an adjustment is zero or would make on_hand negative."""


def create_channel(
    conn: psycopg.Connection,
    channel_id: str,
    kind: str,
    base_url: str,
    webhook_secret: str,
    rate_capacity: int = 40,
    rate_per_sec: float = 2,
    cancel_priority: int = 100,
) -> None:
    conn.execute(
        "INSERT INTO channel (channel_id, kind, base_url, webhook_secret, rate_capacity, "
        "rate_per_sec, cancel_priority) VALUES (%s, %s, %s, %s, %s, %s, %s)",
        (channel_id, kind, base_url, webhook_secret, rate_capacity, rate_per_sec, cancel_priority),
    )


def create_sku(conn: psycopg.Connection, sku_id: str, title: str, on_hand: int) -> None:
    # Starting stock is a movement too, so on_hand always equals the sum of movements (I1).
    conn.execute(
        "INSERT INTO sku (sku_id, title, on_hand) VALUES (%s, %s, %s)",
        (sku_id, title, on_hand),
    )
    conn.execute(
        "INSERT INTO stock_movement (sku_id, delta, reason, ref) VALUES (%s, %s, 'initial', %s)",
        (sku_id, on_hand, sku_id),
    )


def add_listing(conn: psycopg.Connection, sku_id: str, channel_id: str, external_ref: str) -> None:
    conn.execute(
        "INSERT INTO listing (sku_id, channel_id, external_ref) VALUES (%s, %s, %s)",
        (sku_id, channel_id, external_ref),
    )


def _merge_lines(lines: list[OrderLine]) -> dict[str, int]:
    if not lines:
        raise ValueError("order has no lines")
    merged: dict[str, int] = {}
    for line in lines:
        if line.qty <= 0:
            raise ValueError(f"qty for sku {line.sku_id} must be positive, got {line.qty}")
        merged[line.sku_id] = merged.get(line.sku_id, 0) + line.qty
    return merged


def apply_order(
    conn: psycopg.Connection,
    channel_id: str,
    external_order_id: str,
    lines: list[OrderLine],
    channel_created_at: datetime | None,
) -> OrderResult:
    merged = _merge_lines(lines)

    # The unique key on (channel, external id) makes a redelivered order a no-op.
    inserted = conn.execute(
        "INSERT INTO orders (channel_id, external_order_id, channel_created_at, status) "
        "VALUES (%s, %s, %s, 'accepted') "
        "ON CONFLICT (channel_id, external_order_id) DO NOTHING RETURNING order_id",
        (channel_id, external_order_id, channel_created_at),
    ).fetchone()
    if inserted is None:
        existing = conn.execute(
            "SELECT status FROM orders WHERE channel_id = %s AND external_order_id = %s",
            (channel_id, external_order_id),
        ).fetchone()
        if existing["status"] == "cancelled_before_create":
            return OrderResult("cancelled_before_create", None, 0, [])
        return OrderResult("duplicate", None, 0, [])
    order_id = inserted["order_id"]

    # Locks come in sku_id order, the same order every other transaction uses, so two
    # baskets that share SKUs can't deadlock each other.
    sku_rows = conn.execute(
        "SELECT sku_id, on_hand FROM sku WHERE sku_id = ANY(%s) ORDER BY sku_id FOR UPDATE",
        (list(merged),),
    ).fetchall()
    found = {row["sku_id"] for row in sku_rows}
    missing = sorted(set(merged) - found)
    if missing:
        raise UnknownSku(f"unknown sku ids in order {external_order_id}: {missing}")

    short_units = 0
    channels: set[str] = set()
    for row in sku_rows:
        sku_id = row["sku_id"]
        qty = merged[sku_id]
        # Units beyond what the ledger had on hand. A negative on_hand (already oversold)
        # counts as zero stock, so every unit of that line is short.
        short = max(0, qty - max(row["on_hand"], 0))
        conn.execute(
            "UPDATE sku SET on_hand = on_hand - %s, updated_at = now() WHERE sku_id = %s",
            (qty, sku_id),
        )
        conn.execute(
            "INSERT INTO order_line (order_id, sku_id, qty, short_qty) VALUES (%s, %s, %s, %s)",
            (order_id, sku_id, qty, short),
        )
        movement_id = conn.execute(
            "INSERT INTO stock_movement (sku_id, delta, reason, ref) "
            "VALUES (%s, %s, 'order', %s) RETURNING id",
            (sku_id, -qty, str(order_id)),
        ).fetchone()["id"]
        # The selling channel already lowered its own count, so it gets no delta.
        woken = conn.execute(
            "INSERT INTO pending_delta (sku_id, channel_id, delta, movement_id) "
            "SELECT sku_id, channel_id, %(delta)s, %(mid)s FROM listing "
            "WHERE sku_id = %(sku)s AND channel_id <> %(selling)s RETURNING channel_id",
            {"delta": -qty, "mid": movement_id, "sku": sku_id, "selling": channel_id},
        ).fetchall()
        channels.update(row["channel_id"] for row in woken)
        short_units += short

    return OrderResult("applied", order_id, short_units, sorted(channels))


def _lock_order(
    conn: psycopg.Connection, channel_id: str, external_order_id: str
) -> dict[str, Any] | None:
    return conn.execute(
        "SELECT order_id, status FROM orders "
        "WHERE channel_id = %s AND external_order_id = %s FOR UPDATE",
        (channel_id, external_order_id),
    ).fetchone()


def apply_cancel(conn: psycopg.Connection, channel_id: str, external_order_id: str) -> CancelResult:
    order = _lock_order(conn, channel_id, external_order_id)
    if order is None:
        # A cancel can arrive before its create. The tombstone makes the later create a no-op.
        tombstone = conn.execute(
            "INSERT INTO orders (channel_id, external_order_id, status) "
            "VALUES (%s, %s, 'cancelled_before_create') "
            "ON CONFLICT (channel_id, external_order_id) DO NOTHING RETURNING order_id",
            (channel_id, external_order_id),
        ).fetchone()
        if tombstone is not None:
            return CancelResult("tombstoned", tombstone["order_id"], [])
        # A create committed between our read and our insert. Its row is now visible, so re-read it.
        order = _lock_order(conn, channel_id, external_order_id)

    order_id = order["order_id"]
    if order["status"] != "accepted":
        return CancelResult("already_cancelled", order_id, [])

    lines = conn.execute(
        "SELECT sku_id, qty FROM order_line WHERE order_id = %s ORDER BY sku_id",
        (order_id,),
    ).fetchall()
    conn.execute(
        "SELECT sku_id FROM sku WHERE sku_id = ANY(%s) ORDER BY sku_id FOR UPDATE",
        ([line["sku_id"] for line in lines],),
    )

    channels: set[str] = set()
    for line in lines:
        sku_id = line["sku_id"]
        qty = line["qty"]
        conn.execute(
            "UPDATE sku SET on_hand = on_hand + %s, updated_at = now() WHERE sku_id = %s",
            (qty, sku_id),
        )
        movement_id = conn.execute(
            "INSERT INTO stock_movement (sku_id, delta, reason, ref) "
            "VALUES (%s, %s, 'cancel', %s) RETURNING id",
            (sku_id, qty, str(order_id)),
        ).fetchone()["id"]
        woken = conn.execute(
            "INSERT INTO pending_delta (sku_id, channel_id, delta, movement_id) "
            "SELECT sku_id, channel_id, %(delta)s, %(mid)s FROM listing "
            "WHERE sku_id = %(sku)s AND channel_id <> %(selling)s RETURNING channel_id",
            {"delta": qty, "mid": movement_id, "sku": sku_id, "selling": channel_id},
        ).fetchall()
        channels.update(row["channel_id"] for row in woken)

    conn.execute("UPDATE orders SET status = 'cancelled' WHERE order_id = %s", (order_id,))
    return CancelResult("restored", order_id, sorted(channels))


def apply_adjustment(
    conn: psycopg.Connection, sku_id: str, delta: int, ref: str
) -> tuple[int, int, list[str]]:
    if delta == 0:
        raise InvalidAdjustment(f"adjustment for sku {sku_id} must not be zero")

    row = conn.execute(
        "SELECT on_hand FROM sku WHERE sku_id = %s FOR UPDATE", (sku_id,)
    ).fetchone()
    if row is None:
        raise UnknownSku(f"unknown sku id {sku_id}")
    if row["on_hand"] + delta < 0:
        raise InvalidAdjustment(
            f"adjustment of {delta} would make sku {sku_id} negative "
            f"(on_hand {row['on_hand']})"
        )

    new_on_hand = conn.execute(
        "UPDATE sku SET on_hand = on_hand + %s, updated_at = now() WHERE sku_id = %s "
        "RETURNING on_hand",
        (delta, sku_id),
    ).fetchone()["on_hand"]
    movement_id = conn.execute(
        "INSERT INTO stock_movement (sku_id, delta, reason, ref) "
        "VALUES (%s, %s, 'adjust', %s) RETURNING id",
        (sku_id, delta, ref),
    ).fetchone()["id"]
    # A seller restock or correction applies to every channel, the selling side included.
    woken = conn.execute(
        "INSERT INTO pending_delta (sku_id, channel_id, delta, movement_id) "
        "SELECT sku_id, channel_id, %(delta)s, %(mid)s FROM listing "
        "WHERE sku_id = %(sku)s RETURNING channel_id",
        {"delta": delta, "mid": movement_id, "sku": sku_id},
    ).fetchall()
    channels = sorted({row["channel_id"] for row in woken})
    return new_on_hand, movement_id, channels


_SKU_LISTINGS_SQL = """
SELECT l.channel_id, l.state,
       (SELECT COALESCE(SUM(d.delta), 0) FROM pending_delta d
         WHERE d.sku_id = l.sku_id AND d.channel_id = l.channel_id AND d.batch_id IS NULL)
         AS unbatched_delta,
       b.batch_id, b.delta AS batch_delta, b.attempts AS batch_attempts
  FROM listing l
  LEFT JOIN push_batch b
    ON b.sku_id = l.sku_id AND b.channel_id = l.channel_id AND b.status = 'pending'
 WHERE l.sku_id = %(sku)s
 ORDER BY l.channel_id
"""


def get_sku_view(conn: psycopg.Connection, sku_id: str) -> dict | None:
    sku = conn.execute(
        "SELECT sku_id, title, on_hand FROM sku WHERE sku_id = %s", (sku_id,)
    ).fetchone()
    if sku is None:
        return None

    listings = []
    for row in conn.execute(_SKU_LISTINGS_SQL, {"sku": sku_id}).fetchall():
        pending_batch = None
        if row["batch_id"] is not None:
            pending_batch = {
                "batch_id": str(row["batch_id"]),
                "delta": row["batch_delta"],
                "attempts": row["batch_attempts"],
            }
        listings.append(
            {
                "channel_id": row["channel_id"],
                "state": row["state"],
                "unbatched_delta": int(row["unbatched_delta"]),
                "pending_batch": pending_batch,
            }
        )
    return {
        "sku_id": sku["sku_id"],
        "title": sku["title"],
        "on_hand": sku["on_hand"],
        "listings": listings,
    }
