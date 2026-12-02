from __future__ import annotations

from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from shelfsync import ledger
from shelfsync.ledger import InvalidAdjustment, OrderLine

CHANNELS = ["a", "b", "c"]
SKUS = ["S0", "S1", "S2"]

line_st = st.tuples(st.integers(0, 2), st.integers(1, 4))
op_st = st.one_of(
    st.tuples(st.just("order"), st.integers(0, 2), st.integers(0, 5), st.lists(line_st, min_size=1, max_size=3)),
    st.tuples(st.just("cancel"), st.integers(0, 2), st.integers(0, 5)),
    st.tuples(st.just("adjust"), st.integers(0, 2), st.integers(-6, 6)),
)


def _truncate(pool) -> None:
    with pool.connection() as conn:
        conn.execute(
            "TRUNCATE channel, sku, listing, orders, order_line, stock_movement, push_batch, "
            "pending_delta, inbound_event, api_key, idempotency_key RESTART IDENTITY CASCADE"
        )


def _seed(pool, stocks: list[int]) -> None:
    with pool.connection() as conn, conn.transaction():
        for channel_id in CHANNELS:
            ledger.create_channel(conn, channel_id, "sim", f"http://sim-{channel_id}:8000", f"whsec_{channel_id}")
        for sku_id, on_hand in zip(SKUS, stocks, strict=True):
            ledger.create_sku(conn, sku_id, sku_id, on_hand)
            for channel_id in CHANNELS:
                ledger.add_listing(conn, sku_id, channel_id, sku_id)


def _apply(pool, op: tuple, step: int) -> None:
    kind = op[0]
    with pool.connection() as conn, conn.transaction():
        if kind == "order":
            _, channel_idx, order_no, line_specs = op
            lines = [OrderLine(SKUS[sku_idx], qty) for sku_idx, qty in line_specs]
            ledger.apply_order(conn, CHANNELS[channel_idx], f"o{order_no}", lines, None)
        elif kind == "cancel":
            _, channel_idx, order_no = op
            ledger.apply_cancel(conn, CHANNELS[channel_idx], f"o{order_no}")
        else:
            _, sku_idx, delta = op
            try:
                ledger.apply_adjustment(conn, SKUS[sku_idx], delta, f"adj-{step}")
            except InvalidAdjustment:
                # A rejected adjustment must leave no trace, which the invariants below check.
                pass


def _assert_invariants(pool) -> None:
    with pool.connection() as conn:
        # I1: on_hand equals the sum of that SKU's movements.
        mismatched = conn.execute(
            "SELECT s.sku_id FROM sku s LEFT JOIN stock_movement m ON m.sku_id = s.sku_id "
            "GROUP BY s.sku_id, s.on_hand HAVING s.on_hand <> COALESCE(SUM(m.delta), 0)"
        ).fetchall()
        # I2: no (reason, ref, sku_id) appears twice.
        duplicated = conn.execute(
            "SELECT reason, ref, sku_id FROM stock_movement "
            "GROUP BY reason, ref, sku_id HAVING COUNT(*) > 1"
        ).fetchall()
    assert mismatched == []
    assert duplicated == []


@settings(
    max_examples=60,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
@given(
    stocks=st.lists(st.integers(0, 8), min_size=3, max_size=3),
    ops=st.lists(op_st, min_size=1, max_size=25),
)
def test_random_orders_cancels_and_adjustments_keep_i1_and_i2(pool, stocks, ops):
    _truncate(pool)
    _seed(pool, stocks)
    for step, op in enumerate(ops):
        _apply(pool, op, step)
        _assert_invariants(pool)
