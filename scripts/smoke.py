"""End-to-end smoke test for ShelfSync.

Run from the Mac with the Compose stack up:

    uv run python scripts/smoke.py [--faults]
"""

from __future__ import annotations

import argparse
import os
import random
import subprocess
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import psycopg
from psycopg import sql

from shelfsync import seed
from shelfsync.auth import create_api_key

DATABASE_URL = "postgresql://shelfsync:shelfsync@localhost:5440/shelfsync"
# seed() opens its own pool from DATABASE_URL, so the Mac-side smoke run must point it at the host port.
os.environ["DATABASE_URL"] = DATABASE_URL

PROJECT_DIR = Path(__file__).resolve().parent.parent
API_URL = "http://localhost:8100"
CHANNELS = ("a", "b", "c")
SIM_HOST_PORTS = {"a": 8111, "b": 8112, "c": 8113}
SIM_SERVICES = {"a": "sim-a", "b": "sim-b", "c": "sim-c"}
SKU_COUNT = 20
STOCK = 10
ORDER_COUNT = 150
CANCEL_COUNT = 10
EARLY_CANCEL_COUNT = 4
EARLY_CANCEL_CHANCE = 0.1
ADJUST_COUNT = 5
ADJUST_DELTA = 5
REPLAY_ADJUST_INDEX = 2
SEED = 20261202
QUIET_HOLD_SECONDS = 5.0
QUIET_TIMEOUT_SECONDS = 90.0
PUSH_READY_TIMEOUT_SECONDS = 60.0
FAULTS = {"dup_prob": 0.2, "dup_new_id_prob": 0.05, "apply_then_500_prob": 0.1}
SPEC_DEFAULTS = {"dup_prob": 0.02, "dup_new_id_prob": 0.0, "apply_then_500_prob": 0.0}
SKUS = [f"SKU-{n:04d}" for n in range(1, SKU_COUNT + 1)]


class SmokeError(Exception):
    """A step could not complete, so the run stops here."""


@dataclass
class PlacedOrder:
    channel: str
    order_id: str
    lines: list[tuple[str, int]]
    cancelled: bool = False


@dataclass
class RunState:
    placed: list[PlacedOrder] = field(default_factory=list)
    refused: int = 0
    adjust_totals: dict[str, int] = field(default_factory=dict)
    replays: int = 0
    failures: list[str] = field(default_factory=list)
    log_base: dict[str, int] = field(default_factory=dict)
    traffic_end: float = 0.0
    seconds_to_quiet: float | None = None
    quiet_reached: bool = False


def sim_url(channel: str, path: str) -> str:
    return f"http://localhost:{SIM_HOST_PORTS[channel]}{path}"


def reset_database() -> None:
    with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
        rows = conn.execute(
            "SELECT tablename FROM pg_tables "
            "WHERE schemaname = 'public' AND tablename <> 'schema_migrations' ORDER BY tablename"
        ).fetchall()
        names = [row[0] for row in rows]
        if names:
            conn.execute(
                sql.SQL("TRUNCATE {} RESTART IDENTITY CASCADE").format(
                    sql.SQL(", ").join(sql.Identifier(name) for name in names)
                )
            )


def seed_database() -> None:
    channels = ",".join(f"{ch}=http://{SIM_SERVICES[ch]}:8000" for ch in CHANNELS)
    seed.main(["--channels", channels, "--skus", str(SKU_COUNT), "--stock", str(STOCK)])


def reset_simulators(http: httpx.Client) -> None:
    stock = {sku: STOCK for sku in SKUS}
    for channel in CHANNELS:
        response = http.post(sim_url(channel, "/admin/reset"), json={"stock": stock})
        response.raise_for_status()


def restart_push_worker(http: httpx.Client) -> None:
    since = (datetime.now(UTC) - timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    subprocess.run(["docker", "compose", "restart", "push-worker"], cwd=PROJECT_DIR, check=True)
    deadline = time.monotonic() + PUSH_READY_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        logs = subprocess.run(
            ["docker", "compose", "logs", "push-worker", "--since", since, "--no-color"],
            cwd=PROJECT_DIR,
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        if "push_worker_started" in logs:
            return
        time.sleep(1)
    raise SmokeError("push-worker did not log push_worker_started within 60 s")


def set_faults(http: httpx.Client, values: dict[str, float]) -> None:
    for channel in CHANNELS:
        response = http.post(sim_url(channel, "/admin/config"), json=values)
        if response.status_code != 200:
            raise SmokeError(f"channel {channel} rejected config {values}: {response.status_code} {response.text}")


def sim_events(http: httpx.Client, channel: str, since: int) -> list[dict]:
    response = http.get(sim_url(channel, "/admin/log"), params={"since": since})
    response.raise_for_status()
    return response.json()["events"]


def record_log_bases(http: httpx.Client, state: RunState) -> None:
    for channel in CHANNELS:
        events = sim_events(http, channel, 0)
        state.log_base[channel] = max((event["seq"] for event in events), default=0)


def cancel_order(http: httpx.Client, order: PlacedOrder, state: RunState) -> None:
    response = http.post(sim_url(order.channel, f"/orders/{order.order_id}/cancel"))
    if response.status_code == 200:
        order.cancelled = True
    else:
        state.failures.append(
            f"cancel of order {order.order_id} on channel {order.channel} returned "
            f"{response.status_code}: {response.text}"
        )


def place_orders(http: httpx.Client, rng: random.Random, state: RunState) -> None:
    # Some orders are cancelled right after acceptance. Their cancel webhook can overtake the create
    # webhook, which exercises the ledger's cancelled_before_create tombstone.
    early_cancels = 0
    for _ in range(ORDER_COUNT):
        channel = rng.choice(CHANNELS)
        chosen = rng.sample(SKUS, rng.randint(1, 3))
        lines = [(sku, rng.randint(1, 3)) for sku in chosen]
        body = {"line_items": [{"sku": sku, "quantity": qty} for sku, qty in lines]}
        response = http.post(sim_url(channel, "/orders"), json=body)
        if response.status_code == 201:
            order = PlacedOrder(channel, response.json()["id"], lines)
            state.placed.append(order)
            if early_cancels < EARLY_CANCEL_COUNT and rng.random() < EARLY_CANCEL_CHANCE:
                early_cancels += 1
                cancel_order(http, order, state)
        elif response.status_code == 409 and response.json().get("reason") == "insufficient":
            state.refused += 1
        else:
            state.failures.append(
                f"order {body} on channel {channel} returned {response.status_code}: {response.text}"
            )


def wait_for_ingestion(conn: psycopg.Connection, expected_orders: int) -> None:
    deadline = time.monotonic() + QUIET_TIMEOUT_SECONDS
    while True:
        snap = snapshot(conn)
        if snap["inbound_dead"]:
            raise SmokeError(f"inbound events went dead before the seller adjustments: {snap}")
        if snap["orders"] == expected_orders and snap["inbound_new"] == 0:
            return
        if time.monotonic() > deadline:
            raise SmokeError(f"orders were not ingested within 90 s: {snap}, expected {expected_orders}")
        time.sleep(0.5)


def cancel_remaining(http: httpx.Client, rng: random.Random, state: RunState) -> None:
    open_orders = [order for order in state.placed if not order.cancelled]
    for order in rng.sample(open_orders, CANCEL_COUNT - EARLY_CANCEL_COUNT):
        cancel_order(http, order, state)


def seller_adjustments(
    conn: psycopg.Connection, http: httpx.Client, rng: random.Random, api_key: str, state: RunState
) -> None:
    state.adjust_totals = {sku: 0 for sku in SKUS}
    for index in range(ADJUST_COUNT):
        # The ledger may already be below zero for a SKU (channels oversold it). The API rejects an
        # adjustment that leaves on_hand negative, so only SKUs that can take +5 are picked.
        on_hand = ledger_on_hand_map(conn)
        eligible = [sku for sku in SKUS if on_hand[sku] + ADJUST_DELTA >= 0]
        if not eligible:
            raise SmokeError("no SKU can take a +5 adjustment: every on_hand is below -5")
        sku = rng.choice(eligible)
        url = f"{API_URL}/v1/skus/{sku}/adjustments"
        headers = {"Authorization": f"Bearer {api_key}", "Idempotency-Key": f"smoke-adjust-{index}"}
        body = {"delta": ADJUST_DELTA, "note": "smoke"}
        response = http.post(url, json=body, headers=headers)
        if response.status_code != 201:
            state.failures.append(f"adjustment of {sku} returned {response.status_code}: {response.text}")
            continue
        state.adjust_totals[sku] += ADJUST_DELTA
        if index == REPLAY_ADJUST_INDEX:
            again = http.post(url, json=body, headers=headers)
            if again.status_code == 201 and again.headers.get("Idempotent-Replayed") == "true":
                state.replays += 1
            else:
                state.failures.append(
                    f"replayed adjustment of {sku} with key smoke-adjust-{index} returned "
                    f"{again.status_code} without Idempotent-Replayed: {again.text}"
                )


def ledger_on_hand_map(conn: psycopg.Connection) -> dict[str, int]:
    return {sku: on_hand for sku, on_hand in conn.execute("SELECT sku_id, on_hand FROM sku")}


def snapshot(conn: psycopg.Connection) -> dict[str, int]:
    queries = {
        "inbound_new": "SELECT count(*) FROM inbound_event WHERE status = 'new'",
        "inbound_done": "SELECT count(*) FROM inbound_event WHERE status = 'done'",
        "inbound_dead": "SELECT count(*) FROM inbound_event WHERE status = 'dead'",
        "unbatched": "SELECT count(*) FROM pending_delta WHERE batch_id IS NULL",
        "pending_batches": "SELECT count(*) FROM push_batch WHERE status = 'pending'",
        "parked": "SELECT count(*) FROM listing WHERE state = 'parked'",
        "orders": "SELECT count(*) FROM orders",
        "cancelled_orders": (
            "SELECT count(*) FROM orders WHERE status IN ('cancelled', 'cancelled_before_create')"
        ),
        "cancel_raced": "SELECT count(*) FROM orders WHERE status = 'cancelled_before_create'",
    }
    return {name: conn.execute(query).fetchone()[0] for name, query in queries.items()}


def wait_for_quiet(conn: psycopg.Connection, state: RunState) -> dict[str, int]:
    expected_orders = len(state.placed)
    expected_cancelled = sum(1 for order in state.placed if order.cancelled)
    quiet_since: float | None = None
    while True:
        now = time.monotonic()
        snap = snapshot(conn)
        is_quiet = (
            snap["inbound_new"] == 0
            and snap["unbatched"] == 0
            and snap["pending_batches"] == 0
            and snap["orders"] == expected_orders
            and snap["cancelled_orders"] == expected_cancelled
        )
        if is_quiet:
            if quiet_since is None:
                quiet_since = now
            if now - quiet_since >= QUIET_HOLD_SECONDS:
                state.quiet_reached = True
                state.seconds_to_quiet = round(now - state.traffic_end, 1)
                return snap
        else:
            quiet_since = None
        if snap["inbound_dead"] or snap["parked"] or now - state.traffic_end >= QUIET_TIMEOUT_SECONDS:
            return snap
        time.sleep(0.5)


def check_results(
    conn: psycopg.Connection, http: httpx.Client, state: RunState, snap: dict[str, int]
) -> tuple[dict[str, tuple[int, int]], int]:
    failures = state.failures

    ledger_on_hand = ledger_on_hand_map(conn)
    for sku, on_hand, movement_sum in conn.execute(
        "SELECT s.sku_id, s.on_hand, COALESCE(SUM(m.delta), 0) FROM sku s "
        "LEFT JOIN stock_movement m ON m.sku_id = s.sku_id GROUP BY s.sku_id, s.on_hand"
    ):
        if on_hand != movement_sum:
            failures.append(f"I1 broken for {sku}: on_hand {on_hand}, sum of movements {movement_sum}")

    expected = {sku: STOCK + state.adjust_totals.get(sku, 0) for sku in SKUS}
    for order in state.placed:
        if not order.cancelled:
            for sku, qty in order.lines:
                expected[sku] -= qty
    for sku in SKUS:
        if ledger_on_hand.get(sku) != expected[sku]:
            failures.append(f"on_hand for {sku} is {ledger_on_hand.get(sku)}, expected {expected[sku]}")

    ledger_orders = {
        (channel, ext_id): status
        for channel, ext_id, status in conn.execute("SELECT channel_id, external_order_id, status FROM orders")
    }
    if len(ledger_orders) != len(state.placed):
        failures.append(f"ledger has {len(ledger_orders)} orders, simulators accepted {len(state.placed)}")
    for order in state.placed:
        status = ledger_orders.get((order.channel, order.order_id))
        allowed = ["cancelled", "cancelled_before_create"] if order.cancelled else ["accepted"]
        if status is None:
            failures.append(f"order {order.order_id} on channel {order.channel} is missing from the ledger")
        elif status not in allowed:
            failures.append(
                f"order {order.order_id} on channel {order.channel} is {status} in the ledger, "
                f"expected one of {allowed}"
            )

    if snap["inbound_dead"]:
        failures.append(f"{snap['inbound_dead']} inbound events are dead")
    if snap["parked"]:
        failures.append(f"{snap['parked']} listings are parked")
    if not state.quiet_reached:
        failures.append(f"system did not go quiet within 90 s: {snap}")

    rate_limited = 0
    applied_keys: Counter[str] = Counter()
    matches: dict[str, tuple[int, int]] = {}
    for channel in CHANNELS:
        events = sim_events(http, channel, state.log_base[channel])
        rate_limited += sum(1 for event in events if event["type"] == "rate_limited")
        for event in events:
            if event["type"] == "adjust_applied":
                applied_keys[event["key"]] += 1
        inventory = http.get(sim_url(channel, "/inventory")).json()
        matching = 0
        for sku in SKUS:
            displayed = inventory.get(sku)
            if displayed == ledger_on_hand.get(sku):
                matching += 1
            else:
                failures.append(
                    f"channel {channel} shows {displayed} for {sku}, ledger on_hand is {ledger_on_hand.get(sku)}"
                )
        matches[channel] = (matching, len(SKUS))

    for key, count in applied_keys.items():
        if count > 1:
            failures.append(f"adjust key {key} was applied {count} times on the simulators")
    if rate_limited:
        failures.append(f"simulators logged {rate_limited} rate_limited events")

    return matches, rate_limited


def print_summary(
    state: RunState, snap: dict[str, int], matches: dict[str, tuple[int, int]], rate_limited: int, faults: bool
) -> None:
    per_channel = ", ".join(f"{ch} {matches[ch][0]}/{matches[ch][1]}" for ch in CHANNELS)
    cancels = sum(1 for order in state.placed if order.cancelled)
    rows = [
        ("orders placed", str(ORDER_COUNT)),
        ("orders accepted", str(len(state.placed))),
        ("orders refused", str(state.refused)),
        ("cancels", str(cancels)),
        ("cancel raced create", str(snap["cancel_raced"])),
        ("adjustments", f"{ADJUST_COUNT} (+{ADJUST_DELTA} each, {state.replays} replayed)"),
        ("per-channel match", per_channel),
        ("inbound done", str(snap["inbound_done"])),
        ("inbound dead", str(snap["inbound_dead"])),
        ("429 count", str(rate_limited)),
        ("seconds to quiet", str(state.seconds_to_quiet)),
        ("faults", "on" if faults else "off"),
    ]
    width = max(len(name) for name, _ in rows)
    print(f"{'metric':<{width}}  value")
    print(f"{'-' * width}  {'-' * 40}")
    for name, value in rows:
        print(f"{name:<{width}}  {value}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="ShelfSync end-to-end smoke test")
    parser.add_argument("--faults", action="store_true", help="turn on duplicate and apply-then-500 faults")
    args = parser.parse_args(argv)
    rng = random.Random(SEED)
    state = RunState()

    with httpx.Client(timeout=10.0) as http:
        try:
            reset_database()
            seed_database()
            reset_simulators(http)
            record_log_bases(http, state)
            restart_push_worker(http)
            if args.faults:
                set_faults(http, FAULTS)
            with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
                api_key = create_api_key(conn, "smoke")

                place_orders(http, rng, state)
                cancel_remaining(http, rng, state)
                # Adjustment targets are chosen from the ledger's on_hand, so wait until the creates are in.
                wait_for_ingestion(conn, len(state.placed))
                seller_adjustments(conn, http, rng, api_key, state)
                state.traffic_end = time.monotonic()

                snap = wait_for_quiet(conn, state)
                matches, rate_limited = check_results(conn, http, state, snap)
        except SmokeError as exc:
            print(f"FAIL: {exc}")
            return 1
        finally:
            if args.faults:
                set_faults(http, SPEC_DEFAULTS)

    print_summary(state, snap, matches, rate_limited, args.faults)
    if state.failures:
        for failure in state.failures:
            print(f"FAIL: {failure}")
        return 1
    print("PASS: all assertions held")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
