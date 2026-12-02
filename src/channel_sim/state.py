from __future__ import annotations

import asyncio
import random
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from channel_sim.bucket import LeakyBucket
from channel_sim.config import Config
from channel_sim.delivery import Sender, WebhookDeliverer
from channel_sim.simlog import EventLog


@dataclass(frozen=True)
class Reply:
    status: int
    body: Any
    headers: dict[str, str] = field(default_factory=dict)


@dataclass
class Order:
    order_id: str
    created_at: datetime
    line_items: list[dict[str, Any]]
    cancelled_at: datetime | None = None

    def as_json(self) -> dict[str, Any]:
        return {
            "id": self.order_id,
            "created_at": self.created_at.isoformat(),
            "cancelled_at": self.cancelled_at.isoformat() if self.cancelled_at else None,
            "line_items": self.line_items,
        }


@dataclass
class IdempotencyEntry:
    body_hash: str
    code: int | None = None
    body: Any = None

    @property
    def in_progress(self) -> bool:
        return self.code is None


class SimState:
    def __init__(
        self,
        config: Config,
        clock: Callable[[], float],
        sender_source: Callable[[], Sender],
    ) -> None:
        self.config = config
        self.rng = random.Random(config.seed)
        self.log = EventLog(config)
        self.bucket = LeakyBucket(clock)
        self.deliveries = WebhookDeliverer(config, self.rng, self.log, sender_source)
        # One lock guards every state change. It is released during the adjust latency so
        # a concurrent request with the same key can see the in-progress marker.
        self.lock = asyncio.Lock()
        self.stock: dict[str, int] = {}
        self.orders: dict[str, Order] = {}
        self.idempotency: dict[str, IdempotencyEntry] = {}
        self._order_number = 0

    def update_config(self, updates: dict[str, Any]) -> dict[str, Any]:
        self.config.apply_updates(updates)
        if "seed" in updates:
            self.rng.seed(self.config.seed)
        return self.config.to_dict()

    async def reset(self, stock: dict[str, int]) -> Reply:
        async with self.lock:
            self.orders.clear()
            self.idempotency.clear()
            self.bucket.reset()
            self._order_number = 0
            self.stock = dict(stock)
            self.log.record("reset", displayed_after=dict(self.stock))
            return Reply(200, {"stock": dict(self.stock)})

    async def place_order(self, order_id: str | None, lines: list[tuple[str, int]]) -> Reply:
        async with self.lock:
            needed: dict[str, int] = {}
            for sku, quantity in lines:
                needed[sku] = needed.get(sku, 0) + quantity
            for sku in needed:
                if sku not in self.stock:
                    return Reply(404, {"error": "UNKNOWN_SKU", "sku": sku})
            for sku, quantity in needed.items():
                if self.stock[sku] < quantity:
                    self.log.record("order_refused", sku=sku, quantity=quantity, reason="insufficient")
                    return Reply(409, {"accepted": False, "reason": "insufficient", "sku": sku})

            resolved_id = order_id if order_id is not None else self._next_order_id()
            if resolved_id in self.orders:
                return Reply(409, {"accepted": False, "reason": "duplicate_id", "id": resolved_id})

            for sku, quantity in needed.items():
                self.stock[sku] -= quantity
            created_at = datetime.now(timezone.utc)
            line_items = [{"sku": sku, "quantity": quantity} for sku, quantity in lines]
            self.orders[resolved_id] = Order(resolved_id, created_at, line_items)
            self.log.record(
                "order_accepted",
                order_id=resolved_id,
                line_items=line_items,
                displayed_after=self._snapshot(needed),
            )
            self.deliveries.schedule(
                "orders/create",
                {"id": resolved_id, "created_at": created_at.isoformat(), "line_items": line_items},
            )
            return Reply(201, {"id": resolved_id, "accepted": True})

    async def cancel_order(self, order_id: str) -> Reply:
        async with self.lock:
            order = self.orders.get(order_id)
            if order is None:
                return Reply(404, {"error": "UNKNOWN_ORDER", "id": order_id})
            if order.cancelled_at is not None:
                return Reply(409, {"error": "ALREADY_CANCELLED", "id": order_id})
            restored: dict[str, int] = {}
            for item in order.line_items:
                restored[item["sku"]] = restored.get(item["sku"], 0) + item["quantity"]
                self.stock[item["sku"]] += item["quantity"]
            order.cancelled_at = datetime.now(timezone.utc)
            self.log.record(
                "order_cancelled",
                order_id=order_id,
                displayed_after=self._snapshot(restored),
            )
            self.deliveries.schedule(
                "orders/cancelled",
                {"id": order_id, "cancelled_at": order.cancelled_at.isoformat()},
            )
            return Reply(200, {"id": order_id, "cancelled_at": order.cancelled_at.isoformat()})

    async def list_orders(self, since: datetime | None) -> Reply:
        async with self.lock:
            items = [
                order.as_json()
                for order in self.orders.values()
                if since is None or order.created_at >= since
            ]
        return Reply(200, {"orders": items})

    async def inventory(self) -> Reply:
        async with self.lock:
            return Reply(200, dict(self.stock))

    async def inventory_item(self, sku: str) -> Reply:
        async with self.lock:
            if sku not in self.stock:
                return Reply(404, {"error": "UNKNOWN_SKU", "sku": sku})
            return Reply(200, {"sku": sku, "quantity": self.stock[sku]})

    async def set_quantity(self, sku: str, quantity: int, change_from: int | None) -> Reply:
        async with self.lock:
            limited = self._rate_limited("inventory/set")
            if limited is not None:
                return limited
            if sku not in self.stock:
                return Reply(404, {"error": "UNKNOWN_SKU", "sku": sku})
            current = self.stock[sku]
            if change_from is not None and change_from != current:
                self.log.record("set_conflict", sku=sku, change_from=change_from, current=current)
                return Reply(409, {"error": "CHANGE_FROM_MISMATCH", "current": current})
            self.stock[sku] = quantity
            self.log.record("set_applied", sku=sku, quantity=quantity, displayed_after={sku: quantity})
            return Reply(200, {"sku": sku, "quantity": quantity})

    async def adjust(self, sku: str, delta: int, key: str, body_hash: str) -> Reply:
        async with self.lock:
            limited = self._rate_limited("inventory/adjust")
            if limited is not None:
                return limited
            existing = self.idempotency.get(key)
            if existing is not None:
                return self._replay(key, existing, body_hash)
            entry = IdempotencyEntry(body_hash)
            self.idempotency[key] = entry
        await asyncio.sleep(self.config.adjust_latency)
        async with self.lock:
            return self._apply_adjust(key, entry, sku, delta)

    def _rate_limited(self, endpoint: str) -> Reply | None:
        retry_after = self.bucket.try_take(self.config.bucket_capacity, self.config.leak_per_sec)
        if retry_after is None:
            return None
        self.log.record("rate_limited", endpoint=endpoint, retry_after=retry_after)
        return Reply(429, {"error": "RATE_LIMITED"}, {"Retry-After": str(retry_after)})

    def _replay(self, key: str, entry: IdempotencyEntry, body_hash: str) -> Reply:
        if entry.in_progress:
            self.log.record("adjust_concurrent", key=key)
            return Reply(409, {"error": "IDEMPOTENCY_CONCURRENT_REQUEST"})
        if entry.body_hash != body_hash:
            self.log.record("adjust_mismatch", key=key)
            return Reply(422, {"error": "IDEMPOTENCY_KEY_PARAMETER_MISMATCH"})
        self.log.record("adjust_replayed", key=key)
        return Reply(entry.code or 200, entry.body, {"Idempotent-Replayed": "true"})

    def _apply_adjust(self, key: str, entry: IdempotencyEntry, sku: str, delta: int) -> Reply:
        # Faults are rolled before the SKU check, as the spec orders them.
        if self.rng.random() < self.config.error_prob:
            self.idempotency.pop(key, None)
            self.log.record("adjust_error", key=key, sku=sku, fault="error", status=503)
            return Reply(503, {"error": "SERVICE_UNAVAILABLE"})
        apply_then_500 = self.rng.random() < self.config.apply_then_500_prob
        if sku not in self.stock:
            entry.code, entry.body = 404, {"error": "UNKNOWN_SKU", "sku": sku}
            return Reply(404, entry.body)

        self.stock[sku] += delta
        entry.code, entry.body = 200, {"sku": sku, "quantity": self.stock[sku]}
        displayed = {sku: self.stock[sku]}
        if apply_then_500:
            # The delta is applied, so it is logged as applied; the 500 only hides the response.
            # The stored response is the 200 the client should have seen, so a retry replays it.
            self.log.record(
                "adjust_applied",
                key=key,
                sku=sku,
                delta=delta,
                fault="apply_then_500",
                status=500,
                displayed_after=displayed,
            )
            return Reply(500, {"error": "INTERNAL_ERROR"})
        self.log.record("adjust_applied", key=key, sku=sku, delta=delta, displayed_after=displayed)
        return Reply(200, entry.body)

    def _next_order_id(self) -> str:
        while True:
            self._order_number += 1
            candidate = f"{self.config.channel_id}-{self._order_number:06d}"
            if candidate not in self.orders:
                return candidate

    def _snapshot(self, skus: dict[str, int]) -> dict[str, int]:
        return {sku: self.stock[sku] for sku in skus}
