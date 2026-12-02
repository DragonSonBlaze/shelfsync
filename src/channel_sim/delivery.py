from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import logging
import random
import uuid
from collections.abc import Awaitable, Callable
from typing import Any

import httpx

from channel_sim.config import Config
from channel_sim.simlog import EventLog

Sender = Callable[[str, dict[str, str], bytes], Awaitable[int]]

logger = logging.getLogger(__name__)


def sign(secret: str, body: bytes) -> str:
    digest = hmac.new(secret.encode("utf-8"), body, hashlib.sha256).digest()
    return base64.b64encode(digest).decode("ascii")


def make_http_sender(timeout: float = 5.0) -> Sender:
    client = httpx.AsyncClient(timeout=timeout)

    async def send(url: str, headers: dict[str, str], body: bytes) -> int:
        response = await client.post(url, headers=headers, content=body)
        return response.status_code

    return send


class WebhookDeliverer:
    """Schedules webhook deliveries as background tasks, with drops, duplicates and retries.

    The sender is looked up on every attempt, so a test can replace app.state.sender
    after the app was built and the next delivery uses the replacement.
    """

    def __init__(
        self,
        config: Config,
        rng: random.Random,
        log: EventLog,
        sender_source: Callable[[], Sender],
    ) -> None:
        self._config = config
        self._rng = rng
        self._log = log
        self._sender_source = sender_source
        self._tasks: set[asyncio.Task[None]] = set()

    def schedule(self, topic: str, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        delivery_id = str(uuid.uuid4())
        if self._rng.random() < self._config.drop_prob:
            self._log.record("webhook_dropped", topic=topic, delivery_id=delivery_id)
            return
        self._spawn(topic, delivery_id, body, self._delay())
        if self._rng.random() < self._config.dup_prob:
            # A redelivery of the same event reuses the delivery id, which is what the receiver dedupes on.
            self._spawn(topic, delivery_id, body, self._delay())
        if self._rng.random() < self._config.dup_new_id_prob:
            self._spawn(topic, str(uuid.uuid4()), body, self._delay())

    async def wait_idle(self) -> None:
        while True:
            pending = [task for task in self._tasks if not task.done()]
            if not pending:
                return
            await asyncio.wait(pending)

    def _delay(self) -> float:
        return self._rng.uniform(self._config.delay_min, self._config.delay_max)

    def _spawn(self, topic: str, delivery_id: str, body: bytes, delay: float) -> None:
        task = asyncio.get_running_loop().create_task(self._deliver(topic, delivery_id, body, delay))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    def _headers(self, topic: str, delivery_id: str, body: bytes) -> dict[str, str]:
        return {
            "Content-Type": "application/json",
            "X-Channel-Topic": topic,
            "X-Channel-Delivery-Id": delivery_id,
            "X-Channel-Hmac-Sha256": sign(self._config.webhook_secret, body),
        }

    async def _deliver(self, topic: str, delivery_id: str, body: bytes, delay: float) -> None:
        await asyncio.sleep(delay)
        attempt = 1
        while True:
            status, error = await self._send_once(topic, delivery_id, body)
            fields: dict[str, Any] = {
                "topic": topic,
                "delivery_id": delivery_id,
                "attempt": attempt,
                "status": status,
            }
            if error is not None:
                fields["error"] = error
            self._log.record("webhook_sent", **fields)
            if status is not None and 200 <= status < 300:
                return
            if attempt >= self._config.webhook_max_attempts:
                self._log.record(
                    "webhook_failed",
                    topic=topic,
                    delivery_id=delivery_id,
                    attempts=attempt,
                    status=status,
                )
                return
            await asyncio.sleep(self._config.retry_base * 2 ** (attempt - 1))
            attempt += 1

    async def _send_once(self, topic: str, delivery_id: str, body: bytes) -> tuple[int | None, str | None]:
        headers = self._headers(topic, delivery_id, body)
        try:
            status = await self._sender_source()(self._config.webhook_url, headers, body)
        except (httpx.HTTPError, OSError) as exc:
            return None, repr(exc)
        return status, None
