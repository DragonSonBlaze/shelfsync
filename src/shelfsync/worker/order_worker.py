from __future__ import annotations

import signal
import threading
from datetime import datetime
from types import FrameType
from typing import Any

import psycopg
from psycopg_pool import ConnectionPool

from shelfsync import db, ledger, wake
from shelfsync.config import get_settings
from shelfsync.ledger import CancelResult, OrderLine, OrderResult
from shelfsync.log import get_logger

log = get_logger(__name__)

ORDER_TOPIC = "orders/create"
CANCEL_TOPIC = "orders/cancelled"
IDLE_SLEEP_SECONDS = 0.2
CLAIM_LIMIT = 10
MAX_BACKOFF_SECONDS = 60
MAX_ERROR_LENGTH = 500

# Claiming bumps next_attempt_at, so a claimed event is invisible to other workers for a
# while. If this worker dies mid-event, the event becomes claimable again by itself.
CLAIM_SQL = """
UPDATE inbound_event
   SET attempts = attempts + 1,
       next_attempt_at = now() + make_interval(secs => LEAST(30 * power(2, attempts), 600))
 WHERE id IN (SELECT id FROM inbound_event
               WHERE status = 'new' AND next_attempt_at <= now()
               ORDER BY id LIMIT %(limit)s
               FOR UPDATE SKIP LOCKED)
RETURNING id, channel_id, topic, payload, attempts
"""

RECORD_FAILURE_SQL = """
UPDATE inbound_event
   SET last_error = %(error)s,
       status = CASE WHEN %(attempts)s >= %(max_attempts)s THEN 'dead' ELSE status END,
       next_attempt_at = now() + make_interval(secs => LEAST(power(2, %(attempts)s), %(max_backoff)s))
 WHERE id = %(id)s
"""

MARK_DONE_SQL = (
    "UPDATE inbound_event SET status = 'done', processed_at = now(), last_error = NULL WHERE id = %s"
)

_stop = threading.Event()


def claim_events(conn: psycopg.Connection, limit: int = CLAIM_LIMIT) -> list[dict[str, Any]]:
    # The claim commits on its own, before any event is processed, so the bumped
    # attempts count survives even if processing rolls back.
    with conn.transaction():
        return conn.execute(CLAIM_SQL, {"limit": limit}).fetchall()


def _parse_created_at(value: Any) -> datetime | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(f"created_at must be an ISO 8601 string, got {value!r}")
    return datetime.fromisoformat(value)


def _external_id(payload: dict[str, Any]) -> str:
    value = payload["id"]
    if isinstance(value, bool) or not isinstance(value, (int, str)) or value == "":
        raise ValueError(f"order id must be a non-empty string or integer, got {value!r}")
    return str(value)


def _order_lines(payload: dict[str, Any]) -> list[OrderLine]:
    items = payload["line_items"]
    if not isinstance(items, list):
        raise ValueError("line_items must be a list")
    return [OrderLine(sku_id=str(item["sku"]), qty=int(item["quantity"])) for item in items]


def _apply(conn: psycopg.Connection, event: dict[str, Any]) -> OrderResult | CancelResult:
    payload = event["payload"]
    channel_id = event["channel_id"]
    if event["topic"] == ORDER_TOPIC:
        return ledger.apply_order(
            conn,
            channel_id,
            _external_id(payload),
            _order_lines(payload),
            _parse_created_at(payload.get("created_at")),
        )
    if event["topic"] == CANCEL_TOPIC:
        return ledger.apply_cancel(conn, channel_id, _external_id(payload))
    raise ValueError(f"unsupported topic {event['topic']!r} on event {event['id']}")


def _record_failure(pool: ConnectionPool, event: dict[str, Any], exc: Exception, max_attempts: int) -> str:
    attempts = event["attempts"]
    status = "dead" if attempts >= max_attempts else "failed"
    try:
        with pool.connection() as conn, conn.transaction():
            conn.execute(
                RECORD_FAILURE_SQL,
                {
                    "error": repr(exc)[:MAX_ERROR_LENGTH],
                    "attempts": attempts,
                    "max_attempts": max_attempts,
                    "max_backoff": MAX_BACKOFF_SECONDS,
                    "id": event["id"],
                },
            )
    except Exception:
        # The claim already pushed next_attempt_at out, so the event is retried later even
        # when this write fails.
        log.exception("event_failure_not_recorded", extra={"event_id": event["id"]})
        return "failed"
    log.warning(
        "event_failed",
        extra={"event_id": event["id"], "attempts": attempts, "status": status, "error": repr(exc)},
    )
    return status


def process_event(
    pool: ConnectionPool,
    event: dict[str, Any],
    redis_url: str,
    max_attempts: int | None = None,
) -> str:
    """Apply one claimed event to the ledger. Returns 'done', 'failed' or 'dead'."""
    if max_attempts is None:
        max_attempts = get_settings().event_max_attempts
    try:
        with pool.connection() as conn, conn.transaction():
            result = _apply(conn, event)
            conn.execute(MARK_DONE_SQL, (event["id"],))
    except Exception as exc:
        return _record_failure(pool, event, exc, max_attempts)

    # Wake the push lanes only after the commit, so a lane never reads a delta that is
    # not visible yet.
    wake.wake_sync(redis_url, result.channels_to_wake)
    log.info("event_done", extra={"event_id": event["id"], "status": result.status})
    return "done"


def _request_stop(_signum: int, _frame: FrameType | None) -> None:
    _stop.set()


def main() -> None:
    settings = get_settings()
    pool = db.get_pool()
    signal.signal(signal.SIGTERM, _request_stop)
    signal.signal(signal.SIGINT, _request_stop)
    log.info("order_worker_started", extra={"worker_id": settings.worker_id})

    while not _stop.is_set():
        with pool.connection() as conn:
            events = claim_events(conn)
        if not events:
            _stop.wait(IDLE_SLEEP_SECONDS)
            continue
        # A claimed batch is finished even after SIGTERM. Dropping it would leave the
        # events invisible until their visibility timeout runs out.
        for event in events:
            process_event(pool, event, settings.redis_url)
    log.info("order_worker_stopped", extra={"worker_id": settings.worker_id})
