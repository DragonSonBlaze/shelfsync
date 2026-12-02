from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from shelfsync import auth, db, ledger, wake
from shelfsync.config import get_settings
from shelfsync.idempotency import run_idempotent

router = APIRouter()

_MAX_IDEMPOTENCY_KEY_LENGTH = 200
_MAX_BIGINT = 2**63 - 1


class AdjustmentIn(BaseModel):
    delta: int
    note: str = ""


def require_api_key(authorization: str | None = Header(default=None)) -> int:
    scheme, _, token = (authorization or "").partition(" ")
    if scheme != "Bearer" or not token:
        raise HTTPException(status_code=401, detail="unauthorized", headers={"WWW-Authenticate": "Bearer"})
    with db.get_pool().connection() as conn:
        api_key_id = auth.authenticate(conn, token)
    if api_key_id is None:
        raise HTTPException(status_code=401, detail="unauthorized", headers={"WWW-Authenticate": "Bearer"})
    return api_key_id


_ORDER_PAGE_SQL = """
SELECT o.order_id, o.channel_id, o.external_order_id, o.status, o.channel_created_at,
       COALESCE(SUM(l.short_qty), 0) AS short_units
  FROM orders o
  JOIN order_line l ON l.order_id = o.order_id
 WHERE o.order_id < %(before)s
 GROUP BY o.order_id
HAVING NOT %(shortfall)s OR (o.status = 'accepted' AND SUM(l.short_qty) > 0)
 ORDER BY o.order_id DESC
 LIMIT %(limit)s
"""

_CHANNEL_STATUS_SQL = """
SELECT c.channel_id,
       (SELECT COUNT(*) FROM pending_delta d
         WHERE d.channel_id = c.channel_id AND d.batch_id IS NULL) AS unbatched_deltas,
       (SELECT COUNT(*) FROM push_batch b
         WHERE b.channel_id = c.channel_id AND b.status = 'pending') AS pending_batches,
       (SELECT EXTRACT(EPOCH FROM (now() - MIN(t.created_at))) FROM (
            SELECT created_at FROM pending_delta d
             WHERE d.channel_id = c.channel_id AND d.batch_id IS NULL
            UNION ALL
            SELECT created_at FROM push_batch b
             WHERE b.channel_id = c.channel_id AND b.status = 'pending') AS t) AS oldest_pending_age_s,
       (SELECT COUNT(*) FROM listing l
         WHERE l.channel_id = c.channel_id AND l.state = 'parked') AS parked_listings
  FROM channel c
 ORDER BY c.channel_id
"""


def _run_adjustment(
    api_key_id: int, sku_id: str, idempotency_key: str, raw_body: bytes, body: AdjustmentIn
) -> tuple[int, dict[str, Any], bool]:
    ref = f"adj:{api_key_id}:{idempotency_key}"
    channels_to_wake: list[str] = []
    with db.get_pool().connection() as conn, conn.transaction():

        def handler() -> tuple[int, dict[str, Any]]:
            # Errors are returned, not raised, so the stored response replays the same error.
            try:
                on_hand, movement_id, channels = ledger.apply_adjustment(
                    conn, sku_id, body.delta, ref
                )
            except ledger.UnknownSku:
                return 404, {"error": "unknown_sku"}
            except ledger.InvalidAdjustment:
                return 422, {"error": "invalid_adjustment"}
            channels_to_wake.extend(channels)
            return 201, {"sku_id": sku_id, "on_hand": on_hand, "movement_id": movement_id}

        status, payload, replayed = run_idempotent(
            conn, api_key_id, idempotency_key, raw_body, handler
        )

    # Wake only after commit. A woken lane that reads before commit would find nothing to send.
    # A replay wrote nothing new, so it wakes nobody.
    if status == 201 and not replayed:
        wake.wake_sync(get_settings().redis_url, channels_to_wake)
    return status, payload, replayed


@router.get("/skus/{sku_id}")
def get_sku(sku_id: str, _api_key_id: int = Depends(require_api_key)) -> Any:
    with db.get_pool().connection() as conn, conn.transaction():
        view = ledger.get_sku_view(conn, sku_id)
    if view is None:
        return JSONResponse(status_code=404, content={"error": "unknown_sku"})
    return view


@router.post("/skus/{sku_id}/adjustments")
async def adjust_sku(
    sku_id: str,
    body: AdjustmentIn,
    request: Request,
    api_key_id: int = Depends(require_api_key),
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> JSONResponse:
    # This route is async only to read the raw body, which the idempotency hash covers.
    # Starlette caches the body, so the request model above still parses the same bytes.
    if idempotency_key is None or not 1 <= len(idempotency_key) <= _MAX_IDEMPOTENCY_KEY_LENGTH:
        return JSONResponse(status_code=400, content={"error": "idempotency_key_required"})
    raw_body = await request.body()
    status, payload, replayed = await run_in_threadpool(
        _run_adjustment, api_key_id, sku_id, idempotency_key, raw_body, body
    )
    headers = {"Idempotent-Replayed": "true"} if replayed else None
    return JSONResponse(status_code=status, content=payload, headers=headers)


@router.get("/orders")
def list_orders(
    shortfall: bool = False,
    limit: int = Query(default=50, ge=1, le=200),
    cursor: int | None = Query(default=None, ge=1, le=_MAX_BIGINT),
    _api_key_id: int = Depends(require_api_key),
) -> dict[str, Any]:
    before = cursor if cursor is not None else _MAX_BIGINT
    with db.get_pool().connection() as conn, conn.transaction():
        rows = conn.execute(
            _ORDER_PAGE_SQL, {"before": before, "shortfall": shortfall, "limit": limit + 1}
        ).fetchall()
        page = rows[:limit]
        line_rows = conn.execute(
            "SELECT order_id, sku_id, qty, short_qty FROM order_line "
            "WHERE order_id = ANY(%s) ORDER BY order_id, sku_id",
            ([row["order_id"] for row in page],),
        ).fetchall()

    lines_by_order: dict[int, list[dict[str, Any]]] = {}
    for line in line_rows:
        lines_by_order.setdefault(line["order_id"], []).append(
            {"sku_id": line["sku_id"], "qty": line["qty"], "short_qty": line["short_qty"]}
        )
    items = [
        {
            "order_id": row["order_id"],
            "channel_id": row["channel_id"],
            "external_order_id": row["external_order_id"],
            "status": row["status"],
            "channel_created_at": (
                row["channel_created_at"].isoformat() if row["channel_created_at"] else None
            ),
            "lines": lines_by_order.get(row["order_id"], []),
            "short_units": int(row["short_units"]),
        }
        for row in page
    ]
    next_cursor = page[-1]["order_id"] if len(rows) > limit else None
    return {"items": items, "next_cursor": next_cursor}


@router.get("/sync-status")
def sync_status(_api_key_id: int = Depends(require_api_key)) -> dict[str, Any]:
    with db.get_pool().connection() as conn, conn.transaction():
        channel_rows = conn.execute(_CHANNEL_STATUS_SQL).fetchall()
        inbound_rows = conn.execute(
            "SELECT status, COUNT(*) AS n FROM inbound_event GROUP BY status"
        ).fetchall()

    inbound = {"new": 0, "dead": 0}
    for row in inbound_rows:
        if row["status"] in inbound:
            inbound[row["status"]] = int(row["n"])

    channels = [
        {
            "channel_id": row["channel_id"],
            "unbatched_deltas": int(row["unbatched_deltas"]),
            "pending_batches": int(row["pending_batches"]),
            "oldest_pending_age_s": (
                round(float(row["oldest_pending_age_s"]), 3)
                if row["oldest_pending_age_s"] is not None
                else None
            ),
            "parked_listings": int(row["parked_listings"]),
        }
        for row in channel_rows
    ]
    return {"channels": channels, "inbound": inbound}
