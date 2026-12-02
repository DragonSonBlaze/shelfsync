from __future__ import annotations

import hashlib
from collections.abc import Callable

import psycopg
from psycopg.types.json import Jsonb


def run_idempotent(
    conn: psycopg.Connection,
    api_key_id: int,
    key: str,
    request_body: bytes,
    handler: Callable[[], tuple[int, dict]],
) -> tuple[int, dict, bool]:
    """Run handler once per (api key, Idempotency-Key). Returns (status, body, replayed).

    The key row and the handler's ledger write share the caller's transaction. A concurrent
    duplicate blocks on the unique insert until that transaction commits, then replays its
    stored response. If the transaction rolls back, the duplicate runs the handler itself.
    """
    request_hash = hashlib.sha256(request_body).digest()
    claimed = conn.execute(
        "INSERT INTO idempotency_key (api_key_id, key, request_hash, status_code, response) "
        "VALUES (%s, %s, %s, 0, %s) ON CONFLICT DO NOTHING RETURNING 1",
        (api_key_id, key, request_hash, Jsonb({})),
    ).fetchone()
    if claimed is not None:
        status, body = handler()
        conn.execute(
            "UPDATE idempotency_key SET status_code = %s, response = %s "
            "WHERE api_key_id = %s AND key = %s",
            (status, Jsonb(body), api_key_id, key),
        )
        return status, body, False

    stored = conn.execute(
        "SELECT request_hash, status_code, response FROM idempotency_key "
        "WHERE api_key_id = %s AND key = %s",
        (api_key_id, key),
    ).fetchone()
    if bytes(stored["request_hash"]) != request_hash:
        return 422, {"error": "idempotency_key_mismatch"}, False
    return stored["status_code"], stored["response"], True
