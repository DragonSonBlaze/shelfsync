from __future__ import annotations

import uuid

import psycopg
from fastapi.testclient import TestClient
from psycopg import sql

from shelfsync.api.app import app
from shelfsync.config import get_settings
from shelfsync.migrate import apply_migrations

SCHEMA_TABLES = [
    "schema_migrations",
    "channel",
    "sku",
    "listing",
    "orders",
    "order_line",
    "stock_movement",
    "push_batch",
    "pending_delta",
    "inbound_event",
    "api_key",
    "idempotency_key",
]


def test_migration_applies_once_and_rerun_is_a_no_op():
    schema = f"migtest_{uuid.uuid4().hex[:8]}"
    with psycopg.connect(get_settings().database_url, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        try:
            conn.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
            assert apply_migrations(conn) == ["001_init"]
            assert apply_migrations(conn) == []
            rows = conn.execute("SELECT version FROM schema_migrations").fetchall()
            assert rows == [("001_init",)]
        finally:
            conn.execute("SET search_path TO public")
            conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def test_every_schema_table_exists(pool):
    with pool.connection() as conn:
        rows = conn.execute(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = 'public' AND table_name = ANY(%s)",
            (SCHEMA_TABLES,),
        ).fetchall()
    found = {row["table_name"] for row in rows}
    assert found == set(SCHEMA_TABLES)


def test_healthz_returns_ok(pool):
    client = TestClient(app)
    response = client.get("/healthz")
    assert response.status_code == 200
    assert response.json() == {"ok": True}
