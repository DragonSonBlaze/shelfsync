from __future__ import annotations

import hashlib
import secrets

import psycopg

from shelfsync import db


def _hash_key(raw_key: str) -> bytes:
    # Keys carry 32 random bytes, so a fast hash is enough; a slow password hash adds nothing.
    return hashlib.sha256(raw_key.encode("utf-8")).digest()


def create_api_key(conn: psycopg.Connection, label: str) -> str:
    raw_key = secrets.token_urlsafe(32)
    conn.execute(
        "INSERT INTO api_key (key_hash, label) VALUES (%s, %s)",
        (_hash_key(raw_key), label),
    )
    return raw_key


def authenticate(conn: psycopg.Connection, raw_key: str) -> int | None:
    row = conn.execute(
        "SELECT id FROM api_key WHERE key_hash = %s AND revoked_at IS NULL",
        (_hash_key(raw_key),),
    ).fetchone()
    return None if row is None else row["id"]


def create_key_cli(label: str) -> None:
    try:
        with db.get_pool().connection() as conn, conn.transaction():
            raw_key = create_api_key(conn, label)
        print(raw_key)
    finally:
        db.close_pools()
