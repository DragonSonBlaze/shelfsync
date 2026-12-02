from __future__ import annotations

from pathlib import Path

import psycopg

from shelfsync.config import get_settings
from shelfsync.log import get_logger

log = get_logger(__name__)

MIGRATIONS_DIR = Path(__file__).resolve().parents[2] / "migrations"


def apply_migrations(conn: psycopg.Connection) -> list[str]:
    """Apply every migration file not yet recorded, in filename order.

    Each file runs in its own transaction. The first file creates schema_migrations
    itself, so the table is checked for before reading it.
    """
    applied: set[str] = set()
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass('schema_migrations') IS NOT NULL")
        if cur.fetchone()[0]:
            cur.execute("SELECT version FROM schema_migrations")
            applied = {row[0] for row in cur.fetchall()}

    newly_applied: list[str] = []
    for path in sorted(MIGRATIONS_DIR.glob("*.sql")):
        version = path.stem
        if version in applied:
            continue
        sql = path.read_text(encoding="utf-8")
        with conn.transaction():
            conn.execute(sql)
            conn.execute("INSERT INTO schema_migrations (version) VALUES (%s)", (version,))
        newly_applied.append(version)
        log.info("migration_applied", extra={"version": version})
    return newly_applied


def main() -> None:
    with psycopg.connect(get_settings().database_url, autocommit=True) as conn:
        applied = apply_migrations(conn)
    if not applied:
        log.info("migrations_up_to_date")
