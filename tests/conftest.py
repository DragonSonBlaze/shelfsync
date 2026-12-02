from __future__ import annotations

import os

# Tests default to Postgres database shelfsync_test (created if missing) and Redis DB 15.
# Both are overridable: DATABASE_URL and TEST_REDIS_URL. The default database is separate
# from the Compose stack's `shelfsync` database, so tests never touch the running stack's rows.
# Variables are set before shelfsync.config is first read, because get_settings() caches its result.
os.environ.setdefault(
    "DATABASE_URL", "postgresql://shelfsync:shelfsync@localhost:5440/shelfsync_test"
)
os.environ["REDIS_URL"] = os.environ.get("TEST_REDIS_URL", "redis://localhost:6390/15")

import psycopg  # noqa: E402
import pytest  # noqa: E402
import pytest_asyncio  # noqa: E402
import redis  # noqa: E402
import redis.asyncio as redis_asyncio  # noqa: E402
from psycopg import sql  # noqa: E402
from psycopg.conninfo import conninfo_to_dict, make_conninfo  # noqa: E402

from shelfsync import db  # noqa: E402
from shelfsync.config import get_settings  # noqa: E402
from shelfsync.migrate import apply_migrations  # noqa: E402


def _ensure_database_exists(database_url: str) -> None:
    params = conninfo_to_dict(database_url)
    target = params["dbname"]
    maintenance_url = make_conninfo(database_url, dbname="postgres")
    with psycopg.connect(maintenance_url, autocommit=True) as conn:
        exists = conn.execute(
            "SELECT 1 FROM pg_database WHERE datname = %s", (target,)
        ).fetchone()
        if exists is None:
            conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(target)))


@pytest.fixture(scope="session")
def pool():
    database_url = get_settings().database_url
    _ensure_database_exists(database_url)
    with psycopg.connect(database_url, autocommit=True) as conn:
        apply_migrations(conn)
    yield db.get_pool()
    db.close_pools()


@pytest.fixture
def clean_db(pool):
    with pool.connection() as conn:
        rows = conn.execute(
            "SELECT tablename FROM pg_tables "
            "WHERE schemaname = 'public' AND tablename <> 'schema_migrations'"
        ).fetchall()
        tables = [row["tablename"] for row in rows]
        if tables:
            conn.execute(
                sql.SQL("TRUNCATE {} RESTART IDENTITY CASCADE").format(
                    sql.SQL(", ").join(sql.Identifier(name) for name in tables)
                )
            )
    yield


@pytest.fixture
def redis_client():
    client = redis.Redis.from_url(os.environ["REDIS_URL"])
    client.flushdb()
    yield client
    client.close()


@pytest_asyncio.fixture
async def async_redis():
    client = redis_asyncio.Redis.from_url(os.environ["REDIS_URL"])
    await client.flushdb()
    yield client
    await client.aclose()
