from __future__ import annotations

import threading

from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool, ConnectionPool

from shelfsync.config import get_settings

_pool: ConnectionPool | None = None
_pool_lock = threading.Lock()
_async_pool: AsyncConnectionPool | None = None


def get_pool() -> ConnectionPool:
    """Sync pool for the API threadpool and the order workers.

    A lock guards creation because FastAPI runs sync endpoints in many threads at once.
    """
    global _pool
    with _pool_lock:
        if _pool is None:
            _pool = ConnectionPool(
                conninfo=get_settings().database_url,
                kwargs={"row_factory": dict_row},
                open=True,
            )
        return _pool


async def get_async_pool() -> AsyncConnectionPool:
    """Async pool for the push worker. It is created on first call and bound to that event loop."""
    global _async_pool
    if _async_pool is None:
        _async_pool = AsyncConnectionPool(
            conninfo=get_settings().database_url,
            kwargs={"row_factory": dict_row},
            open=False,
        )
    await _async_pool.open()
    return _async_pool


def close_pools() -> None:
    global _pool
    with _pool_lock:
        if _pool is not None:
            _pool.close()
            _pool = None


async def close_async_pool() -> None:
    global _async_pool
    if _async_pool is not None:
        await _async_pool.close()
        _async_pool = None
