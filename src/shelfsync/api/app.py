from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.concurrency import run_in_threadpool

from shelfsync import db
from shelfsync.api import seller, webhooks


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    yield
    db.close_pools()
    await db.close_async_pool()


app = FastAPI(title="ShelfSync", lifespan=lifespan)
app.include_router(seller.router, prefix="/v1")
app.include_router(webhooks.router)


def _ping() -> None:
    with db.get_pool().connection() as conn:
        conn.execute("SELECT 1")


@app.get("/healthz")
async def healthz() -> dict[str, bool]:
    await run_in_threadpool(_ping)
    return {"ok": True}
