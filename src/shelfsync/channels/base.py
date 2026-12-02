from __future__ import annotations

from dataclasses import dataclass
from typing import Literal, Protocol


@dataclass(frozen=True)
class PushResult:
    kind: Literal["ok", "retry", "rate_limited", "permanent"]
    http_status: int | None
    retry_after: float | None = None
    error: str | None = None


class ChannelClient(Protocol):
    async def adjust(self, external_ref: str, delta: int, idempotency_key: str) -> PushResult: ...

    async def get_quantity(self, external_ref: str) -> int | None: ...
