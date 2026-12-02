from __future__ import annotations

from typing import Any
from urllib.parse import quote

import httpx

from shelfsync.channels.base import PushResult

ADJUST_PATH = "/inventory/adjust"
CONCURRENT_REQUEST_ERROR = "IDEMPOTENCY_CONCURRENT_REQUEST"
ERROR_BODY_LIMIT = 500


class SimChannel:
    """Client for a channel simulator: maps its HTTP responses to push results."""

    def __init__(self, base_url: str, http: httpx.AsyncClient) -> None:
        self._base_url = base_url.rstrip("/")
        self._http = http

    async def adjust(self, external_ref: str, delta: int, idempotency_key: str) -> PushResult:
        try:
            response = await self._http.post(
                f"{self._base_url}{ADJUST_PATH}",
                json={"sku": external_ref, "delta": delta},
                headers={"Idempotency-Key": idempotency_key},
            )
        except httpx.TransportError as exc:
            # A timeout or dropped connection doesn't say whether the channel applied the
            # delta, so retry with the same key and let the channel's dedupe decide.
            return PushResult("retry", None, error=repr(exc))
        return _classify(response)

    async def get_quantity(self, external_ref: str) -> int | None:
        response = await self._http.get(f"{self._base_url}/inventory/{quote(external_ref, safe='')}")
        if response.status_code == 404:
            return None
        response.raise_for_status()
        return int(response.json()["quantity"])


def _classify(response: httpx.Response) -> PushResult:
    status = response.status_code
    if status == 200:
        return PushResult("ok", status)
    error = f"HTTP {status}: {response.text[:ERROR_BODY_LIMIT]}"
    if status == 429:
        return PushResult("rate_limited", status, retry_after=_retry_after(response), error=error)
    if status >= 500:
        return PushResult("retry", status, error=error)
    # The same key is still being applied by another request, so trying again later is safe.
    if status == 409 and _error_code(response) == CONCURRENT_REQUEST_ERROR:
        return PushResult("retry", status, error=error)
    if 400 <= status < 500:
        return PushResult("permanent", status, error=error)
    return PushResult("retry", status, error=error)


def _retry_after(response: httpx.Response) -> float | None:
    raw = response.headers.get("Retry-After")
    if raw is None:
        return None
    try:
        return float(raw)
    except ValueError:
        return None


def _error_code(response: httpx.Response) -> str | None:
    try:
        body: Any = response.json()
    except ValueError:
        return None
    return body.get("error") if isinstance(body, dict) else None
