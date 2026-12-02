from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import httpx

from shelfsync.channels.base import ChannelClient, PushResult
from shelfsync.channels.sim import SimChannel

__all__ = ["ChannelClient", "PushResult", "SimChannel", "make_client"]


def make_client(channel: Mapping[str, Any], http: httpx.AsyncClient) -> ChannelClient:
    kind = channel["kind"]
    if kind == "sim":
        return SimChannel(channel["base_url"], http)
    raise ValueError(f"no channel client for kind {kind!r} (channel {channel['channel_id']!r})")
