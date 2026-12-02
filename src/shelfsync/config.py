from __future__ import annotations

import os
import socket
from dataclasses import dataclass
from functools import lru_cache


@dataclass(frozen=True)
class Settings:
    database_url: str
    redis_url: str
    worker_id: str
    push_lanes_per_channel: int
    push_processes: int
    lease_seconds: int
    channel_call_timeout: float
    batch_max_age_seconds: int
    event_max_attempts: int
    log_level: str


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings(
        database_url=os.environ.get(
            "DATABASE_URL", "postgresql://shelfsync:shelfsync@localhost:5440/shelfsync"
        ),
        redis_url=os.environ.get("REDIS_URL", "redis://localhost:6390/0"),
        worker_id=os.environ.get("WORKER_ID", f"{socket.gethostname()}:{os.getpid()}"),
        push_lanes_per_channel=int(os.environ.get("PUSH_LANES_PER_CHANNEL", "4")),
        push_processes=int(os.environ.get("PUSH_PROCESSES", "1")),
        lease_seconds=int(os.environ.get("LEASE_SECONDS", "30")),
        channel_call_timeout=float(os.environ.get("CHANNEL_CALL_TIMEOUT", "5.0")),
        batch_max_age_seconds=int(os.environ.get("BATCH_MAX_AGE_SECONDS", "3600")),
        event_max_attempts=int(os.environ.get("EVENT_MAX_ATTEMPTS", "8")),
        log_level=os.environ.get("LOG_LEVEL", "INFO"),
    )
