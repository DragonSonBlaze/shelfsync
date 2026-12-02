from __future__ import annotations

import json
import logging
import time
from typing import Any

from channel_sim.config import Config

logger = logging.getLogger(__name__)


class EventLog:
    """Keeps every event in memory for /admin/log and appends it as one JSON line to the log file.

    The file path is read from the live config on each write, so a runtime change to
    log_path takes effect on the next event.
    """

    def __init__(self, config: Config) -> None:
        self._config = config
        self._events: list[dict[str, Any]] = []
        self._seq = 0

    def record(self, event_type: str, **fields: Any) -> dict[str, Any]:
        self._seq += 1
        entry: dict[str, Any] = {"seq": self._seq, "ts": time.time(), "type": event_type, **fields}
        self._events.append(entry)
        self._append_to_file(entry)
        return entry

    def since(self, seq: int) -> list[dict[str, Any]]:
        return [event for event in self._events if event["seq"] > seq]

    def _append_to_file(self, entry: dict[str, Any]) -> None:
        line = json.dumps(entry, default=str)
        try:
            with open(self._config.log_path, "a", encoding="utf-8") as handle:
                handle.write(line + "\n")
        except OSError:
            # The in-memory log still has the event, so a broken file must not fail the request.
            logger.exception("could not append to simulator log %s", self._config.log_path)
