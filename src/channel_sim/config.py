from __future__ import annotations

from collections.abc import Mapping
from dataclasses import asdict, dataclass, fields, replace
from typing import Any


class ConfigError(ValueError):
    """A config key is unknown, has the wrong type, or breaks a constraint."""


@dataclass
class Config:
    channel_id: str = "a"
    webhook_url: str = "http://api:8000/webhooks/a"
    webhook_secret: str = "whsec_a"
    seed: int = 1
    delay_min: float = 0.2
    delay_max: float = 2.0
    dup_prob: float = 0.02
    dup_new_id_prob: float = 0.0
    drop_prob: float = 0.0
    webhook_max_attempts: int = 8
    retry_base: float = 1.0
    bucket_capacity: float = 40.0
    leak_per_sec: float = 2.0
    error_prob: float = 0.0
    apply_then_500_prob: float = 0.0
    adjust_latency: float = 0.0
    log_path: str = "/tmp/channel-sim-a.jsonl"

    @classmethod
    def from_env(cls, environ: Mapping[str, str]) -> Config:
        channel = environ.get("SIM_CHANNEL_ID", "a")
        config = cls(
            channel_id=channel,
            webhook_url=f"http://api:8000/webhooks/{channel}",
            webhook_secret=f"whsec_{channel}",
            log_path=f"/tmp/channel-sim-{channel}.jsonl",
        )
        for field in fields(cls):
            env_name = f"SIM_{field.name.upper()}"
            if env_name in environ:
                current = getattr(config, field.name)
                setattr(config, field.name, _parse_env(env_name, current, environ[env_name]))
        config.validate()
        return config

    def validate(self) -> None:
        if self.bucket_capacity < 1:
            raise ConfigError("bucket_capacity must be at least 1")
        if self.leak_per_sec <= 0:
            raise ConfigError("leak_per_sec must be greater than 0")
        if self.webhook_max_attempts < 1:
            raise ConfigError("webhook_max_attempts must be at least 1")

    def apply_updates(self, updates: Mapping[str, Any]) -> None:
        names = {field.name for field in fields(self)}
        staged: dict[str, Any] = {}
        for name, value in updates.items():
            if name not in names:
                raise ConfigError(f"unknown config key {name!r}")
            staged[name] = _coerce(name, getattr(self, name), value)
        # Validate a copy first so a bad update leaves the live config untouched.
        replace(self, **staged).validate()
        for name, value in staged.items():
            setattr(self, name, value)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _parse_env(env_name: str, current: Any, raw: str) -> Any:
    try:
        if isinstance(current, int):
            return int(raw)
        if isinstance(current, float):
            return float(raw)
        return raw
    except ValueError as exc:
        kind = type(current).__name__
        raise ConfigError(f"{env_name} must be a {kind}, got {raw!r}") from exc


def _coerce(name: str, current: Any, value: Any) -> Any:
    if isinstance(current, str) and isinstance(value, str):
        return value
    if isinstance(current, int) and not isinstance(current, bool):
        if isinstance(value, int) and not isinstance(value, bool):
            return value
        if isinstance(value, float) and value.is_integer():
            return int(value)
    if isinstance(current, float) and isinstance(value, (int, float)) and not isinstance(value, bool):
        return float(value)
    raise ConfigError(f"{name} must be a {type(current).__name__}, got {value!r}")
