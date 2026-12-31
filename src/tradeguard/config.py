"""Settings read from environment variables."""

import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path


class ConfigError(ValueError):
    """A setting is missing or invalid."""


@dataclass(frozen=True)
class Settings:
    symbols: tuple[str, ...]
    kafka_bootstrap: str
    trigger_seconds: int
    max_offsets_per_trigger: int
    data_dir: Path
    # Holds a password, so it is left out of repr() and therefore out of logs.
    postgres_dsn: str = field(repr=False)

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "Settings":
        env = os.environ if env is None else env
        return cls(
            symbols=_symbols(env.get("SYMBOLS", "BTCUSDT")),
            kafka_bootstrap=env.get("KAFKA_BOOTSTRAP", "kafka:9092"),
            trigger_seconds=_positive_int(env, "TRIGGER_SECONDS", 5),
            max_offsets_per_trigger=_positive_int(env, "MAX_OFFSETS_PER_TRIGGER", 50_000),
            data_dir=Path(env.get("DATA_DIR", "/data")),
            postgres_dsn=_required(env, "POSTGRES_DSN"),
        )


def _symbols(raw: str) -> tuple[str, ...]:
    # dict.fromkeys drops repeats but keeps order.
    symbols = tuple(dict.fromkeys(s.strip().upper() for s in raw.split(",") if s.strip()))
    if not symbols:
        raise ConfigError("SYMBOLS must name at least one symbol")
    return symbols


def _positive_int(env: Mapping[str, str], name: str, default: int) -> int:
    raw = env.get(name, str(default))
    try:
        value = int(raw)
    except ValueError:
        raise ConfigError(f"{name} must be a whole number, got {raw!r}") from None
    if value <= 0:
        raise ConfigError(f"{name} must be greater than zero, got {value}")
    return value


def _required(env: Mapping[str, str], name: str) -> str:
    value = env.get(name, "").strip()
    if not value:
        raise ConfigError(f"{name} is not set. Copy .env.example to .env and fill it in")
    return value
