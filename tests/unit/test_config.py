from pathlib import Path

import pytest

from tradeguard.config import ConfigError, Settings

DSN = "postgresql://user:s3cret@localhost/db"


def test_defaults_match_the_documentation() -> None:
    assert Settings.from_env({"POSTGRES_DSN": DSN}) == Settings(
        symbols=("BTCUSDT",),
        kafka_bootstrap="kafka:9092",
        trigger_seconds=5,
        max_offsets_per_trigger=50_000,
        data_dir=Path("/data"),
        postgres_dsn=DSN,
    )


def test_symbols_are_cleaned_and_repeats_dropped() -> None:
    settings = Settings.from_env({"POSTGRES_DSN": DSN, "SYMBOLS": " btcusdt, ETHUSDT,,BTCUSDT"})
    assert settings.symbols == ("BTCUSDT", "ETHUSDT")


@pytest.mark.parametrize("env", [{}, {"POSTGRES_DSN": "  "}])
def test_missing_dsn_is_rejected(env: dict[str, str]) -> None:
    with pytest.raises(ConfigError, match="POSTGRES_DSN"):
        Settings.from_env(env)


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("SYMBOLS", " , "),
        ("TRIGGER_SECONDS", "0"),
        ("TRIGGER_SECONDS", "five"),
        ("MAX_OFFSETS_PER_TRIGGER", "-1"),
    ],
)
def test_invalid_values_name_the_setting(name: str, value: str) -> None:
    with pytest.raises(ConfigError, match=name):
        Settings.from_env({"POSTGRES_DSN": DSN, name: value})


def test_password_is_not_in_repr() -> None:
    assert "s3cret" not in repr(Settings.from_env({"POSTGRES_DSN": DSN}))
