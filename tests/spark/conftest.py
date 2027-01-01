"""These tests need Java and Spark, so they run in the stream image. See README.md."""

from collections.abc import Callable, Iterator
from importlib.util import find_spec
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from tradeguard.models import Trade

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

# Skips this folder on machines without Spark.
collect_ignore_glob = [] if find_spec("pyspark") else ["test_*.py"]

Messages = Callable[..., "DataFrame"]


def make_trade(agg_id: int, **changes: object) -> Trade:
    values: dict[str, object] = {
        "symbol": "BTCUSDT",
        "agg_id": agg_id,
        "price": "49179.93000000",
        "quantity": "0.00014000",
        "first_trade_id": agg_id,
        "last_trade_id": agg_id,
        "trade_time_ms": 1798743734628,
        "is_buyer_maker": False,
        "source": "live",
        "received_at_us": 1798743734700123,
    }
    return Trade(**(values | changes))  # type: ignore[arg-type]


@pytest.fixture(scope="session")
def spark() -> Iterator["SparkSession"]:
    from tradeguard.streaming.session import build_session

    session = build_session("tradeguard-test", cores=2, driver_memory="1g")
    yield session
    session.stop()


@pytest.fixture
def messages(spark: "SparkSession") -> Messages:
    """Build a DataFrame shaped like Kafka's from trades or raw values."""

    def build(*items: Trade | bytes | None) -> "DataFrame":
        rows = [(i.key(), i.to_json()) if isinstance(i, Trade) else (b"k", i) for i in items]
        return spark.createDataFrame(rows, "key binary, value binary")

    return build


@pytest.fixture
def ledger_dir(tmp_path: Path) -> str:
    return str(tmp_path / "ledger")
