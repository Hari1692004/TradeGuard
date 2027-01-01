"""The whole job, with real Kafka, PostgreSQL and Delta."""

import shutil
from pathlib import Path
from typing import TYPE_CHECKING

import psycopg
import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from tests.conftest import BOOTSTRAP
from tests.spark.conftest import make_trade
from tradeguard.config import Settings
from tradeguard.storage.batches import BatchResult
from tradeguard.streaming.job import StreamTopics, start_query
from tradeguard.streaming.ledger import count_problems, ledger_path

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

Topics = tuple[str, str]


async def send(topic: str, values: list[bytes]) -> None:
    async with AIOKafkaProducer(bootstrap_servers=BOOTSTRAP, acks="all") as producer:
        for value in values:
            await producer.send_and_wait(topic, value, key=b"original-key")


def drain(spark: "SparkSession", settings: Settings, topics: Topics, **options: object) -> None:
    query = start_query(spark, settings, StreamTopics(*topics), drain=True, **options)  # type: ignore[arg-type]
    try:
        assert query.awaitTermination(60), "the query did not finish"
    finally:
        query.stop()


def ledger_state(spark: "SparkSession", settings: Settings) -> tuple[object, ...]:
    ledger = spark.read.format("delta").load(ledger_path(settings.data_dir))
    (row,) = count_problems(ledger)
    return tuple(row)


def batch_totals(dsn: str) -> tuple[int, ...]:
    query = "SELECT sum(read), sum(inserted), sum(duplicate), sum(rejected) FROM batches"
    with psycopg.connect(dsn) as conn:
        row = conn.execute(query).fetchone()
    assert row is not None
    return tuple(int(value or 0) for value in row)


@pytest.fixture
def settings(dsn: str, tmp_path: Path) -> Settings:
    return Settings.from_env(
        {"KAFKA_BOOTSTRAP": BOOTSTRAP, "POSTGRES_DSN": dsn, "DATA_DIR": str(tmp_path)}
    )


async def test_replaying_everything_adds_no_rows(
    spark: "SparkSession", settings: Settings, topics: Topics
) -> None:
    await send(topics[0], [make_trade(i).to_json() for i in range(1, 101)] + [b"bad"])
    drain(spark, settings, topics)
    assert ledger_state(spark, settings) == ("BTCUSDT", 100, 0, 0)

    # Without its checkpoint, Spark reads the whole topic again.
    shutil.rmtree(settings.data_dir / "checkpoints")
    drain(spark, settings, topics)
    assert ledger_state(spark, settings) == ("BTCUSDT", 100, 0, 0)
    assert batch_totals(settings.postgres_dsn) == (202, 100, 100, 2)

    async with AIOKafkaConsumer(
        topics[1], bootstrap_servers=BOOTSTRAP, auto_offset_reset="earliest"
    ) as consumer:
        rejected = await consumer.getone()
    assert (rejected.key, rejected.value) == (b"original-key", b"bad")
    assert dict(rejected.headers) == {"reason": b"invalid_json", "stage": b"stream"}


async def test_crash_after_the_merge_loses_and_repeats_nothing(
    spark: "SparkSession", settings: Settings, topics: Topics
) -> None:
    def crash(_: str, result: BatchResult) -> None:
        raise RuntimeError(f"crashed after storing {result.inserted}")

    await send(topics[0], [make_trade(i).to_json() for i in range(1, 51)])
    with pytest.raises(Exception, match="crashed after storing 50"):
        drain(spark, settings, topics, save_result=crash)
    assert ledger_state(spark, settings) == ("BTCUSDT", 50, 0, 0)

    await send(topics[0], [make_trade(i).to_json() for i in range(51, 61)])
    drain(spark, settings, topics)
    assert ledger_state(spark, settings) == ("BTCUSDT", 60, 0, 0)
    # The interrupted batch ran again and found its 50 trades already stored.
    assert batch_totals(settings.postgres_dsn) == (60, 10, 50, 0)
