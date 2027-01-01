"""The whole producer: a fake exchange in, real Kafka and PostgreSQL out."""

import asyncio
import json
from collections import Counter

import psycopg
import pytest
from aiokafka import AIOKafkaConsumer, ConsumerRecord

from tests.integration.conftest import BOOTSTRAP
from tests.integration.fake_exchange import FakeExchange
from tradeguard.config import Settings
from tradeguard.producer.publisher import Publisher
from tradeguard.producer.service import Endpoints, run

pytestmark = pytest.mark.integration

Topics = tuple[str, str]


async def read_all(topic: str) -> list[ConsumerRecord]:
    """Everything in a topic up to now."""
    async with AIOKafkaConsumer(
        topic, bootstrap_servers=BOOTSTRAP, auto_offset_reset="earliest"
    ) as consumer:
        ends = await consumer.end_offsets(consumer.assignment())
        async with asyncio.timeout(20):
            return [await consumer.getone() for _ in range(sum(ends.values()))]


def saved_position(dsn: str) -> int | None:
    with psycopg.connect(dsn) as conn:
        row = conn.execute("SELECT last_contiguous_id FROM producer_state").fetchone()
    return row[0] if row else None


def gaps(dsn: str) -> list[tuple[int, int, str, str]]:
    with psycopg.connect(dsn) as conn:
        query = "SELECT from_id, to_id, reason, status FROM gaps ORDER BY from_id"
        return conn.execute(query).fetchall()


async def capture_until(
    last_id: int, exchange: FakeExchange, dsn: str, topics: Topics
) -> Publisher:
    """Run the producer until its saved position reaches `last_id`, then stop it."""
    settings = Settings.from_env({"KAFKA_BOOTSTRAP": BOOTSTRAP, "POSTGRES_DSN": dsn})
    stop = asyncio.Event()
    async with exchange.serving(), asyncio.timeout(30):
        url = exchange.url
        endpoints = Endpoints(f"ws://{url}", f"http://{url}", *topics)
        producer = asyncio.create_task(run(settings, stop, endpoints))
        while (  # noqa: ASYNC110 - the change happens in PostgreSQL
            not producer.done() and await asyncio.to_thread(saved_position, dsn) != last_id
        ):
            await asyncio.sleep(0.1)
        stop.set()
        return await producer


async def test_disconnects_and_restarts_leave_no_missing_trades(dsn: str, topics: Topics) -> None:
    # The feed drops after 50, loses 51-80, skips 91-95 while connected, and REST is
    # unavailable at first.
    exchange = FakeExchange([range(1, 51), [*range(81, 91), *range(96, 101)]], rest_failures=2)
    await capture_until(100, exchange, dsn, topics)
    # The producer is down for 101-120.
    await capture_until(130, FakeExchange([range(121, 131)]), dsn, topics)

    trades = [json.loads(record.value) for record in await read_all(topics[0])]
    assert sorted(t["agg_id"] for t in trades) == list(range(1, 131))
    assert Counter(t["source"] for t in trades) == {"live": 75, "repair": 55}
    assert gaps(dsn) == [
        (51, 80, "disconnect", "repaired"),
        (91, 95, "skipped", "repaired"),
        (101, 120, "startup", "repaired"),
    ]


async def test_bad_event_is_kept_and_its_trade_is_refetched(dsn: str, topics: Topics) -> None:
    bad = '{"s": "BTCUSDT", "a": 2}'
    publisher = await capture_until(3, FakeExchange([[1, bad, 3]]), dsn, topics)
    assert (publisher.confirmed, publisher.rejected) == (3, 1)

    trades = await read_all(topics[0])
    assert sorted(json.loads(t.value)["agg_id"] for t in trades) == [1, 2, 3]
    assert {t.key for t in trades} == {b"BTCUSDT:1", b"BTCUSDT:2", b"BTCUSDT:3"}

    (rejected,) = await read_all(topics[1])
    assert rejected.value == bad.encode()
    assert dict(rejected.headers) == {"reason": b"missing_field", "stage": b"producer"}
