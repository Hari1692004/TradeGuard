"""The whole producer: a fake exchange feed in, messages in the real Kafka out."""

import asyncio
import json
import os
import uuid

import pytest
from aiokafka import AIOKafkaConsumer, ConsumerRecord
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from websockets.asyncio.server import ServerConnection, serve

from tradeguard.config import Settings
from tradeguard.producer.service import run

pytestmark = pytest.mark.integration

BOOTSTRAP = os.environ.get("KAFKA_TEST_BOOTSTRAP", "127.0.0.1:29092")
BAD_EVENT = '{"error": "not a trade"}'


def event(agg_id: int) -> str:
    return json.dumps(
        {
            "s": "BTCUSDT",
            "a": agg_id,
            "p": "49179.93000000",
            "q": "0.00014000",
            "f": agg_id,
            "l": agg_id,
            "T": 1798743734628,
            "m": False,
        }
    )


async def read_all(topic: str, count: int) -> list[ConsumerRecord]:
    async with AIOKafkaConsumer(
        topic, bootstrap_servers=BOOTSTRAP, auto_offset_reset="earliest"
    ) as consumer:
        async with asyncio.timeout(20):
            return [await consumer.getone() for _ in range(count)]


async def test_valid_trades_reach_kafka_and_bad_events_are_kept() -> None:
    suffix = uuid.uuid4().hex
    raw_topic, dlq_topic = f"test.raw.{suffix}", f"test.dlq.{suffix}"
    stop = asyncio.Event()
    connections = 0

    async def exchange(connection: ServerConnection) -> None:
        """Drop the first connection, then finish on the second."""
        nonlocal connections
        connections += 1
        if connections == 1:
            for agg_id in range(1, 51):
                await connection.send(event(agg_id))
            return
        await connection.send(BAD_EVENT)
        for agg_id in range(51, 101):
            await connection.send(event(agg_id))
        await asyncio.sleep(0.5)
        stop.set()
        await connection.wait_closed()

    admin = AIOKafkaAdminClient(bootstrap_servers=BOOTSTRAP)
    await admin.start()
    try:
        await admin.create_topics([NewTopic(raw_topic, 6, 1), NewTopic(dlq_topic, 1, 1)])
        settings = Settings.from_env({"KAFKA_BOOTSTRAP": BOOTSTRAP, "POSTGRES_DSN": "unused"})
        async with serve(exchange, "127.0.0.1", 0) as server, asyncio.timeout(30):
            port = server.sockets[0].getsockname()[1]
            publisher = await run(
                settings,
                stop,
                ws_base_url=f"ws://127.0.0.1:{port}",
                raw_topic=raw_topic,
                dlq_topic=dlq_topic,
            )
        assert (publisher.confirmed, publisher.rejected) == (100, 1)

        trades = await read_all(raw_topic, 100)
        assert sorted(json.loads(t.value)["agg_id"] for t in trades) == list(range(1, 101))
        assert all(t.key == f"BTCUSDT:{json.loads(t.value)['agg_id']}".encode() for t in trades)

        (rejected,) = await read_all(dlq_topic, 1)
        assert rejected.value == BAD_EVENT.encode()
        assert dict(rejected.headers) == {"reason": b"missing_field", "stage": b"producer"}
    finally:
        await admin.delete_topics([raw_topic, dlq_topic])
        await admin.close()
