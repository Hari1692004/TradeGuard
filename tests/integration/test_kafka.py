"""Checks the broker from docker-compose.yml, using a temporary topic."""

import os
import uuid

import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic

pytestmark = pytest.mark.integration

BOOTSTRAP = os.environ.get("KAFKA_TEST_BOOTSTRAP", "127.0.0.1:29092")


async def test_message_round_trip() -> None:
    topic = f"test.roundtrip.{uuid.uuid4().hex}"
    key, value = b"BTCUSDT:1", b'{"agg_id": 1}'

    admin = AIOKafkaAdminClient(bootstrap_servers=BOOTSTRAP)
    await admin.start()
    try:
        await admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])

        # The delivery settings the real producer will use.
        async with AIOKafkaProducer(
            bootstrap_servers=BOOTSTRAP, acks="all", enable_idempotence=True
        ) as producer:
            await producer.send_and_wait(topic, value, key=key)

        async with AIOKafkaConsumer(
            topic,
            bootstrap_servers=BOOTSTRAP,
            auto_offset_reset="earliest",
        ) as consumer:
            batches = await consumer.getmany(timeout_ms=15_000)
        messages = [m for batch in batches.values() for m in batch]
        assert [(m.key, m.value) for m in messages] == [(key, value)]
    finally:
        await admin.delete_topics([topic])
        await admin.close()


async def test_project_topics_have_the_documented_layout() -> None:
    expected = {"trades.raw": 6, "trades.dlq": 1, "trades.bench": 6}
    admin = AIOKafkaAdminClient(bootstrap_servers=BOOTSTRAP)
    await admin.start()
    try:
        described = await admin.describe_topics(list(expected))
    finally:
        await admin.close()
    assert {t["topic"]: len(t["partitions"]) for t in described} == expected
