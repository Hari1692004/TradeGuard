"""Runs live capture until it is told to stop or Kafka refuses a message."""

import asyncio
import logging
from contextlib import aclosing
from typing import Any

from aiokafka import AIOKafkaProducer

from tradeguard.config import Settings
from tradeguard.models import InvalidTrade, parse_live_event
from tradeguard.producer.feed import WS_BASE_URL, live_events
from tradeguard.producer.publisher import DLQ_TOPIC, RAW_TOPIC, Publisher

log = logging.getLogger(__name__)

# How long a message may wait for Kafka. Long enough for the broker to restart.
DELIVERY_TIMEOUT_MS = 120_000
REPORT_SECONDS = 30


async def run(
    settings: Settings,
    stop: asyncio.Event,
    *,
    ws_base_url: str = WS_BASE_URL,
    raw_topic: str = RAW_TOPIC,
    dlq_topic: str = DLQ_TOPIC,
) -> Publisher:
    """Capture every configured symbol. Raises if any message could not be delivered."""
    async with AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap,
        acks="all",
        enable_idempotence=True,
        request_timeout_ms=DELIVERY_TIMEOUT_MS,
    ) as kafka:
        publisher = Publisher(kafka, raw_topic, dlq_topic)
        tasks: list[asyncio.Task[None]] = [
            asyncio.create_task(_capture(symbol, publisher, ws_base_url))
            for symbol in settings.symbols
        ]
        tasks.append(asyncio.create_task(_report(publisher)))
        stopping = asyncio.create_task(stop.wait())
        try:
            waiting: list[asyncio.Future[Any]] = [*tasks, stopping, publisher.failed]
            done, _ = await asyncio.wait(waiting, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in (*tasks, stopping):
                task.cancel()
            await asyncio.gather(*tasks, stopping, return_exceptions=True)
        for finished in done:
            finished.result()

    # Leaving the block above waits for messages still in flight, which can also fail.
    if publisher.failed.done():
        publisher.failed.result()
    log.info("stopped: %d confirmed, %d rejected", publisher.confirmed, publisher.rejected)
    return publisher


async def _capture(symbol: str, publisher: Publisher, ws_base_url: str) -> None:
    async with aclosing(live_events(symbol, ws_base_url)) as events:
        async for raw, received_at_us in events:
            try:
                trade = parse_live_event(raw, received_at_us)
            except InvalidTrade as error:
                await publisher.reject(raw, error)
            else:
                await publisher.publish(trade)


async def _report(publisher: Publisher) -> None:
    while True:
        await asyncio.sleep(REPORT_SECONDS)
        log.info("%d confirmed, %d rejected", publisher.confirmed, publisher.rejected)
