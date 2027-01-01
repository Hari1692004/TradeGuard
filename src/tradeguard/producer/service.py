"""Runs live capture until it is told to stop or Kafka refuses a message."""

import asyncio
import logging
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

import httpx
from aiokafka import AIOKafkaProducer

from tradeguard.config import Settings
from tradeguard.producer.capture import capture
from tradeguard.producer.feed import WS_BASE_URL
from tradeguard.producer.publisher import Publisher
from tradeguard.producer.rest import REST_BASE_URL, RestApi
from tradeguard.producer.state import StateWriter, read_start_positions
from tradeguard.topics import DLQ_TOPIC, RAW_TOPIC

log = logging.getLogger(__name__)

# How long a message may wait for Kafka. Long enough for the broker to restart.
DELIVERY_TIMEOUT_MS = 120_000
REST_TIMEOUT_SECONDS = 10
REPORT_SECONDS = 30


@dataclass(frozen=True, slots=True)
class Endpoints:
    """Where data comes from and goes to. Tests point these at local servers."""

    ws_base_url: str = WS_BASE_URL
    rest_base_url: str = REST_BASE_URL
    raw_topic: str = RAW_TOPIC
    dlq_topic: str = DLQ_TOPIC


async def run(
    settings: Settings, stop: asyncio.Event, endpoints: Endpoints | None = None
) -> Publisher:
    """Capture every configured symbol. Raises if any message could not be delivered."""
    endpoints = endpoints or Endpoints()
    positions = await asyncio.to_thread(
        read_start_positions, settings.postgres_dsn, settings.symbols
    )
    log.info("starting from saved positions %s", positions)
    state = StateWriter(settings.postgres_dsn, settings.symbols, positions)

    # Closed in reverse: Kafka finishes sending first, then the final position is saved.
    async with (
        httpx.AsyncClient(base_url=endpoints.rest_base_url, timeout=REST_TIMEOUT_SECONDS) as client,
        state.running() as saving,
        AIOKafkaProducer(
            bootstrap_servers=settings.kafka_bootstrap,
            acks="all",
            enable_idempotence=True,
            request_timeout_ms=DELIVERY_TIMEOUT_MS,
        ) as kafka,
    ):
        publisher = Publisher(kafka, endpoints.raw_topic, endpoints.dlq_topic)
        api = RestApi(client)
        tasks = [
            asyncio.create_task(capture(symbol, publisher, api, state, endpoints.ws_base_url))
            for symbol in settings.symbols
        ]
        tasks.append(asyncio.create_task(_report(publisher, state)))
        await _run_until_stopped(tasks, stop, [publisher.failed, saving])

    # Messages sent during shutdown can also fail. Let their callbacks run, then check.
    await asyncio.sleep(0)
    if publisher.failed.done():
        publisher.failed.result()
    log.info("stopped: %s", _summary(publisher, state))
    return publisher


async def _run_until_stopped(
    tasks: Sequence[asyncio.Task[None]],
    stop: asyncio.Event,
    watched: Sequence[asyncio.Future[None]],
) -> None:
    """Wait for `stop`, or raise as soon as a task or watched future fails."""
    stopping = asyncio.create_task(stop.wait())
    waiting: list[asyncio.Future[Any]] = [*watched, *tasks, stopping]
    try:
        done, _ = await asyncio.wait(waiting, return_when=asyncio.FIRST_COMPLETED)
    finally:
        for task in (*tasks, stopping):
            task.cancel()
        await asyncio.gather(*tasks, stopping, return_exceptions=True)
    for finished in waiting:
        if finished in done:
            finished.result()


async def _report(publisher: Publisher, state: StateWriter) -> None:
    while True:
        await asyncio.sleep(REPORT_SECONDS)
        log.info("%s", _summary(publisher, state))


def _summary(publisher: Publisher, state: StateWriter) -> str:
    return (
        f"{publisher.confirmed} confirmed, {publisher.rejected} rejected, "
        f"{state.open_gaps} open gaps"
    )
