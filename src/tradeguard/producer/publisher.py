"""Sends messages to Kafka and tracks whether each one was confirmed."""

import asyncio
import logging
from collections.abc import Callable, Sequence
from typing import Any

from aiokafka import AIOKafkaProducer

from tradeguard.models import InvalidTrade, Trade

log = logging.getLogger(__name__)

Delivery = asyncio.Future[Any]


def _ignore() -> None: ...


class Publisher:
    """`on_confirmed` runs only after Kafka has confirmed the message."""

    def __init__(self, kafka: AIOKafkaProducer, raw_topic: str, dlq_topic: str) -> None:
        self._kafka = kafka
        self._raw_topic = raw_topic
        self._dlq_topic = dlq_topic
        self.confirmed = 0
        self.rejected = 0
        # Set when Kafka gives up on a message. Capture must not carry on past it.
        self.failed: asyncio.Future[None] = asyncio.get_running_loop().create_future()

    async def publish(self, trade: Trade, on_confirmed: Callable[[], None] = _ignore) -> Delivery:
        def confirmed() -> None:
            self.confirmed += 1
            on_confirmed()

        delivery = await self._kafka.send(self._raw_topic, trade.to_json(), key=trade.key())
        return self._track(delivery, confirmed)

    async def reject(
        self, raw: str | bytes, error: InvalidTrade, on_confirmed: Callable[[], None] = _ignore
    ) -> Delivery:
        """Keep an unusable event, unchanged, with the reason in a header."""
        log.error("rejected event: %s", error)

        def confirmed() -> None:
            self.rejected += 1
            on_confirmed()

        value = raw.encode() if isinstance(raw, str) else raw
        headers = [("reason", error.reason.encode()), ("stage", b"producer")]
        delivery = await self._kafka.send(self._dlq_topic, value, headers=headers)
        return self._track(delivery, confirmed)

    def _track(self, delivery: Delivery, confirmed: Callable[[], None]) -> Delivery:
        def finished(done: Delivery) -> None:
            error = RuntimeError("cancelled") if done.cancelled() else done.exception()
            if error is None:
                confirmed()
            elif not self.failed.done():
                self.failed.set_exception(error)

        delivery.add_done_callback(finished)
        return delivery


async def wait_confirmed(deliveries: Sequence[Delivery]) -> None:
    """Wait for every delivery, raising if one failed.

    Uses asyncio.wait because, unlike gather, it leaves the deliveries alone if the
    caller is cancelled. They can then still finish during shutdown.
    """
    if deliveries:
        await asyncio.wait(deliveries)
    for delivery in deliveries:
        delivery.result()
