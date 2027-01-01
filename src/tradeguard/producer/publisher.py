"""Sends trades to Kafka and tracks whether each one was confirmed."""

import asyncio
import logging

from aiokafka import AIOKafkaProducer

from tradeguard.models import InvalidTrade, Trade

log = logging.getLogger(__name__)

RAW_TOPIC = "trades.raw"
DLQ_TOPIC = "trades.dlq"


class Publisher:
    def __init__(
        self, kafka: AIOKafkaProducer, raw_topic: str = RAW_TOPIC, dlq_topic: str = DLQ_TOPIC
    ) -> None:
        self._kafka = kafka
        self._raw_topic = raw_topic
        self._dlq_topic = dlq_topic
        self.confirmed = 0
        self.rejected = 0
        # Set when Kafka gives up on a message. Capture must not carry on past it.
        self.failed: asyncio.Future[None] = asyncio.get_running_loop().create_future()

    async def publish(self, trade: Trade) -> None:
        delivery = await self._kafka.send(self._raw_topic, trade.to_json(), key=trade.key())
        delivery.add_done_callback(self._on_trade_delivery)

    async def reject(self, raw: str | bytes, error: InvalidTrade) -> None:
        """Keep an unusable event, unchanged, with the reason in a header."""
        log.error("rejected event: %s", error)
        value = raw.encode() if isinstance(raw, str) else raw
        headers = [("reason", error.reason.encode()), ("stage", b"producer")]
        delivery = await self._kafka.send(self._dlq_topic, value, headers=headers)
        delivery.add_done_callback(self._on_reject_delivery)

    def _on_trade_delivery(self, delivery: "asyncio.Future[object]") -> None:
        if self._succeeded(delivery):
            self.confirmed += 1

    def _on_reject_delivery(self, delivery: "asyncio.Future[object]") -> None:
        if self._succeeded(delivery):
            self.rejected += 1

    def _succeeded(self, delivery: "asyncio.Future[object]") -> bool:
        if delivery.cancelled():
            error: BaseException | None = RuntimeError("delivery was cancelled")
        else:
            error = delivery.exception()
        if error is not None and not self.failed.done():
            self.failed.set_exception(error)
        return error is None
