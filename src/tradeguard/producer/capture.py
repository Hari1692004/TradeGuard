"""Captures one symbol: live trades in, skipped trades repaired alongside."""

import asyncio
import json
import logging
import time
from collections.abc import Sequence
from contextlib import aclosing
from datetime import UTC, datetime
from functools import partial
from typing import Any

from tradeguard.models import InvalidTrade, parse_live_event, parse_rest_trade
from tradeguard.producer.feed import live_events
from tradeguard.producer.ids import IdProgress, IdRange
from tradeguard.producer.publisher import Publisher, wait_confirmed
from tradeguard.producer.repair import repair_range
from tradeguard.producer.rest import RestApi
from tradeguard.producer.state import StateWriter
from tradeguard.storage.producer_state import GapDetected, GapReason, GapRepaired

log = logging.getLogger(__name__)


async def capture(
    symbol: str, publisher: Publisher, api: RestApi, state: StateWriter, ws_base_url: str
) -> None:
    """Run until cancelled. Live trades keep flowing while gaps are being repaired."""
    progress = state.progress[symbol]
    last_connection: int | None = None
    async with (
        asyncio.TaskGroup() as repairs,
        aclosing(live_events(symbol, ws_base_url)) as events,
    ):
        async for event in events:
            try:
                trade = parse_live_event(event.raw, event.received_at_us)
            except InvalidTrade as error:
                # Its ID was not noted, so the next trade shows a gap and REST is asked.
                await publisher.reject(event.raw, error)
                continue
            skipped = progress.observe(trade.agg_id)
            if skipped:
                reason = _gap_reason(last_connection, event.connection)
                repairs.create_task(_repair(symbol, skipped, reason, publisher, api, state))
            last_connection = event.connection
            await publisher.publish(trade, partial(progress.confirm, trade.agg_id))


def _gap_reason(last_connection: int | None, connection: int) -> GapReason:
    if last_connection is None:
        return "startup"
    return "skipped" if connection == last_connection else "disconnect"


async def _repair(
    symbol: str,
    ids: IdRange,
    reason: GapReason,
    publisher: Publisher,
    api: RestApi,
    state: StateWriter,
) -> None:
    log.warning("%s: %d trades missing (%s), from %d to %d", symbol, ids.size, reason, *ids)
    state.record(GapDetected(symbol, ids.first, ids.last, reason, datetime.now(UTC)))
    publish = partial(_publish_rows, symbol, publisher, state.progress[symbol])
    await repair_range(api, symbol, ids, publish)
    state.record(GapRepaired(symbol, ids.first, ids.last, datetime.now(UTC)))
    log.info("%s: repaired %d to %d", symbol, *ids)


async def _publish_rows(
    symbol: str, publisher: Publisher, progress: IdProgress, rows: Sequence[dict[str, Any]]
) -> None:
    received_at_us = time.time_ns() // 1000
    deliveries = []
    for row in rows:
        confirm = partial(progress.confirm, row["a"])
        try:
            trade = parse_rest_trade(row, symbol, received_at_us)
        except InvalidTrade as error:
            # REST was the last place to look, so keeping it in the DLQ settles this ID.
            deliveries.append(await publisher.reject(json.dumps(row), error, confirm))
        else:
            deliveries.append(await publisher.publish(trade, confirm))
    await wait_confirmed(deliveries)
