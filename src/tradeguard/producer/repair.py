"""Fetches skipped trades until none are missing."""

import asyncio
import logging
from collections.abc import Awaitable, Callable, Sequence
from typing import Any

from tradeguard.producer.ids import IdRange, missing_ranges
from tradeguard.producer.rest import PAGE_SIZE, RestApi, RestError, fetch_page

log = logging.getLogger(__name__)

FIRST_RETRY_DELAY = 1.0
MAX_RETRY_DELAY = 60.0

PublishRows = Callable[[Sequence[dict[str, Any]]], Awaitable[None]]


async def repair_range(api: RestApi, symbol: str, ids: IdRange, publish: PublishRows) -> None:
    """Return only once every ID in the range has been fetched and published.

    Retries for as long as it takes: a gap must stay open rather than be given up on.
    """
    remaining = [ids]
    delay = FIRST_RETRY_DELAY
    while True:
        still_missing: list[IdRange] = []
        for part in remaining:
            still_missing += await _fill(api, symbol, part, publish)
        if not still_missing:
            return
        if _total(still_missing) < _total(remaining):
            delay = FIRST_RETRY_DELAY
        remaining = still_missing
        log.warning(
            "%s: %d trades still missing from %d, retrying in %.0fs",
            symbol, _total(remaining), remaining[0].first, delay,
        )  # fmt: skip
        await asyncio.sleep(delay)
        delay = min(delay * 2, MAX_RETRY_DELAY)


async def _fill(api: RestApi, symbol: str, ids: IdRange, publish: PublishRows) -> list[IdRange]:
    """Fetch one range page by page. Returns the parts that could not be fetched."""
    missing: list[IdRange] = []
    next_id = ids.first
    while next_id <= ids.last:
        rest = IdRange(next_id, ids.last)
        try:
            page = await fetch_page(api, symbol, rest.first, min(PAGE_SIZE, rest.size))
        except RestError as error:
            log.warning("%s: cannot fetch from %d: %s", symbol, next_id, error)
            return [*missing, rest]
        rows = [row for row in page if rest.first <= row["a"] <= rest.last]
        if not rows:
            return [*missing, rest]
        await publish(rows)
        last_id = rows[-1]["a"]
        missing += missing_ranges(IdRange(next_id, last_id), (row["a"] for row in rows))
        next_id = last_id + 1
    return missing


def _total(ranges: Sequence[IdRange]) -> int:
    return sum(r.size for r in ranges)
