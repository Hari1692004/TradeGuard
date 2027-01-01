"""Past trades from the exchange's public REST API."""

import asyncio
import logging
from dataclasses import dataclass, field
from typing import Any

import httpx

log = logging.getLogger(__name__)

REST_BASE_URL = "https://data-api.binance.vision"
PAGE_SIZE = 1000
DEFAULT_RATE_LIMIT_WAIT = 60.0


class RestError(Exception):
    """A page could not be fetched. Trying again later may work."""


@dataclass(frozen=True, slots=True)
class RestApi:
    client: httpx.AsyncClient
    # One request at a time for all symbols, because rate limits count per IP address.
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)


async def fetch_page(api: RestApi, symbol: str, from_id: int, limit: int) -> list[dict[str, Any]]:
    """Fetch up to `limit` trades, oldest first, starting from `from_id`."""
    params: dict[str, str | int] = {"symbol": symbol, "fromId": from_id, "limit": limit}
    async with api.lock:
        try:
            response = await api.client.get("/api/v3/aggTrades", params=params)
        except httpx.HTTPError as error:
            raise RestError(repr(error)) from error
        if response.status_code in (418, 429):
            # Waiting inside the lock holds back every other repair as well. Asking
            # again too early turns a rate limit (429) into a ban (418).
            wait = _retry_after(response)
            log.warning("rate limited by the exchange, waiting %.0fs", wait)
            await asyncio.sleep(wait)
            raise RestError(f"rate limited: HTTP {response.status_code}")
    return _read_page(response)


def _retry_after(response: httpx.Response) -> float:
    try:
        return max(0.0, float(response.headers["Retry-After"]))
    except (KeyError, ValueError):
        return DEFAULT_RATE_LIMIT_WAIT


def _read_page(response: httpx.Response) -> list[dict[str, Any]]:
    if response.status_code != 200:
        raise RestError(f"HTTP {response.status_code}: {response.text[:200]}")
    try:
        rows = response.json()
    except ValueError:
        raise RestError("the response is not JSON") from None
    if not isinstance(rows, list) or not all(
        isinstance(row, dict) and type(row.get("a")) is int for row in rows
    ):
        raise RestError("the response is not a list of trades")
    return sorted(rows, key=lambda row: row["a"])
