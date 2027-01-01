"""The live aggTrade feed, reconnecting for as long as it is read."""

import asyncio
import logging
import time
from collections.abc import AsyncGenerator

from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

log = logging.getLogger(__name__)

WS_BASE_URL = "wss://data-stream.binance.vision/ws"
SILENCE_TIMEOUT = 60.0
FIRST_RETRY_DELAY = 0.5
MAX_RETRY_DELAY = 30.0
# Waiting politely for the exchange to close would only lengthen a gap.
CLOSE_TIMEOUT = 1.0


async def live_events(
    symbol: str,
    base_url: str = WS_BASE_URL,
    silence_timeout: float = SILENCE_TIMEOUT,
) -> AsyncGenerator[tuple[str | bytes, int], None]:
    """Yield (raw event, receive time in microseconds).

    Disconnects are normal, since the exchange closes long connections itself. A feed
    that stays connected but goes silent is also reconnected. Trades sent while
    disconnected are not recovered here.
    """
    url = f"{base_url}/{symbol.lower()}@aggTrade"
    delay = FIRST_RETRY_DELAY
    while True:
        try:
            async with connect(url, close_timeout=CLOSE_TIMEOUT) as websocket:
                log.info("%s: connected", symbol)
                while True:
                    async with asyncio.timeout(silence_timeout):
                        raw = await websocket.recv()
                    received_at_us = time.time_ns() // 1000
                    delay = FIRST_RETRY_DELAY
                    yield raw, received_at_us
        except (OSError, TimeoutError, WebSocketException) as error:
            log.warning("%s: feed lost (%r), reconnecting in %.1fs", symbol, error, delay)
        await asyncio.sleep(delay)
        delay = min(delay * 2, MAX_RETRY_DELAY)
