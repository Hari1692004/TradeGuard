"""A local stand-in for the exchange: live WebSocket feed and REST history on one port."""

import json
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from http import HTTPStatus
from urllib.parse import parse_qs, urlsplit

from websockets.asyncio.server import ServerConnection, serve
from websockets.http11 import Request, Response


def trade(agg_id: int) -> dict[str, object]:
    return {
        "a": agg_id,
        "p": "49179.93000000",
        "q": "0.00014000",
        "f": agg_id,
        "l": agg_id,
        "T": 1798743734628,
        "m": False,
    }


class FakeExchange:
    """Each item in `sessions` is what one connection sends before the next begins.

    The last connection stays open. Text items are sent as they are.
    """

    def __init__(self, sessions: Sequence[Sequence[int | str]], rest_failures: int = 0) -> None:
        self.url = ""
        self._sessions = list(sessions)
        self._rest_failures = rest_failures

    @asynccontextmanager
    async def serving(self) -> AsyncIterator["FakeExchange"]:
        async with serve(self._feed, "127.0.0.1", 0, process_request=self._rest) as server:
            self.url = f"127.0.0.1:{server.sockets[0].getsockname()[1]}"
            yield self

    async def _feed(self, connection: ServerConnection) -> None:
        for item in self._sessions.pop(0):
            live = item if isinstance(item, str) else json.dumps({"s": "BTCUSDT", **trade(item)})
            await connection.send(live)
        if not self._sessions:
            await connection.wait_closed()

    def _rest(self, connection: ServerConnection, request: Request) -> Response | None:
        url = urlsplit(request.path)
        if url.path != "/api/v3/aggTrades":
            return None
        if self._rest_failures:
            self._rest_failures -= 1
            return connection.respond(HTTPStatus.SERVICE_UNAVAILABLE, "try later")
        query = parse_qs(url.query)
        first, limit = int(query["fromId"][0]), int(query["limit"][0])
        history = [trade(i) for i in range(first, first + limit)]
        return connection.respond(HTTPStatus.OK, json.dumps(history))
