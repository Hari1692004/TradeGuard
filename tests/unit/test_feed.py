"""The feed against a local WebSocket server."""

from contextlib import aclosing

import pytest
from websockets.asyncio.server import ServerConnection, serve

from tradeguard.producer import feed


@pytest.fixture(autouse=True)
def fast_retries(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(feed, "FIRST_RETRY_DELAY", 0.01)


async def read(count: int, port: int, silence_timeout: float = 5) -> list[str | bytes]:
    received: list[str | bytes] = []
    url = f"ws://127.0.0.1:{port}"
    async with aclosing(feed.live_events("BTCUSDT", url, silence_timeout)) as events:
        async for event in events:
            received.append(event.raw)
            if len(received) == count:
                break
    return received


async def test_reconnects_after_the_server_closes() -> None:
    paths: list[str] = []

    async def handler(connection: ServerConnection) -> None:
        assert connection.request is not None
        paths.append(connection.request.path)
        await connection.send(f"event {len(paths)}")

    async with serve(handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        assert await read(3, port) == ["event 1", "event 2", "event 3"]
    assert paths == ["/btcusdt@aggTrade"] * 3


async def test_reconnects_when_the_feed_goes_silent() -> None:
    connections = 0

    async def handler(connection: ServerConnection) -> None:
        nonlocal connections
        connections += 1
        await connection.send(f"event {connections}")
        await connection.wait_closed()

    async with serve(handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        assert await read(2, port, silence_timeout=0.1) == ["event 1", "event 2"]
