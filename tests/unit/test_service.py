import asyncio
from typing import Any

import pytest
from websockets.asyncio.server import ServerConnection, serve

from tradeguard.config import Settings
from tradeguard.producer import service
from tradeguard.producer.service import Endpoints
from tradeguard.producer.state import StateWriter

EVENT = '{"s":"BTCUSDT","a":1,"p":"1.0","q":"1.0","f":1,"l":1,"T":1798743734628,"m":false}'


class BrokenKafka:
    """Accepts messages, then reports that they were never delivered."""

    def __init__(self, **_: Any) -> None: ...

    async def __aenter__(self) -> "BrokenKafka":
        return self

    async def __aexit__(self, *_: object) -> None: ...

    async def send(self, *_: Any, **__: Any) -> "asyncio.Future[None]":
        delivery: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        delivery.set_exception(ConnectionError("broker gone"))
        return delivery


async def test_capture_stops_when_kafka_gives_up(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(service, "AIOKafkaProducer", BrokenKafka)
    monkeypatch.setattr(service, "read_start_positions", lambda *_: {})
    monkeypatch.setattr(StateWriter, "_write", lambda *_: None)

    async def exchange(connection: ServerConnection) -> None:
        await connection.send(EVENT)
        await connection.wait_closed()

    async with serve(exchange, "127.0.0.1", 0) as server:
        url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        with pytest.raises(ConnectionError, match="broker gone"):
            async with asyncio.timeout(5):
                await service.run(
                    Settings.from_env({"POSTGRES_DSN": "unused"}),
                    asyncio.Event(),
                    Endpoints(ws_base_url=url),
                )
