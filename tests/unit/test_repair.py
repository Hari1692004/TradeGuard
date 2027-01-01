"""Repair against a scripted REST API, with no network and no waiting."""

from collections.abc import Callable, Sequence
from typing import Any

import httpx
import pytest

from tradeguard.producer import repair, rest
from tradeguard.producer.ids import IdRange
from tradeguard.producer.rest import RestApi

Reply = Callable[[int, int], httpx.Response]


def rows(from_id: int, limit: int) -> httpx.Response:
    return httpx.Response(200, json=[{"a": i} for i in range(from_id, from_id + limit)])


class Exchange:
    """Answers with each scripted reply once, then behaves normally."""

    def __init__(self, *script: Reply) -> None:
        self.requests: list[tuple[int, int]] = []
        self._script = list(script)

    def __call__(self, request: httpx.Request) -> httpx.Response:
        from_id, limit = (int(request.url.params[k]) for k in ("fromId", "limit"))
        self.requests.append((from_id, limit))
        return (self._script.pop(0) if self._script else rows)(from_id, limit)


@pytest.fixture(autouse=True)
def waits(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """Record waits instead of sleeping."""
    waited: list[float] = []

    async def record(seconds: float) -> None:
        waited.append(seconds)

    monkeypatch.setattr("asyncio.sleep", record)
    return waited


async def run_repair(exchange: Exchange, ids: IdRange) -> list[int]:
    published: list[int] = []

    async def publish(page: Sequence[dict[str, Any]]) -> None:
        published.extend(row["a"] for row in page)

    transport = httpx.MockTransport(exchange)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        await repair.repair_range(RestApi(client), "BTCUSDT", ids, publish)
    return published


async def test_long_gap_is_fetched_in_pages_without_overshooting() -> None:
    exchange = Exchange()
    assert await run_repair(exchange, IdRange(1, 2500)) == list(range(1, 2501))
    assert exchange.requests == [(1, 1000), (1001, 1000), (2001, 500)]


async def test_failure_resumes_where_it_stopped(waits: list[float]) -> None:
    exchange = Exchange(rows, lambda *_: httpx.Response(503))
    assert await run_repair(exchange, IdRange(1, 1500)) == list(range(1, 1501))
    assert exchange.requests == [(1, 1000), (1001, 500), (1001, 500)]
    assert waits == [repair.FIRST_RETRY_DELAY]


async def test_only_trades_absent_from_a_page_are_asked_for_again() -> None:
    def with_holes(from_id: int, limit: int) -> httpx.Response:
        return httpx.Response(200, json=[{"a": i} for i in (1, 2, 5, 6)])

    exchange = Exchange(with_holes)
    assert sorted(await run_repair(exchange, IdRange(1, 8))) == list(range(1, 9))
    assert exchange.requests == [(1, 8), (7, 2), (3, 2)]


async def test_rate_limit_waits_as_long_as_the_exchange_asks(waits: list[float]) -> None:
    exchange = Exchange(lambda *_: httpx.Response(429, headers={"Retry-After": "7"}))
    await run_repair(exchange, IdRange(1, 1))
    assert waits[0] == 7


async def test_ban_without_a_header_uses_the_default_wait(waits: list[float]) -> None:
    await run_repair(Exchange(lambda *_: httpx.Response(418)), IdRange(1, 1))
    assert waits[0] == rest.DEFAULT_RATE_LIMIT_WAIT


@pytest.mark.parametrize("body", ["<html>", "{}", '[{"a": "1"}]', "[1]", "[]"])
async def test_unusable_answers_are_retried(body: str) -> None:
    exchange = Exchange(lambda *_: httpx.Response(200, text=body))
    assert await run_repair(exchange, IdRange(1, 2)) == [1, 2]


async def test_waits_grow_up_to_a_limit(waits: list[float]) -> None:
    exchange = Exchange(*[lambda *_: httpx.Response(500)] * 8)
    await run_repair(exchange, IdRange(1, 1))
    assert waits == [1, 2, 4, 8, 16, 32, 60, 60]
