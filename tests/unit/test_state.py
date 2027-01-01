from collections.abc import Mapping, Sequence
from datetime import UTC, datetime

import psycopg
import pytest

from tradeguard.producer import state
from tradeguard.producer.state import StateWriter
from tradeguard.storage.producer_state import GapDetected, GapEvent


async def test_nothing_is_lost_while_postgres_is_down(monkeypatch: pytest.MonkeyPatch) -> None:
    saves: list[tuple[list[GapEvent], dict[str, int]]] = []
    down = True

    def write(_: StateWriter, events: Sequence[GapEvent], positions: Mapping[str, int]) -> None:
        if down:
            raise psycopg.OperationalError("down")
        saves.append((list(events), dict(positions)))

    monkeypatch.setattr(StateWriter, "_write", write)
    writer = StateWriter("unused", ["BTCUSDT"], {"BTCUSDT": 10})
    gap = GapDetected("BTCUSDT", 12, 13, "skipped", datetime.now(UTC))
    writer.record(gap)
    writer.progress["BTCUSDT"].confirm(11)

    await writer._flush()
    assert saves == []
    down = False
    await writer._flush()
    await writer._flush()  # nothing new, so nothing more is written
    assert saves == [([gap], {"BTCUSDT": 11})]


async def test_position_is_saved_once_more_when_stopping(monkeypatch: pytest.MonkeyPatch) -> None:
    saved: list[Mapping[str, int]] = []
    monkeypatch.setattr(state, "SAVE_SECONDS", 60)
    monkeypatch.setattr(StateWriter, "_write", lambda _, events, positions: saved.append(positions))
    writer = StateWriter("unused", ["BTCUSDT"], {"BTCUSDT": 10})
    async with writer.running():
        writer.progress["BTCUSDT"].confirm(11)
    assert saved == [{"BTCUSDT": 11}]
