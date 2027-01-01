from dataclasses import replace
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import psycopg
import pytest

from tradeguard.storage.batches import BatchResult, save_batch
from tradeguard.storage.migrate import migrate
from tradeguard.storage.postgres import connect
from tradeguard.storage.producer_state import (
    GapDetected,
    GapRepaired,
    close_passed_gaps,
    load_positions,
    save,
)

pytestmark = pytest.mark.integration

NOW = datetime(2027, 1, 2, tzinfo=UTC)


def statuses(conn: psycopg.Connection) -> list[tuple[int, str]]:
    return conn.execute("SELECT from_id, status FROM gaps ORDER BY from_id").fetchall()


def test_migrations_run_once(dsn: str) -> None:
    with connect(dsn) as conn:
        assert migrate(conn) == []


def test_position_never_moves_back(dsn: str) -> None:
    with connect(dsn) as conn:
        save(conn, [], {"BTCUSDT": 100})
        save(conn, [], {"BTCUSDT": 90})
        assert load_positions(conn, ["BTCUSDT", "ETHUSDT"]) == {"BTCUSDT": 100}


def test_repeating_a_save_changes_nothing(dsn: str) -> None:
    found = GapDetected("BTCUSDT", 5, 9, "disconnect", NOW)
    fixed = GapRepaired("BTCUSDT", 5, 9, NOW + timedelta(seconds=2))
    with connect(dsn) as conn:
        for _ in range(2):
            save(conn, [found, fixed], {"BTCUSDT": 9})
        row = conn.execute("SELECT status, repaired_at - detected_at FROM gaps").fetchall()
    assert row == [("repaired", timedelta(seconds=2))]


def test_wider_repair_closes_gaps_left_by_an_earlier_run(dsn: str) -> None:
    with connect(dsn) as conn:
        save(conn, [GapDetected("BTCUSDT", i, i + 1, "skipped", NOW) for i in (5, 50)], {})
        save(conn, [GapRepaired("BTCUSDT", 1, 20, NOW)], {})
        assert statuses(conn) == [(5, "repaired"), (50, "open")]


def test_gaps_behind_the_saved_position_are_closed_at_startup(dsn: str) -> None:
    with connect(dsn) as conn:
        events = [GapDetected("BTCUSDT", i, i + 1, "skipped", NOW) for i in (5, 50)]
        save(conn, events, {"BTCUSDT": 20})
        close_passed_gaps(conn)
        assert statuses(conn) == [(5, "repaired"), (50, "open")]


def test_batch_is_recorded_once_and_must_balance(dsn: str) -> None:
    result = BatchResult(str(uuid4()), 1, 10, 7, 2, 1, NOW)
    with connect(dsn) as conn:
        for _ in range(2):
            save_batch(conn, result)
        rows = conn.execute("SELECT read, inserted, duplicate, rejected FROM batches").fetchall()
        assert rows == [(10, 7, 2, 1)]
        with pytest.raises(psycopg.errors.CheckViolation):
            save_batch(conn, replace(result, batch_id=2, read=11))
