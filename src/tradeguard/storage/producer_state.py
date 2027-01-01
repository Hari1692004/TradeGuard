"""The producer's saved position and its gap log. Every write is safe to repeat."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Literal

import psycopg

GapReason = Literal["startup", "disconnect", "skipped"]


@dataclass(frozen=True, slots=True)
class GapDetected:
    symbol: str
    from_id: int
    to_id: int
    reason: GapReason
    at: datetime


@dataclass(frozen=True, slots=True)
class GapRepaired:
    symbol: str
    from_id: int
    to_id: int
    at: datetime


GapEvent = GapDetected | GapRepaired


def load_positions(conn: psycopg.Connection, symbols: Sequence[str]) -> dict[str, int]:
    rows = conn.execute(
        "SELECT symbol, last_contiguous_id FROM producer_state WHERE symbol = ANY(%s)",
        (list(symbols),),
    )
    return {symbol: last_id for symbol, last_id in rows}


def save(
    conn: psycopg.Connection, events: Sequence[GapEvent], positions: Mapping[str, int]
) -> None:
    """Write gap events and positions together, or not at all."""
    with conn.transaction():
        for event in events:
            if isinstance(event, GapDetected):
                _insert_gap(conn, event)
            else:
                _mark_repaired(conn, event)
        for symbol, last_id in positions.items():
            _save_position(conn, symbol, last_id)


def close_passed_gaps(conn: psycopg.Connection) -> None:
    """Close gaps behind the saved position, left open by a crash just after their repair."""
    with conn.transaction():
        conn.execute(
            "UPDATE gaps g SET status = 'repaired', repaired_at = s.updated_at"
            " FROM producer_state s WHERE s.symbol = g.symbol"
            " AND g.status = 'open' AND g.to_id <= s.last_contiguous_id"
        )


def _insert_gap(conn: psycopg.Connection, gap: GapDetected) -> None:
    conn.execute(
        "INSERT INTO gaps (symbol, from_id, to_id, reason, detected_at)"
        " VALUES (%s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
        (gap.symbol, gap.from_id, gap.to_id, gap.reason, gap.at),
    )


def _mark_repaired(conn: psycopg.Connection, gap: GapRepaired) -> None:
    # Matching by range also closes smaller gaps left open by an earlier run.
    conn.execute(
        "UPDATE gaps SET status = 'repaired', repaired_at = %s"
        " WHERE symbol = %s AND status = 'open' AND from_id >= %s AND to_id <= %s",
        (gap.at, gap.symbol, gap.from_id, gap.to_id),
    )


def _save_position(conn: psycopg.Connection, symbol: str, last_id: int) -> None:
    # A saved position is never moved back.
    conn.execute(
        "INSERT INTO producer_state (symbol, last_contiguous_id) VALUES (%s, %s)"
        " ON CONFLICT (symbol) DO UPDATE"
        " SET last_contiguous_id = EXCLUDED.last_contiguous_id, updated_at = now()"
        " WHERE producer_state.last_contiguous_id < EXCLUDED.last_contiguous_id",
        (symbol, last_id),
    )
