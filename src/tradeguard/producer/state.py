"""Saves capture progress to PostgreSQL in the background.

Capture never waits for PostgreSQL. While it is down, gap events queue up here and the
saved position goes stale, which only means some trades are sent again after a restart.
"""

import asyncio
import logging
from collections.abc import AsyncGenerator, Mapping, Sequence
from contextlib import asynccontextmanager, suppress

import psycopg

from tradeguard.producer.ids import IdProgress
from tradeguard.storage.postgres import connect
from tradeguard.storage.producer_state import (
    GapDetected,
    GapEvent,
    close_passed_gaps,
    load_positions,
    save,
)

log = logging.getLogger(__name__)

SAVE_SECONDS = 1.0


def read_start_positions(dsn: str, symbols: Sequence[str]) -> dict[str, int]:
    with connect(dsn) as conn:
        close_passed_gaps(conn)
        return load_positions(conn, symbols)


class StateWriter:
    def __init__(self, dsn: str, symbols: Sequence[str], positions: Mapping[str, int]) -> None:
        self.progress = {symbol: IdProgress(positions.get(symbol)) for symbol in symbols}
        self.open_gaps = 0
        self._dsn = dsn
        self._saved = dict(positions)
        self._events: list[GapEvent] = []
        self._conn: psycopg.Connection | None = None

    def record(self, event: GapEvent) -> None:
        self.open_gaps += 1 if isinstance(event, GapDetected) else -1
        self._events.append(event)

    @asynccontextmanager
    async def running(self) -> AsyncGenerator[asyncio.Task[None], None]:
        """Save regularly, and once more on the way out."""
        stop = asyncio.Event()
        task = asyncio.create_task(self._run(stop))
        try:
            yield task
        finally:
            stop.set()
            await task

    async def _run(self, stop: asyncio.Event) -> None:
        try:
            while not stop.is_set():
                with suppress(TimeoutError):
                    await asyncio.wait_for(stop.wait(), SAVE_SECONDS)
                await self._flush()
            # Stop can arrive during a save, which then misses the latest progress.
            await self._flush()
        finally:
            self._disconnect()

    async def _flush(self) -> None:
        events = list(self._events)
        positions = {
            symbol: progress.last_contiguous_id
            for symbol, progress in self.progress.items()
            if progress.last_contiguous_id is not None
            and progress.last_contiguous_id != self._saved.get(symbol)
        }
        if not events and not positions:
            return
        try:
            await asyncio.to_thread(self._write, events, positions)
        except (psycopg.OperationalError, psycopg.InterfaceError) as error:
            log.warning("could not save progress, will retry: %s", error)
            self._disconnect()
            return
        # More events may have arrived while writing, so drop only what was written.
        del self._events[: len(events)]
        self._saved.update(positions)

    def _write(self, events: Sequence[GapEvent], positions: Mapping[str, int]) -> None:
        if self._conn is None:
            self._conn = connect(self._dsn)
        save(self._conn, events, positions)

    def _disconnect(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None
