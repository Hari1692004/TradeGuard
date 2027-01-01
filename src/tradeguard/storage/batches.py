"""One row per Spark batch, saying what happened to every message in it."""

import logging
import time
from dataclasses import dataclass
from datetime import datetime

import psycopg

from tradeguard.storage.postgres import connect

log = logging.getLogger(__name__)

RETRY_DELAYS = (1, 2, 4, 8, 16)


@dataclass(frozen=True, slots=True)
class BatchResult:
    run_id: str
    batch_id: int
    read: int
    inserted: int
    duplicate: int
    rejected: int
    # When the ledger commit finished, for measuring latency.
    committed_at: datetime

    @property
    def balanced(self) -> bool:
        return self.read == self.inserted + self.duplicate + self.rejected


def save_batch(conn: psycopg.Connection, result: BatchResult) -> None:
    conn.execute(
        "INSERT INTO batches"
        " (run_id, batch_id, read, inserted, duplicate, rejected, committed_at)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
        (
            result.run_id,
            result.batch_id,
            result.read,
            result.inserted,
            result.duplicate,
            result.rejected,
            result.committed_at,
        ),
    )


def save_batch_with_retry(dsn: str, result: BatchResult) -> None:
    """Ride out a short PostgreSQL restart. Raises if it stays down."""
    for delay in (*RETRY_DELAYS, None):
        try:
            with connect(dsn) as conn:
                save_batch(conn, result)
            return
        except psycopg.OperationalError as error:
            if delay is None:
                raise
            log.warning("could not save batch %d, retrying: %s", result.batch_id, error)
            time.sleep(delay)
