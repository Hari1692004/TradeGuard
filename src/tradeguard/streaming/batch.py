"""Processes one micro-batch. Running the same batch again changes nothing."""

import logging
from collections.abc import Callable
from datetime import UTC, datetime

from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from tradeguard.storage.batches import BatchResult
from tradeguard.streaming.ledger import insert_new
from tradeguard.streaming.transforms import parse_messages, rejected_messages, unique_trades

log = logging.getLogger(__name__)


class AccountingError(RuntimeError):
    """Some messages in a batch were neither stored, recognised as repeats, nor rejected."""


def process_batch(
    messages: DataFrame,
    batch_id: int,
    *,
    run_id: str,
    ledger: DeltaTable,
    send_rejected: Callable[[DataFrame], None],
) -> BatchResult:
    """Store a batch and account for every message in it."""
    # Read once from Kafka. Otherwise each step below would fetch the messages again.
    parsed = parse_messages(messages).persist(StorageLevel.MEMORY_AND_DISK)
    try:
        read, rejected = parsed.agg(F.count("*"), F.count("reason")).collect()[0]
        if rejected:
            send_rejected(rejected_messages(parsed))

        trades = unique_trades(parsed, run_id, batch_id).persist(StorageLevel.MEMORY_AND_DISK)
        try:
            unique = trades.count()
            inserted, present = insert_new(ledger, trades) if unique else (0, 0)
        finally:
            trades.unpersist()
    finally:
        parsed.unpersist()

    result = BatchResult(
        run_id=run_id,
        batch_id=batch_id,
        read=read,
        inserted=inserted,
        duplicate=(read - rejected - unique) + present,
        rejected=rejected,
        committed_at=datetime.now(UTC),
    )
    if not result.balanced:
        raise AccountingError(f"messages unaccounted for: {result}")
    log.info(
        "batch %d: %d read, %d inserted, %d duplicate, %d rejected",
        batch_id, read, inserted, result.duplicate, rejected,
    )  # fmt: skip
    return result
