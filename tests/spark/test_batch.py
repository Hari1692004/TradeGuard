"""Batches against a real Delta table on local disk."""

from typing import TYPE_CHECKING

import pytest

from tests.spark.conftest import Messages, make_trade
from tradeguard.storage.batches import BatchResult
from tradeguard.streaming import batch
from tradeguard.streaming.ledger import count_problems, open_ledger

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


def run_batch(
    spark: "SparkSession", path: str, messages: "DataFrame", batch_id: int = 0
) -> tuple[int, int, int, int]:
    def discard(rejected: "DataFrame") -> None:
        rejected.collect()

    r: BatchResult = batch.process_batch(
        messages,
        batch_id,
        run_id="run",
        ledger=open_ledger(spark, path),
        send_rejected=discard,
    )
    return r.read, r.inserted, r.duplicate, r.rejected


def problems(spark: "SparkSession", path: str) -> list[tuple[object, ...]]:
    return [tuple(row) for row in count_problems(open_ledger(spark, path).toDF())]


def test_every_message_is_accounted_for(
    spark: "SparkSession", messages: Messages, ledger_dir: str
) -> None:
    trades = [make_trade(i) for i in range(1, 11)]
    first = messages(*trades, trades[0], b"bad")
    assert run_batch(spark, ledger_dir, first) == (12, 10, 1, 1)
    # The same batch again, as after a crash between the merge and the checkpoint.
    assert run_batch(spark, ledger_dir, first) == (12, 0, 11, 1)
    # Part old, part new, and an ID from before everything stored so far.
    mixed = messages(make_trade(10), make_trade(11), make_trade(0))
    assert run_batch(spark, ledger_dir, mixed, batch_id=1) == (3, 2, 1, 0)
    assert problems(spark, ledger_dir) == [("BTCUSDT", 12, 0, 0)]


def test_batch_with_only_bad_messages(
    spark: "SparkSession", messages: Messages, ledger_dir: str
) -> None:
    assert run_batch(spark, ledger_dir, messages(b"bad", b"{}")) == (2, 0, 0, 2)
    assert problems(spark, ledger_dir) == []


def test_batch_across_days_and_symbols(
    spark: "SparkSession", messages: Messages, ledger_dir: str
) -> None:
    next_day = {"trade_time_ms": 1798761600001, "received_at_us": 1798761600002000}
    trades = [
        make_trade(1),
        make_trade(2, **next_day),
        make_trade(900, symbol="ETHUSDT"),
        make_trade(902, symbol="ETHUSDT", **next_day),
    ]
    for expected in [(4, 4, 0, 0), (4, 0, 4, 0)]:
        assert run_batch(spark, ledger_dir, messages(*trades)) == expected
    assert problems(spark, ledger_dir) == [("BTCUSDT", 2, 0, 0), ("ETHUSDT", 2, 0, 1)]


def test_wrong_totals_fail_the_batch(
    spark: "SparkSession",
    messages: Messages,
    ledger_dir: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(batch, "insert_new", lambda *_: (1, 0))
    with pytest.raises(batch.AccountingError):
        run_batch(spark, ledger_dir, messages(make_trade(1), make_trade(2)))
