"""The Delta ledger: one row per trade."""

from functools import reduce
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, Row, SparkSession
from pyspark.sql import functions as F

LEDGER_SCHEMA = """
    trade_date date NOT NULL,
    symbol string NOT NULL,
    agg_id bigint NOT NULL,
    price decimal(20,8) NOT NULL,
    quantity decimal(20,8) NOT NULL,
    first_trade_id bigint NOT NULL,
    last_trade_id bigint NOT NULL,
    trade_time timestamp NOT NULL,
    is_buyer_maker boolean NOT NULL,
    source string NOT NULL,
    received_at timestamp NOT NULL,
    run_id string NOT NULL,
    batch_id bigint NOT NULL
"""


def ledger_path(data_dir: Path) -> str:
    return str(data_dir / "ledger" / "trades")


def open_ledger(spark: SparkSession, path: str) -> DeltaTable:
    """Open the ledger, creating it on first use."""
    return (
        DeltaTable.createIfNotExists(spark)
        .location(path)
        .addColumns(spark.createDataFrame([], LEDGER_SCHEMA).schema)
        .partitionedBy("trade_date")
        .execute()
    )


def insert_new(ledger: DeltaTable, trades: DataFrame) -> tuple[int, int]:
    """Insert trades not in the ledger yet. Returns (inserted, already present).

    `trades` must hold each trade once. The two counts come from separate reads, so the
    caller can check one against the other.
    """
    groups = trades.groupBy("trade_date", "symbol").agg(
        F.min("agg_id").alias("low"), F.max("agg_id").alias("high")
    )
    nearby = _nearby(groups.collect())
    same_trade = (
        (F.col("t.trade_date") == F.col("b.trade_date"))
        & (F.col("t.symbol") == F.col("b.symbol"))
        & (F.col("t.agg_id") == F.col("b.agg_id"))
    )
    present = (
        trades.alias("b")
        .join(ledger.toDF().alias("t").where(nearby), same_trade, "left_semi")
        .count()
    )
    result = (
        ledger.alias("t")
        .merge(trades.alias("b"), nearby & same_trade)
        .whenNotMatchedInsertAll()
        .execute()
    )
    return result.collect()[0]["num_inserted_rows"], present


def _nearby(groups: list[Row]) -> Column:
    """Limit a search to the IDs in this batch.

    Delta records the lowest and highest ID in each file. New trades have new IDs, so
    this skips nearly every file and keeps merges fast as the day grows.
    """
    ranges = [
        (F.col("t.trade_date") == F.lit(g["trade_date"]))
        & (F.col("t.symbol") == F.lit(g["symbol"]))
        & F.col("t.agg_id").between(g["low"], g["high"])
        for g in groups
    ]
    return reduce(Column.__or__, ranges, F.lit(False))


def count_problems(ledger: DataFrame) -> list[Row]:
    """Rows, duplicates and missing IDs per symbol. A correct ledger has no problems."""
    unique = F.count_distinct("agg_id")
    problems: list[Row] = (
        ledger.groupBy("symbol")
        .agg(
            F.count("*").alias("rows"),
            (F.count("*") - unique).alias("duplicates"),
            (F.max("agg_id") - F.min("agg_id") + 1 - unique).alias("missing"),
        )
        .orderBy("symbol")
        .collect()
    )
    return problems
