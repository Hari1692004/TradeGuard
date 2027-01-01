"""Turns Kafka messages into ledger rows. DataFrames in, DataFrames out, no I/O.

The rules mirror models.py. They are applied again because anything can write to a topic.
"""

from functools import reduce

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from tradeguard.models import MAX_FUTURE_MS, SCHEMA_VERSION

# JSON field -> SQL type. Read as text first, so a bad value is caught by name rather
# than making the whole message unreadable.
FIELDS = {
    "schema_version": "int",
    "symbol": "string",
    "agg_id": "bigint",
    "price": "decimal(20,8)",
    "quantity": "decimal(20,8)",
    "first_trade_id": "bigint",
    "last_trade_id": "bigint",
    "trade_time_ms": "bigint",
    "is_buyer_maker": "boolean",
    "source": "string",
    "received_at_us": "bigint",
}
JSON_SCHEMA = ", ".join(f"{name} string" for name in [*FIELDS, "_corrupt"])

# The first moment of year 10000, beyond what a date can hold.
END_OF_TIME_MS = 253_402_300_800_000


def parse_messages(messages: DataFrame) -> DataFrame:
    """Add typed columns and `reason`, which is null for a valid trade.

    Expects Kafka's `key` and `value`, and keeps both for rejected messages.
    """
    options = {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt"}
    parsed = messages.select(
        "key",
        "value",
        F.from_json(F.col("value").cast("string"), JSON_SCHEMA, options).alias("m"),
    )
    typed = [F.col(f"m.{name}").try_cast(kind).alias(name) for name, kind in FIELDS.items()]
    return parsed.select("key", "value", *typed, _reason().alias("reason"))


def _reason() -> Column:
    def typed(name: str) -> Column:
        return F.col(f"m.{name}").try_cast(FIELDS[name])

    text_fields = [n for n in FIELDS if n not in ("price", "quantity")]
    missing = [typed(n).isNull() for n in text_fields]
    missing += [F.col(f"m.{n}").isNull() for n in ("price", "quantity")]
    latest_ms = F.least(
        F.expr("m.received_at_us").try_cast("bigint") / 1000 + MAX_FUTURE_MS,
        F.lit(END_OF_TIME_MS - 1),
    )
    rules = [
        ("invalid_json", F.col("m").isNull() | F.col("m._corrupt").isNotNull()),
        ("missing_field", reduce(Column.__or__, missing)),
        ("unsupported_version", typed("schema_version") != SCHEMA_VERSION),
        ("invalid_price", ~_fits_ledger("price")),
        ("invalid_quantity", ~_fits_ledger("quantity")),
        ("invalid_id_range", typed("first_trade_id") > typed("last_trade_id")),
        ("invalid_time", ~typed("trade_time_ms").between(F.lit(1), latest_ms)),
        (
            "invalid_time",
            ~typed("received_at_us").between(F.lit(1), F.lit(END_OF_TIME_MS * 1000 - 1)),
        ),
    ]
    return F.coalesce(*[F.when(broken, F.lit(reason)) for reason, broken in rules])


def _fits_ledger(name: str) -> Column:
    """Above zero, and stored without rounding. A plain cast would round silently."""
    text = F.col(f"m.{name}")
    stored = text.try_cast(FIELDS[name])
    return F.coalesce((stored > 0) & (stored == text.try_cast("decimal(38,18)")), F.lit(False))


def rejected_messages(parsed: DataFrame) -> DataFrame:
    """Rejected messages ready for Kafka: unchanged, with the reason in a header."""

    def header(name: str, value: Column) -> Column:
        return F.struct(F.lit(name).alias("key"), value.cast("binary").alias("value"))

    headers = F.array(header("reason", F.col("reason")), header("stage", F.lit("stream")))
    return parsed.where("reason IS NOT NULL").select("key", "value", headers.alias("headers"))


def unique_trades(parsed: DataFrame, run_id: str, batch_id: int) -> DataFrame:
    """Valid trades as ledger rows, keeping the first-received copy of each."""
    first_received = Window.partitionBy("symbol", "agg_id").orderBy("received_at_us")
    return (
        parsed.where("reason IS NULL")
        .withColumn("copy", F.row_number().over(first_received))
        .where("copy = 1")
        .withColumn("trade_time", F.timestamp_millis("trade_time_ms"))
        .select(
            F.to_date("trade_time").alias("trade_date"),
            "symbol",
            "agg_id",
            "price",
            "quantity",
            "first_trade_id",
            "last_trade_id",
            "trade_time",
            "is_buyer_maker",
            "source",
            F.timestamp_micros("received_at_us").alias("received_at"),
            F.lit(run_id).alias("run_id"),
            F.lit(batch_id).cast("bigint").alias("batch_id"),
        )
    )
