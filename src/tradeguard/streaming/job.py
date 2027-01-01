"""The streaming query: trades.raw in, ledger and trades.dlq out."""

import logging
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery

from tradeguard.config import Settings
from tradeguard.storage.batches import BatchResult, save_batch_with_retry
from tradeguard.streaming.batch import process_batch
from tradeguard.streaming.ledger import ledger_path, open_ledger
from tradeguard.topics import DLQ_TOPIC, RAW_TOPIC

log = logging.getLogger(__name__)

POLL_SECONDS = 1
# Shorter than the container's stop_grace_period.
FINISH_BATCH_SECONDS = 20


@dataclass(frozen=True, slots=True)
class StreamTopics:
    raw: str = RAW_TOPIC
    dlq: str = DLQ_TOPIC


def start_query(
    spark: SparkSession,
    settings: Settings,
    topics: StreamTopics | None = None,
    *,
    drain: bool = False,
    save_result: Callable[[str, BatchResult], None] = save_batch_with_retry,
) -> StreamingQuery:
    """Start the query. With `drain`, it stops once it has read everything available.

    Spark records a batch in its checkpoint only after the batch function returns. A crash
    before that runs the batch again, and the merge then finds nothing new to insert.
    """
    topics = topics or StreamTopics()
    ledger = open_ledger(spark, ledger_path(settings.data_dir))
    # A new ID for each start tells apart two attempts at the same batch.
    run_id = str(uuid.uuid4())

    def send_rejected(messages: DataFrame) -> None:
        (
            messages.write.format("kafka")
            .option("kafka.bootstrap.servers", settings.kafka_bootstrap)
            .option("topic", topics.dlq)
            .save()
        )

    def on_batch(messages: DataFrame, batch_id: int) -> None:
        result = process_batch(
            messages, batch_id, run_id=run_id, ledger=ledger, send_rejected=send_rejected
        )
        save_result(settings.postgres_dsn, result)

    messages = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap)
        .option("subscribe", topics.raw)
        # Used on the first start only. After that the checkpoint decides.
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", settings.max_offsets_per_trigger)
        # Stop rather than skip if Kafka deleted messages before they were read.
        .option("failOnDataLoss", "true")
        .load()
    )
    trigger = (
        {"availableNow": True}
        if drain
        else {"processingTime": f"{settings.trigger_seconds} seconds"}
    )
    log.info("starting run %s", run_id)
    return (
        messages.writeStream.queryName("trades")
        .option("checkpointLocation", str(settings.data_dir / "checkpoints" / topics.raw))
        .trigger(**trigger)
        .foreachBatch(on_batch)
        .start()
    )


def wait_until_stopped(query: StreamingQuery, should_stop: Callable[[], bool]) -> None:
    """Return after a requested stop. Raises if the query fails."""
    # Waiting in short steps lets Python handle signals in between.
    while not should_stop():
        if query.awaitTermination(POLL_SECONDS):
            return
    log.info("stopping after the current batch")
    # Interrupting a batch is safe, but floods the log and makes the next start redo it.
    deadline = time.monotonic() + FINISH_BATCH_SECONDS
    while query.status["isTriggerActive"] and time.monotonic() < deadline:
        time.sleep(0.05)
    query.stop()
