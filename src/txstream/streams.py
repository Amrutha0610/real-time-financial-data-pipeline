"""The four streaming queries.

``ledger``           every valid event once, large-amount alerts, and rejected messages
``category_totals``  one-minute totals per merchant category
``velocity``         many payments by one account within a minute
``countries``        one account paying in several countries within ten minutes

Each query has its own checkpoint, so they progress and recover independently.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F  # noqa: N812
from pyspark.sql.streaming import StreamingQuery

from txstream import config, events
from txstream.config import Settings
from txstream.sink import PostgresSink

log = logging.getLogger(__name__)

SPARK_VERSION = "3.5.10"
JDBC_VERSION = "42.7.15"
PACKAGES = (
    f"org.apache.spark:spark-sql-kafka-0-10_2.12:{SPARK_VERSION}",
    f"org.postgresql:postgresql:{JDBC_VERSION}",
)

MERGE_TRANSACTIONS = """
INSERT INTO transactions (event_id, event_time, account_id, merchant_id, category, country,
                          amount, currency, produced_at)
SELECT event_id::uuid, event_time, account_id, merchant_id, category, country,
       amount, currency, produced_at
FROM staging.transactions
ON CONFLICT (event_id) DO NOTHING
"""
MERGE_LARGE_AMOUNTS = """
INSERT INTO alerts (rule, subject, account_id, window_start, window_end, detail)
SELECT 'large_amount', event_id, account_id, event_time, event_time,
       category || ' payment of ' || amount || ' ' || currency
FROM staging.transactions
WHERE is_large
ON CONFLICT (rule, subject, window_start) DO NOTHING
"""
MERGE_REJECTED = """
INSERT INTO rejected_events (kafka_partition, kafka_offset, produced_at, reasons, payload)
SELECT partition, "offset", produced_at, string_to_array(reasons, ','), payload
FROM staging.rejected_events
ON CONFLICT (kafka_partition, kafka_offset) DO NOTHING
"""
MERGE_CATEGORY_TOTALS = """
INSERT INTO category_minutes (window_start, category, tx_count, total_amount)
SELECT window_start, category, tx_count, total_amount
FROM staging.category_minutes
ON CONFLICT (window_start, category)
DO UPDATE SET tx_count = excluded.tx_count, total_amount = excluded.total_amount,
              updated_at = now()
"""


def merge_window_alerts(staging_table: str, rule: str) -> str:
    """A window that keeps growing updates its alert instead of adding another."""
    return f"""
INSERT INTO alerts (rule, subject, account_id, window_start, window_end, detail)
SELECT '{rule}', account_id, account_id, window_start, window_end, detail
FROM staging.{staging_table}
ON CONFLICT (rule, subject, window_start)
DO UPDATE SET detail = excluded.detail, updated_at = now()
"""


def get_spark(memory: str = "1g") -> SparkSession:
    spark = (
        SparkSession.builder.appName("txstream")
        .master("local[4]")
        .config("spark.driver.memory", memory)
        .config("spark.jars.packages", ",".join(PACKAGES))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        # The defaults keep 100 batches on disk and 2 in memory. Recovery needs only the latest.
        .config("spark.sql.streaming.minBatchesToRetain", "10")
        .config("spark.sql.streaming.maxBatchesToRetainInMemory", "1")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


@dataclass
class Pipeline:
    spark: SparkSession
    settings: Settings
    # Tests use these to limit input and to end after the available data.
    once: bool = False

    def __post_init__(self) -> None:
        self.sink = PostgresSink(self.settings)

    def raw(self) -> DataFrame:
        return (
            self.spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", self.settings.kafka_bootstrap)
            .option("subscribe", self.settings.topic)
            .option("startingOffsets", "earliest")
            # Stop rather than continue silently if Kafka deleted messages we have not read.
            .option("failOnDataLoss", "true")
            .option("maxOffsetsPerTrigger", self.settings.max_offsets_per_trigger)
            .load()
        )

    def start(self) -> list[StreamingQuery]:
        clean = deduplicated(events.accepted(events.validate(self.raw())))
        return [
            self._start("ledger", events.validate(self.raw()), "append", self.write_ledger),
            self._start(
                "category_totals", category_totals(clean), "update", self.write_category_totals
            ),
            self._start(
                "velocity", velocity(clean), "update", self._alert_writer("velocity", "velocity")
            ),
            self._start(
                "countries",
                many_countries(clean),
                "update",
                self._alert_writer("countries", "many_countries"),
            ),
        ]

    def _start(self, name: str, frame: DataFrame, mode: str, write: Callable) -> StreamingQuery:
        writer = (
            frame.writeStream.queryName(name)
            .outputMode(mode)
            .option("checkpointLocation", f"{self.settings.checkpoint_dir}/{name}")
            .foreachBatch(write)
        )
        if self.once:
            return writer.trigger(availableNow=True).start()
        return writer.trigger(processingTime=f"{self.settings.trigger_seconds} seconds").start()

    def write_ledger(self, batch: DataFrame, batch_id: int) -> None:
        batch = batch.persist()
        try:
            rows = batch.count()
            if rows == 0:
                return
            good = events.accepted(batch).dropDuplicates(["event_id"])
            bad = events.rejected(batch)
            if not bad.isEmpty():
                self._publish_dead_letters(bad)
            self.sink.write(
                "ledger",
                batch_id,
                rows,
                {
                    "transactions": good.withColumn("is_large", events.is_large()).drop(
                        "partition", "offset"
                    ),
                    "rejected_events": bad,
                },
                (MERGE_TRANSACTIONS, MERGE_LARGE_AMOUNTS, MERGE_REJECTED),
            )
        finally:
            batch.unpersist()

    def _publish_dead_letters(self, bad: DataFrame) -> None:
        """Copy bad messages to their own topic. A repeated batch can publish them twice.

        The key is the original position, so consumers can recognise a repeat.
        """
        (
            bad.select(
                F.concat_ws("-", "partition", "offset").alias("key"),
                F.to_json(F.struct("reasons", "payload", "produced_at")).alias("value"),
            )
            .write.format("kafka")
            .option("kafka.bootstrap.servers", self.settings.kafka_bootstrap)
            .option("topic", self.settings.dead_letter_topic)
            .save()
        )

    def write_category_totals(self, batch: DataFrame, batch_id: int) -> None:
        self._write_windows(
            "category_totals", batch, batch_id, "category_minutes", MERGE_CATEGORY_TOTALS
        )

    def _alert_writer(self, query: str, rule: str) -> Callable[[DataFrame, int], None]:
        merge = merge_window_alerts(f"{query}_alerts", rule)

        def write(batch: DataFrame, batch_id: int) -> None:
            self._write_windows(query, batch, batch_id, f"{query}_alerts", merge)

        return write

    def _write_windows(
        self, query: str, batch: DataFrame, batch_id: int, staging_table: str, merge: str
    ) -> None:
        batch = batch.persist()
        try:
            rows = batch.count()
            if rows:
                self.sink.write(query, batch_id, rows, {staging_table: batch}, (merge,))
        finally:
            batch.unpersist()


def deduplicated(accepted: DataFrame) -> DataFrame:
    """Drop repeated event ids, remembering ids only as long as the watermark requires."""
    return accepted.withWatermark(
        "event_time", f"{config.WATERMARK_MINUTES} minutes"
    ).dropDuplicatesWithinWatermark(["event_id"])


def category_totals(clean: DataFrame) -> DataFrame:
    return (
        clean.groupBy(F.window("event_time", "1 minute"), "category")
        .agg(F.count("*").alias("tx_count"), F.sum("amount").alias("total_amount"))
        .select(F.col("window.start").alias("window_start"), "category", "tx_count", "total_amount")
    )


def velocity(clean: DataFrame) -> DataFrame:
    """Sliding windows, so that a burst crossing a minute boundary is still seen in one window."""
    window = F.window(
        "event_time",
        f"{config.VELOCITY_WINDOW_SECONDS} seconds",
        f"{config.VELOCITY_SLIDE_SECONDS} seconds",
    )
    counted = clean.groupBy(window, "account_id").agg(F.count("*").alias("n"))
    return _alerts(
        counted.where(F.col("n") >= config.VELOCITY_MIN_COUNT),
        F.format_string("%d payments in one minute", "n"),
    )


def many_countries(clean: DataFrame) -> DataFrame:
    window = F.window(
        "event_time",
        f"{config.COUNTRY_WINDOW_SECONDS} seconds",
        f"{config.COUNTRY_SLIDE_SECONDS} seconds",
    )
    seen = clean.groupBy(window, "account_id").agg(F.collect_set("country").alias("countries"))
    return _alerts(
        seen.where(F.size("countries") >= config.COUNTRY_MIN_DISTINCT),
        F.concat(F.lit("paid in "), F.concat_ws(", ", F.array_sort("countries"))),
    )


def _alerts(frame: DataFrame, detail: F.Column) -> DataFrame:
    return frame.select(
        "account_id",
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        detail.alias("detail"),
    )


def run(spark: SparkSession, settings: Settings, *, once: bool = False) -> None:
    """Run all queries until one fails, or until the available data is done if ``once``.

    If one query fails the others are stopped too, so the process exits and can be restarted.
    """
    queries = Pipeline(spark, settings, once).start()
    log.info("Started %s", ", ".join(q.name for q in queries))
    try:
        if once:
            for query in queries:
                query.awaitTermination()
        else:
            spark.streams.awaitAnyTermination()
    finally:
        for query in queries:
            if query.isActive:
                query.stop()
