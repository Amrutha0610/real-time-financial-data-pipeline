"""Idempotent PostgreSQL writes for micro-batches.

Spark may run a batch again after a failure. Each batch is first copied to a staging table and
then merged in one transaction with keys that make a repeat harmless. Together with checkpointed
Kafka offsets this gives exactly-once results in the database.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Sequence

import psycopg
from py4j.protocol import Py4JJavaError
from pyspark.sql import DataFrame

from txstream.config import Settings

log = logging.getLogger(__name__)

RETRYABLE = (psycopg.OperationalError, Py4JJavaError)

RECORD_BATCH = """
INSERT INTO stream_batches (query_name, batch_id, batch_rows, committed_at)
VALUES (%s, %s, %s, now())
ON CONFLICT (query_name, batch_id)
DO UPDATE SET batch_rows = excluded.batch_rows, committed_at = excluded.committed_at
"""


def retry(action: Callable[[], None], max_wait: float, sleep: Callable = time.sleep) -> None:
    """Run ``action``, retrying connection problems with growing pauses for up to ``max_wait``.

    A short database outage is absorbed here. A longer one fails the query; the container then
    restarts and continues from the checkpoint.
    """
    pause, waited = 1.0, 0.0
    while True:
        try:
            action()
            return
        except RETRYABLE as exc:
            if waited + pause > max_wait:
                raise
            reason = str(exc).strip().splitlines()[0][:200]
            log.warning("PostgreSQL write failed, retrying in %.0fs: %s", pause, reason)
            sleep(pause)
            waited += pause
            pause = min(pause * 2, 15)


class PostgresSink:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings

    def write(
        self,
        query: str,
        batch_id: int,
        batch_rows: int,
        staged: dict[str, DataFrame],
        merges: Sequence[str],
    ) -> None:
        """Stage each frame, then run ``merges`` and record the batch in one transaction."""

        def attempt() -> None:
            for table, frame in staged.items():
                self._stage(frame, table)
            with psycopg.connect(**self.settings.postgres_args) as connection:
                for statement in merges:
                    connection.execute(statement)
                connection.execute(RECORD_BATCH, (query, batch_id, batch_rows))

        retry(attempt, self.settings.sink_max_wait_seconds)

    def _stage(self, frame: DataFrame, table: str) -> None:
        """Replace the contents of a staging table. Each table is used by one query only."""
        (
            frame.write.format("jdbc")
            .mode("overwrite")
            .option("truncate", "true")
            .option("url", self.settings.jdbc_url)
            .option("dbtable", f"staging.{table}")
            .option("user", self.settings.postgres_user)
            .option("password", self.settings.postgres_password)
            .option("driver", "org.postgresql.Driver")
            .option("numPartitions", 2)
            .save()
        )
