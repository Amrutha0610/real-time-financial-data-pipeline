"""Parse and validate raw Kafka messages."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F  # noqa: N812

from txstream import config

FIELDS = {
    "event_id": "string",
    "event_time": "timestamp",
    "account_id": "string",
    "merchant_id": "string",
    "category": "string",
    "country": "string",
    "amount": "decimal(12,2)",
    "currency": "string",
}
UUID_PATTERN = "^[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}$"
NUL = "\x00"  # allowed in JSON, but PostgreSQL cannot store it
CORRUPT = "_corrupt"
SOURCE = ("partition", "offset", "produced_at")


def validate(raw: DataFrame) -> DataFrame:
    """Return typed events with ``reasons``: why a message is unacceptable, or an empty list.

    ``raw`` has the columns of Spark's Kafka source. All fields are read as strings first, so an
    unparseable value can be reported rather than silently becoming NULL.
    """
    schema = ", ".join(f"{name} string" for name in (*FIELDS, CORRUPT))
    parsed = raw.select(
        F.col("value").cast("string").alias("payload"),
        "partition",
        "offset",
        F.col("timestamp").alias("produced_at"),
        F.from_json(
            F.col("value").cast("string"), schema, {"columnNameOfCorruptRecord": CORRUPT}
        ).alias("raw"),
    )
    typed = parsed.select(
        "payload",
        *SOURCE,
        "raw",
        *[
            F.expr(f"try_cast(nullif(trim(raw.{name}), '') AS {kind})").alias(name)
            for name, kind in FIELDS.items()
        ],
    )

    latest = F.col("produced_at") + F.expr(f"INTERVAL {config.MAX_FUTURE_MINUTES} MINUTES")
    checks = []
    for name in FIELDS:
        given = F.coalesce(F.trim(f"raw.{name}"), F.lit("")) != ""
        checks.append(F.when(~given, f"missing_{name}"))
        unusable = F.col(name).isNull() | F.col(name).cast("string").contains(NUL)
        if name == "event_id":
            unusable = unusable | ~F.col(name).rlike(UUID_PATTERN)
        checks.append(F.when(given & unusable, f"invalid_{name}"))
    checks += [
        F.when(F.col("amount") <= 0, "amount_not_positive"),
        F.when(F.col("currency") != config.CURRENCY, "unsupported_currency"),
        F.when(~F.col("category").isin(*config.AMOUNT_LIMITS), "unknown_category"),
        F.when(F.col("event_time") > latest, "event_time_in_future"),
    ]
    corrupt = F.col("raw").isNull() | F.col(f"raw.{CORRUPT}").isNotNull()
    reasons = F.when(corrupt, F.array(F.lit("malformed_json"))).otherwise(
        F.array_compact(F.array(*checks))
    )
    return typed.withColumn("reasons", reasons).drop("raw")


def is_large() -> F.Column:
    """True when a payment is above its category's limit."""
    limit = F.create_map(*[F.lit(v) for pair in config.AMOUNT_LIMITS.items() for v in pair])
    return F.col("amount") > limit[F.col("category")]


def accepted(validated: DataFrame) -> DataFrame:
    return (
        validated.where(F.size("reasons") == 0)
        .drop("reasons", "payload")
        .withColumn("event_id", F.lower("event_id"))
    )


def rejected(validated: DataFrame) -> DataFrame:
    return validated.where(F.size("reasons") > 0).select(
        "partition",
        "offset",
        "produced_at",
        F.regexp_replace("payload", NUL, "\ufffd").alias("payload"),
        F.concat_ws(",", "reasons").alias("reasons"),
    )
