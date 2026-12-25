"""Runs the real queries against Kafka and PostgreSQL from docker compose.

Needs: docker compose up -d --wait kafka postgres
Each test uses its own database, topics and checkpoints, so it never touches pipeline data.
"""

from __future__ import annotations

import json
import os
import shutil
import uuid
from collections.abc import Iterator
from dataclasses import replace
from datetime import timedelta
from pathlib import Path

import psycopg
import pytest
from pyspark.errors import StreamingQueryException

from txstream import expected, sink
from txstream.config import Settings, load_settings
from txstream.generator import DEFAULT_START, Message, Scenario, build_scenario
from txstream.kafka_io import ensure_topics, publish
from txstream.streams import get_spark, run

SCHEMA = Path(__file__).parents[2] / "sql" / "schema.sql"

pytestmark = pytest.mark.skipif(
    not os.getenv("POSTGRES_PASSWORD"), reason="services and POSTGRES_PASSWORD are needed"
)


@pytest.fixture(scope="session")
def spark():
    session = get_spark(os.getenv("SPARK_DRIVER_MEMORY", "1g"))
    yield session
    session.stop()


@pytest.fixture
def settings(tmp_path) -> Iterator[Settings]:
    base = load_settings()
    name = f"test_{uuid.uuid4().hex[:8]}"
    with psycopg.connect(**base.postgres_args, autocommit=True) as admin:
        admin.execute(f"CREATE DATABASE {name}")
        settings = replace(
            base,
            postgres_db=name,
            topic=f"{name}.raw",
            dead_letter_topic=f"{name}.dead",
            checkpoint_dir=str(tmp_path / "checkpoints"),
            max_offsets_per_trigger=1500,
            sink_max_wait_seconds=0,
        )
        with psycopg.connect(**settings.postgres_args) as connection:
            connection.execute(SCHEMA.read_text())
        ensure_topics(settings)
        yield settings
        admin.execute(f"DROP DATABASE {name} WITH (FORCE)")


def query(settings: Settings, statement: str) -> list[tuple]:
    with psycopg.connect(**settings.postgres_args) as connection:
        return connection.execute(statement).fetchall()


def assert_matches(settings: Settings, scenario: Scenario) -> None:
    with psycopg.connect(**settings.postgres_args) as connection:
        checks = expected.compare(expected.compute(scenario), scenario, connection)
    assert [c for c in checks if not c.passed] == []


def test_results_match_the_independent_calculation(spark, settings):
    scenario = build_scenario(minutes=30)
    publish(settings, scenario.messages)
    run(spark, settings, once=True)
    assert_matches(settings, scenario)

    # Every rejected message is also in the dead-letter topic, with its reasons.
    dead = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap)
        .option("subscribe", settings.dead_letter_topic)
        .load()
        .selectExpr("cast(value as string)")
        .collect()
    )
    assert len(dead) == expected.compute(scenario).rejected
    reasons = {r for row in dead for r in json.loads(row[0])["reasons"].split(",")}
    assert reasons == {
        "malformed_json", "missing_account_id", "amount_not_positive", "unsupported_currency",
        "unknown_category", "invalid_event_time", "event_time_in_future",
    }  # fmt: skip


def test_crash_between_database_and_checkpoint_changes_nothing(spark, settings, monkeypatch):
    """The worst moment to fail: results are committed, but Spark does not know it yet."""
    scenario = build_scenario(minutes=30, seed=3)
    publish(settings, scenario.messages)
    original = sink.PostgresSink.write

    def commit_then_crash(self, name, batch_id, *args):
        original(self, name, batch_id, *args)
        if batch_id == 1:
            raise RuntimeError("simulated crash")

    with monkeypatch.context() as patch:
        patch.setattr(sink.PostgresSink, "write", commit_then_crash)
        with pytest.raises(StreamingQueryException, match="simulated crash"):
            run(spark, settings, once=True)
    stored = query(settings, "SELECT count(*) FROM transactions")[0][0]
    assert 0 < stored < len(expected.compute(scenario).ledger)

    run(spark, settings, once=True)
    assert_matches(settings, scenario)


def test_window_state_survives_a_restart_and_a_full_replay(spark, settings):
    scenario = build_scenario(minutes=20, seed=5)
    half = len(scenario.messages) // 2
    publish(settings, scenario.messages[:half])
    run(spark, settings, once=True)
    publish(settings, scenario.messages[half:])
    run(spark, settings, once=True)
    assert_matches(settings, scenario)

    # Losing the checkpoints means reading everything again. Results must stay the same.
    shutil.rmtree(settings.checkpoint_dir)
    run(spark, settings, once=True)
    assert_matches(settings, scenario)


def test_late_events_and_bad_clocks(spark, settings):
    def payment(name: str, minute: float, **changes) -> Message:
        at = DEFAULT_START + timedelta(minutes=minute)
        event = {
            "event_id": str(uuid.uuid5(uuid.NAMESPACE_OID, name)), "event_time": at.isoformat(),
            "account_id": "A1", "merchant_id": "M1", "category": "fuel", "country": "US",
            "amount": "10.00", "currency": "USD", **changes,
        }  # fmt: skip
        return Message(at, "A1", json.dumps(event).encode())

    # The 2099 event must not move the watermark, or the next payments would count as late.
    first = [payment("a", 0), payment("future", 0, event_time="2099-01-01T00:00:00Z")]
    publish(settings, first)
    run(spark, settings, once=True)
    publish(settings, [payment("b", 0.5), payment("c", 30)])
    run(spark, settings, once=True)
    publish(settings, [payment("within limit", 25), payment("too late", 0.6)])
    run(spark, settings, once=True)

    assert query(settings, "SELECT count(*) FROM transactions") == [(5,)]
    totals = query(settings, "SELECT window_start, tx_count FROM category_minutes ORDER BY 1")
    assert totals == [
        (DEFAULT_START, 2),
        (DEFAULT_START + timedelta(minutes=25), 1),
        (DEFAULT_START + timedelta(minutes=30), 1),
    ]
    late = query(settings, "SELECT window_start, missing_from_totals FROM late_events")
    assert late == [(DEFAULT_START, 1)]


def test_overlapping_alert_windows_form_one_incident(settings):
    with psycopg.connect(**settings.postgres_args) as connection:
        for minute, payments in ((0, 9), (0.25, 10), (0.5, 8), (30, 6)):
            start = DEFAULT_START + timedelta(minutes=minute)
            connection.execute(
                "INSERT INTO alerts (rule, subject, account_id, window_start, window_end, detail)"
                " VALUES ('velocity', 'A1', 'A1', %s, %s, %s)",
                (start, start + timedelta(minutes=1), f"{payments} payments in one minute"),
            )
    incidents = query(settings, "SELECT windows, detail FROM alert_incidents ORDER BY started_at")
    assert incidents == [(3, "10 payments in one minute"), (1, "6 payments in one minute")]


def test_hostile_messages_are_rejected_instead_of_stopping_the_stream(spark, settings):
    """A message the database cannot store would otherwise fail every restart, forever."""
    good = {
        "event_id": str(uuid.uuid4()), "event_time": DEFAULT_START.isoformat(),
        "account_id": "A1", "merchant_id": "M1", "category": "fuel", "country": "US",
        "amount": "10.00", "currency": "USD",
    }  # fmt: skip
    hostile = {
        "invalid_event_id": {**good, "event_id": "not-a-uuid"},
        "invalid_account_id": {**good, "account_id": "A\x001"},
        "invalid_amount": {**good, "amount": "99999999999999.00"},
        "missing_merchant_id": {**good, "merchant_id": None},
    }
    raw = [json.dumps(event).encode() for event in (good, *hostile.values())]
    raw += [b"", b"null", b"[1, 2]", b"\xff\xfe\x00", b'"text"', json.dumps([good]).encode()[:-1]]
    publish(settings, [Message(DEFAULT_START, "A1", value) for value in raw])
    run(spark, settings, once=True)

    assert query(settings, "SELECT count(*) FROM transactions") == [(1,)]
    assert query(settings, "SELECT count(*) FROM rejected_events") == [(len(raw) - 1,)]
    reasons = {r for (r,) in query(settings, "SELECT reason FROM rejection_reasons")}
    assert set(hostile) <= reasons
