"""Fast tests that need neither Spark nor services."""

from __future__ import annotations

import json
import uuid
from collections import Counter
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import psycopg
import pytest
import yaml

from txstream import config, expected
from txstream.config import ConfigError, load_settings
from txstream.generator import DEFAULT_START, Message, Scenario, build_scenario
from txstream.sink import retry

ROOT = Path(__file__).parents[2]


def uid(name: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_OID, name))


def message(name: str, second: float, account="A1", country="US", amount="10.00", **changes):
    at = DEFAULT_START + timedelta(seconds=second)
    event = {
        "event_id": uid(name), "event_time": at.isoformat(), "account_id": account,
        "merchant_id": "M1", "category": "fuel", "country": country, "amount": amount,
        "currency": "USD", **changes,
    }  # fmt: skip
    return Message(at, account, json.dumps(event).encode())


def compute(*messages: Message) -> expected.Expected:
    return expected.compute(Scenario(DEFAULT_START, list(messages)))


def test_settings_require_a_password_and_never_print_it():
    with pytest.raises(ConfigError, match="POSTGRES_PASSWORD"):
        load_settings({})
    assert "hunter2" not in repr(load_settings({"POSTGRES_PASSWORD": "hunter2"}))


def test_settings_report_invalid_numbers():
    with pytest.raises(ConfigError, match="not a number"):
        load_settings({"POSTGRES_PASSWORD": "x", "POSTGRES_PORT": "abc"})


def test_scenario_is_repeatable_and_depends_on_the_seed():
    first, second = build_scenario(minutes=3), build_scenario(minutes=3)
    assert first.messages == second.messages
    assert first.messages != build_scenario(minutes=3, seed=1).messages


def test_scenario_arrives_in_order_and_contains_every_defect():
    scenario = build_scenario(minutes=12)
    arrivals = [m.arrival for m in scenario.messages]
    assert arrivals == sorted(arrivals)
    assert Counter(p.rule for p in scenario.planted) == {
        "large_amount": 2, "velocity": 2, "many_countries": 2,
    }  # fmt: skip
    values = Counter(m.value for m in scenario.messages)
    assert max(values.values()) > 1  # duplicates
    assert expected.compute(scenario).rejected == 7 * 2


def test_delays_stay_within_the_watermark():
    """Otherwise the expected window totals would depend on batch timing."""
    for m in build_scenario(minutes=10).messages:
        try:
            at = datetime.fromisoformat(json.loads(m.value)["event_time"].replace("Z", "+00:00"))
        except (ValueError, KeyError):
            continue
        delay = m.arrival - at
        if timedelta(0) <= delay < timedelta(hours=1):
            assert delay < timedelta(minutes=config.WATERMARK_MINUTES)


def test_expected_results_ignore_duplicates():
    result = compute(message("e1", 1), message("e1", 1), message("e2", 2))
    assert result.ledger == {uid("e1"): Decimal("10.00"), uid("e2"): Decimal("10.00")}
    assert result.totals == {(DEFAULT_START, "fuel"): [2, Decimal("20.00")]}


@pytest.mark.parametrize(
    "changes",
    [
        {"amount": "0"}, {"amount": "ten"}, {"currency": "EUR"}, {"category": "x"},
        {"event_time": "2099-01-01T00:00:00Z"}, {"account_id": ""}, {"event_id": "e1"},
    ],
)  # fmt: skip
def test_expected_results_reject_invalid_events(changes):
    result = compute(message("e1", 1, **changes))
    assert (result.rejected, result.ledger) == (1, {})


def test_velocity_needs_the_minimum_count_within_one_minute():
    fast = [message(f"e{i}", i * 5) for i in range(config.VELOCITY_MIN_COUNT)]
    slow = [message(f"e{i}", i * 30) for i in range(config.VELOCITY_MIN_COUNT)]
    assert {a[0] for a in compute(*fast).alerts} == {"velocity"}
    assert compute(*slow).alerts == set()


def test_country_rule_counts_distinct_countries():
    assert compute(*[message(f"e{i}", i * 60, country="US") for i in range(3)]).alerts == set()
    abroad = [message(f"e{i}", i * 60, country=c) for i, c in enumerate(("US", "GB", "IN"))]
    assert {a[0] for a in compute(*abroad).alerts} == {"many_countries"}


def test_hours_late_events_are_stored_but_not_counted_in_windows():
    result = compute(message("e1", -7200))
    assert len(result.ledger) == 1
    assert result.totals == {}


def test_retry_recovers_from_a_short_outage():
    attempts, pauses = [], []

    def flaky():
        attempts.append(1)
        if len(attempts) < 4:
            raise psycopg.OperationalError("connection refused")

    retry(flaky, max_wait=60, sleep=pauses.append)
    assert pauses == [1, 2, 4]


def test_retry_gives_up_after_the_limit():
    def broken():
        raise psycopg.OperationalError("down")

    pauses = []
    with pytest.raises(psycopg.OperationalError):
        retry(broken, max_wait=10, sleep=pauses.append)
    assert sum(pauses) <= 10


def test_retry_does_not_hide_programming_errors():
    def wrong():
        raise psycopg.errors.UndefinedTable("no such table")

    with pytest.raises(psycopg.errors.UndefinedTable):
        retry(wrong, max_wait=60, sleep=lambda _: pytest.fail("must not retry"))


def test_services_are_reachable_from_this_computer_only():
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text())
    ports = [p for s in compose["services"].values() for p in s.get("ports", [])]
    assert ports
    assert all(port.startswith("127.0.0.1:") for port in ports)
    assert all("mem_limit" in s for s in compose["services"].values())


def test_example_environment_has_no_passwords():
    lines = (ROOT / ".env.example").read_text().splitlines()
    assert [x for x in lines if "PASSWORD=" in x and not x.endswith("PASSWORD=")] == []


def test_live_scenario_can_start_now():
    start = datetime.now(timezone.utc)
    assert build_scenario(start=start, minutes=1).messages[0].arrival >= start
