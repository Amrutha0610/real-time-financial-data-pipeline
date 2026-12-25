"""What the pipeline should produce for a scenario, computed in plain Python without Spark.

This is a second, independent implementation of the rules. ``compare`` checks it against the
contents of PostgreSQL.
"""

from __future__ import annotations

import json
import uuid
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation

import psycopg

from txstream import config
from txstream.generator import Planted, Scenario

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
FIELDS = (
    "event_id", "event_time", "account_id", "merchant_id",
    "category", "country", "amount", "currency",
)  # fmt: skip


@dataclass
class Expected:
    ledger: dict[str, Decimal] = field(default_factory=dict)
    rejected: int = 0
    # (minute, category) -> [count, total]
    totals: dict[tuple[datetime, str], list] = field(default_factory=dict)
    # (rule, subject, window start)
    alerts: set[tuple[str, str, datetime]] = field(default_factory=set)
    planted: list[Planted] = field(default_factory=list)


def _parse(value: bytes, now: datetime) -> dict | None:
    """Return a typed event, or None if it must be rejected."""
    try:
        event = json.loads(value)
        if any(not event.get(name) for name in FIELDS):
            return None
        uuid.UUID(event["event_id"])
        event["amount"] = Decimal(event["amount"])
        event["event_time"] = datetime.fromisoformat(event["event_time"].replace("Z", "+00:00"))
    except (ValueError, InvalidOperation):
        return None
    valid = (
        event["amount"] > 0
        and event["currency"] == config.CURRENCY
        and event["category"] in config.AMOUNT_LIMITS
        and event["event_time"] <= now + timedelta(minutes=config.MAX_FUTURE_MINUTES)
    )
    return event if valid else None


def _windows(at: datetime, size: int, slide: int) -> list[datetime]:
    """Start times of every sliding window that contains ``at``."""
    seconds = (at - EPOCH).total_seconds()
    last = int(seconds // slide) * slide
    return [EPOCH + timedelta(seconds=s) for s in range(last, last - size, -slide)]


def compute(scenario: Scenario, now: datetime | None = None) -> Expected:
    now = now or datetime.now(timezone.utc)
    result = Expected(planted=scenario.planted)
    counts: dict[tuple[str, datetime], int] = defaultdict(int)
    countries: dict[tuple[str, datetime], set[str]] = defaultdict(set)

    for message in scenario.messages:
        event = _parse(message.value, now)
        if event is None:
            result.rejected += 1
            continue
        if event["event_id"] in result.ledger:
            continue
        result.ledger[event["event_id"]] = event["amount"]
        at, account = event["event_time"], event["account_id"]
        if event["amount"] > config.AMOUNT_LIMITS[event["category"]]:
            result.alerts.add(("large_amount", event["event_id"], at))
        if at < scenario.start:
            continue  # hours late: stored, but past the watermark for windows
        minute = at.replace(second=0, microsecond=0)
        total = result.totals.setdefault((minute, event["category"]), [0, Decimal(0)])
        total[0] += 1
        total[1] += event["amount"]
        for w in _windows(at, config.VELOCITY_WINDOW_SECONDS, config.VELOCITY_SLIDE_SECONDS):
            counts[account, w] += 1
        for w in _windows(at, config.COUNTRY_WINDOW_SECONDS, config.COUNTRY_SLIDE_SECONDS):
            countries[account, w].add(event["country"])

    result.alerts |= {
        ("velocity", a, w) for (a, w), n in counts.items() if n >= config.VELOCITY_MIN_COUNT
    }
    result.alerts |= {
        ("many_countries", a, w)
        for (a, w), found in countries.items()
        if len(found) >= config.COUNTRY_MIN_DISTINCT
    }
    return result


@dataclass(frozen=True)
class Check:
    name: str
    expected: object
    actual: object
    passed: bool


def compare(expected: Expected, scenario: Scenario, connection: psycopg.Connection) -> list[Check]:
    """Compare PostgreSQL with the expected results. The database must hold only this scenario."""

    def rows(query: str) -> list[tuple]:
        return connection.execute(query).fetchall()

    ledger = {str(k): v for k, v in rows("SELECT event_id, amount FROM transactions")}
    rejected = rows("SELECT count(*) FROM rejected_events")[0][0]
    stored = rows("SELECT window_start, category, tx_count, total_amount FROM category_minutes")
    totals = {(w, c): [n, t] for w, c, n, t in stored if w >= scenario.start}
    alerts = {(r, s, w) for r, s, w in rows("SELECT rule, subject, window_start FROM alerts")}
    found = {
        (rule, account)
        for rule, account in rows("SELECT DISTINCT rule, account_id FROM alert_incidents")
    }
    planted = {(p.rule, p.account_id) for p in expected.planted}
    # Ordinary customers who meet a window rule by chance. Normal amounts stay below the limits.
    false_alarms = {(r, s) for r, s, _ in expected.alerts if r != "large_amount"} - planted

    def check(name: str, want: object, got: object, passed: bool | None = None) -> Check:
        return Check(name, want, got, want == got if passed is None else passed)

    return [
        check("transactions stored once", len(expected.ledger), len(ledger),
              ledger == expected.ledger),
        check("total amount", sum(expected.ledger.values()), sum(ledger.values())),
        check("rejected messages", expected.rejected, rejected),
        check("minute and category totals", len(expected.totals), len(totals),
              totals == expected.totals),
        check("alert windows", len(expected.alerts), len(alerts), alerts == expected.alerts),
        check("planted fraud found", len(planted), len(planted & found)),
        check("false alarms (by chance)", len(false_alarms), len(found - planted),
              found - planted == false_alarms),
    ]  # fmt: skip
