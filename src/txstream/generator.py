"""Synthetic card transactions with planted defects and fraud patterns.

The same arguments always give the same messages, so the correct results can be computed
separately (see ``expected.py``) and compared with what the stream produced.
"""

from __future__ import annotations

import json
import random
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

from txstream.config import AMOUNT_LIMITS, CURRENCY

COUNTRIES = ("US", "GB", "DE", "IN", "CA", "AU", "FR", "BR")
LATE_RATE = 0.03
DUPLICATE_RATE = 0.02
FOREIGN_RATE = 0.02
# Stays under the watermark even when a late event is also duplicated.
MAX_DELAY_SECONDS = 8 * 60
TOO_LATE = timedelta(hours=2)
DEFAULT_START = datetime(2025, 6, 2, 12, 0, tzinfo=timezone.utc)


@dataclass(frozen=True)
class Message:
    arrival: datetime
    key: str
    value: bytes


@dataclass(frozen=True)
class Planted:
    """A fraud pattern the alert rules are expected to find."""

    rule: str
    account_id: str
    at: datetime


@dataclass
class Scenario:
    start: datetime
    messages: list[Message] = field(default_factory=list)
    planted: list[Planted] = field(default_factory=list)


class _Builder:
    def __init__(self, seed: int, start: datetime, accounts: int) -> None:
        self.rng = random.Random(f"{seed}-{start.isoformat()}")
        self.namespace = uuid.uuid5(uuid.NAMESPACE_OID, f"{seed}-{start.isoformat()}")
        self.count = 0
        self.home = {f"A{i:05d}": self.rng.choice(COUNTRIES) for i in range(accounts)}
        self.accounts = list(self.home)
        self.unused = self.rng.sample(self.accounts, accounts)
        self.scenario = Scenario(start)

    def event(self, at: datetime, account: str, **changes) -> dict:
        self.count += 1
        category = self.rng.choice(list(AMOUNT_LIMITS))
        limit = AMOUNT_LIMITS[category]
        country = self.home[account]
        if self.rng.random() < FOREIGN_RATE:
            country = self.rng.choice(COUNTRIES)
        return {
            "event_id": str(uuid.uuid5(self.namespace, str(self.count))),
            "event_time": at.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "account_id": account,
            "merchant_id": f"M{self.rng.randrange(500):04d}",
            "category": category,
            "country": country,
            "amount": f"{self.rng.uniform(0.01, 0.8) * limit:.2f}",
            "currency": CURRENCY,
            **changes,
        }

    def send(self, arrival: datetime, event: dict | bytes, key: str = "") -> None:
        value = event if isinstance(event, bytes) else json.dumps(event).encode()
        if not isinstance(event, bytes):
            key = key or str(event.get("account_id", ""))
        self.scenario.messages.append(Message(arrival, key, value))

    def moment(self, minute: int, spread: float = 60) -> datetime:
        return self.scenario.start + timedelta(minutes=minute, seconds=self.rng.uniform(0, spread))

    def normal_minute(self, minute: int, per_minute: int) -> None:
        for _ in range(per_minute):
            at = self.moment(minute)
            event = self.event(at, self.rng.choice(self.accounts))
            delay = self.rng.uniform(0, 2)
            if self.rng.random() < LATE_RATE:
                delay = self.rng.uniform(60, MAX_DELAY_SECONDS)
            arrival = at + timedelta(seconds=delay)
            self.send(arrival, event)
            if self.rng.random() < DUPLICATE_RATE:
                self.send(arrival + timedelta(seconds=self.rng.uniform(0, 60)), event)

    def plant_fraud(self, minute: int) -> None:
        """One pattern per rule, each on an account not used for another pattern."""
        at, account = self.moment(minute), self.unused.pop()
        large = f"{AMOUNT_LIMITS['electronics'] * self.rng.uniform(1.5, 5):.2f}"
        self.send(at, self.event(at, account, category="electronics", amount=large))
        self.scenario.planted.append(Planted("large_amount", account, at))

        at, account = self.moment(minute), self.unused.pop()
        for i in range(8):  # eight payments in 28 seconds
            moment = at + timedelta(seconds=4 * i)
            self.send(moment, self.event(moment, account))
        self.scenario.planted.append(Planted("velocity", account, at))

        at, account = self.moment(minute), self.unused.pop()
        for i, country in enumerate(self.rng.sample(COUNTRIES, 3)):  # three countries in 5 min
            moment = at + timedelta(seconds=150 * i)
            self.send(moment, self.event(moment, account, country=country))
        self.scenario.planted.append(Planted("many_countries", account, at))

    def plant_defects(self, minute: int) -> None:
        """One message per reason for rejection, and one that is valid but hours late."""
        at, account = self.moment(minute), self.accounts[0]
        missing = self.event(at, account)
        del missing["account_id"]
        for event in (
            b'{"event_id": "truncated',
            missing,
            self.event(at, account, amount="-5.00"),
            self.event(at, account, currency="XXX"),
            self.event(at, account, category="unknown"),
            self.event(at, account, event_time="not a time"),
            self.event(at, account, event_time="2099-01-01T00:00:00.000Z"),
        ):
            self.send(at, event, key=account)
        self.send(at, self.event(self.scenario.start - TOO_LATE, account))


def build_scenario(
    *,
    seed: int = 42,
    start: datetime = DEFAULT_START,
    minutes: int = 30,
    per_minute: int = 200,
    accounts: int = 1000,
) -> Scenario:
    """Create all messages for a period, in the order in which they arrive."""
    if minutes < 1 or per_minute < 1:
        raise ValueError("minutes and per_minute must be at least 1")
    if accounts < 3 * (minutes // 10 + 1):
        raise ValueError("too few accounts for the planted fraud patterns")
    builder = _Builder(seed, start, accounts)
    for minute in range(minutes):
        builder.normal_minute(minute, per_minute)
        if minute % 10 == 0:
            builder.plant_fraud(minute)
            builder.plant_defects(minute)
    builder.scenario.messages.sort(key=lambda m: m.arrival)
    return builder.scenario
