"""Settings from environment variables, and the business rules shared by all components."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass

CURRENCY = "USD"

# Merchant categories and the amount above which a single payment is suspicious.
AMOUNT_LIMITS = {
    "groceries": 400,
    "fuel": 250,
    "restaurants": 500,
    "electronics": 4000,
    "travel": 6000,
}

# Events may arrive this much later than the newest event seen and still count in windows.
WATERMARK_MINUTES = 10
# An event stamped further ahead of its Kafka timestamp than this is rejected. Otherwise one bad
# clock would push the watermark forward and make every normal event look late.
MAX_FUTURE_MINUTES = 5

VELOCITY_MIN_COUNT = 6
VELOCITY_WINDOW_SECONDS = 60
VELOCITY_SLIDE_SECONDS = 15

COUNTRY_MIN_DISTINCT = 3
COUNTRY_WINDOW_SECONDS = 600
COUNTRY_SLIDE_SECONDS = 120


class ConfigError(ValueError):
    """Raised when a required setting is missing or invalid."""


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap: str
    postgres_host: str
    postgres_port: int
    postgres_db: str
    postgres_user: str
    postgres_password: str
    checkpoint_dir: str
    topic: str = "transactions.raw"
    dead_letter_topic: str = "transactions.dead-letter"
    max_offsets_per_trigger: int = 5000
    trigger_seconds: int = 5
    sink_max_wait_seconds: int = 60

    @property
    def jdbc_url(self) -> str:
        return f"jdbc:postgresql://{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"

    @property
    def postgres_args(self) -> dict[str, str | int]:
        return {
            "host": self.postgres_host,
            "port": self.postgres_port,
            "dbname": self.postgres_db,
            "user": self.postgres_user,
            "password": self.postgres_password,
            "connect_timeout": 5,
        }

    def __repr__(self) -> str:
        """Leave the password out, so that settings are safe to log."""
        return f"Settings(kafka={self.kafka_bootstrap!r}, postgres={self.jdbc_url!r})"


def load_settings(env: Mapping[str, str] | None = None) -> Settings:
    env = os.environ if env is None else env
    password = env.get("POSTGRES_PASSWORD")
    if not password:
        raise ConfigError("POSTGRES_PASSWORD is not set. Run scripts/init_env.sh to create .env.")
    try:
        return Settings(
            kafka_bootstrap=env.get("KAFKA_BOOTSTRAP", "localhost:29092"),
            postgres_host=env.get("POSTGRES_HOST", "localhost"),
            postgres_port=int(env.get("POSTGRES_PORT", "5432")),
            postgres_db=env.get("POSTGRES_DB", "payments"),
            postgres_user=env.get("POSTGRES_USER", "txstream"),
            postgres_password=password,
            checkpoint_dir=env.get("CHECKPOINT_DIR", "data/checkpoints"),
            max_offsets_per_trigger=int(env.get("MAX_OFFSETS_PER_TRIGGER", "5000")),
            trigger_seconds=int(env.get("TRIGGER_SECONDS", "5")),
            sink_max_wait_seconds=int(env.get("SINK_MAX_WAIT_SECONDS", "60")),
        )
    except ValueError as exc:
        raise ConfigError(f"A numeric setting is not a number: {exc}") from exc
