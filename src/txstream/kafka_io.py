"""Kafka topics and producer."""

from __future__ import annotations

import logging
import time
from collections.abc import Iterable
from datetime import datetime, timezone

from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from txstream.config import Settings
from txstream.generator import Message

log = logging.getLogger(__name__)

DEAD_LETTER_RETENTION_MS = 14 * 24 * 60 * 60 * 1000


def ensure_topics(settings: Settings, timeout: float = 60) -> None:
    """Wait for the broker, then create any missing topic."""
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap, "log_level": 0})
    deadline = time.monotonic() + timeout
    while True:
        try:
            existing = admin.list_topics(timeout=5).topics
            break
        except KafkaException:
            if time.monotonic() > deadline:
                raise
            log.info("Waiting for Kafka at %s", settings.kafka_bootstrap)
            time.sleep(1)
    wanted = [
        NewTopic(settings.topic, num_partitions=3, replication_factor=1),
        NewTopic(
            settings.dead_letter_topic,
            num_partitions=1,
            replication_factor=1,
            config={"retention.ms": str(DEAD_LETTER_RETENTION_MS)},
        ),
    ]
    missing = [topic for topic in wanted if topic.topic not in existing]
    if not missing:
        return
    for name, future in admin.create_topics(missing).items():
        try:
            future.result(timeout=30)
            log.info("Created topic %s", name)
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise


class DeliveryError(RuntimeError):
    """Kafka did not confirm every message."""


def publish(settings: Settings, messages: Iterable[Message], *, paced: bool = False) -> int:
    """Send messages and wait until Kafka has confirmed all of them.

    With ``paced``, each message is sent at its arrival time instead of as fast as possible.
    """
    producer = Producer(
        {
            "bootstrap.servers": settings.kafka_bootstrap,
            # Retries by the client itself then cannot duplicate or reorder messages.
            "enable.idempotence": True,
            "linger.ms": 20,
            "compression.type": "lz4",
        }
    )
    failures: list[str] = []

    def confirm(error, _message) -> None:
        if error is not None:
            failures.append(str(error))

    sent = 0
    for message in messages:
        if paced:
            wait = (message.arrival - datetime.now(timezone.utc)).total_seconds()
            if wait > 0:
                producer.poll(0)
                time.sleep(wait)
        while True:
            try:
                producer.produce(settings.topic, message.value, message.key, on_delivery=confirm)
                break
            except BufferError:
                producer.poll(0.5)
        producer.poll(0)
        sent += 1
    unconfirmed = producer.flush(30)
    if failures or unconfirmed:
        raise DeliveryError(f"{len(failures)} failed, {unconfirmed} unconfirmed: {failures[:3]}")
    return sent
