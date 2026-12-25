"""Command line: ``txstream generate | live | run | verify``."""

from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import datetime, timedelta, timezone

import psycopg

from txstream import expected
from txstream.config import ConfigError, load_settings
from txstream.generator import DEFAULT_START, build_scenario

log = logging.getLogger("txstream")


def build_parser() -> argparse.ArgumentParser:
    scenario = argparse.ArgumentParser(add_help=False)
    scenario.add_argument("--seed", type=int, default=42)
    scenario.add_argument("--minutes", type=int, default=30, help="simulated minutes of traffic")
    scenario.add_argument("--per-minute", type=int, default=200, help="normal payments per minute")

    parser = argparse.ArgumentParser(prog="txstream", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser(
        "generate", parents=[scenario], help="send a fixed, repeatable scenario at full speed"
    )
    commands.add_parser(
        "live", parents=[scenario], help="send new events in real time, stamped with today's date"
    )
    run = commands.add_parser("run", help="run the streaming queries")
    run.add_argument("--once", action="store_true", help="stop after the data available now")
    commands.add_parser(
        "verify",
        parents=[scenario],
        help="compare PostgreSQL with results computed without Spark for the same scenario",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)-7s %(name)s: %(message)s"
    )
    logging.getLogger("py4j").setLevel(logging.WARNING)
    try:
        settings = load_settings()
    except ConfigError as exc:
        print(f"Configuration error: {exc}", file=sys.stderr)
        return 2
    try:
        return {"generate": _generate, "live": _live, "run": _run, "verify": _verify}[args.command](
            args, settings
        )
    except KeyboardInterrupt:
        return 130
    except Exception:
        log.exception("%s failed", args.command)
        return 1


def _generate(args, settings) -> int:
    from txstream.kafka_io import ensure_topics, publish

    scenario = build_scenario(seed=args.seed, minutes=args.minutes, per_minute=args.per_minute)
    ensure_topics(settings)
    sent = publish(settings, scenario.messages)
    print(f"Sent {sent} messages covering {args.minutes} minutes from {DEFAULT_START:%F %H:%M} UTC")
    print(f"Planted fraud patterns: {len(scenario.planted)}")
    return 0


def _live(args, settings) -> int:
    from txstream.kafka_io import ensure_topics, publish

    ensure_topics(settings)
    # Start a little in the past, so that sending begins at once.
    start = datetime.now(timezone.utc) - timedelta(seconds=5)
    scenario = build_scenario(
        seed=args.seed, start=start, minutes=args.minutes, per_minute=args.per_minute
    )
    end = start + timedelta(minutes=args.minutes)
    messages = [m for m in scenario.messages if m.arrival <= end]
    print(f"Sending about {args.per_minute} payments a minute for {args.minutes} minutes")
    print(f"Sent {publish(settings, messages, paced=True)} messages")
    return 0


def _run(args, settings) -> int:
    from txstream.kafka_io import ensure_topics
    from txstream.streams import get_spark, run

    ensure_topics(settings)
    spark = get_spark(os.getenv("SPARK_DRIVER_MEMORY", "1g"))
    try:
        run(spark, settings, once=args.once)
    finally:
        spark.stop()
    return 0


def _verify(args, settings) -> int:
    scenario = build_scenario(seed=args.seed, minutes=args.minutes, per_minute=args.per_minute)
    with psycopg.connect(**settings.postgres_args) as connection:
        checks = expected.compare(expected.compute(scenario), scenario, connection)
    print(f"{'check':<28} {'expected':>14} {'actual':>14}  result")
    for check in checks:
        result = "ok" if check.passed else "MISMATCH"
        print(f"{check.name:<28} {check.expected!s:>14} {check.actual!s:>14}  {result}")
    return 0 if all(check.passed for check in checks) else 1


if __name__ == "__main__":
    sys.exit(main())
