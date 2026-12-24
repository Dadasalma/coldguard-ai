"""Pytest guards for ColdGuard AI.

Tests marked ``kafka_live`` publish messages to the production Kafka topic
``coldguard.iot.telemetry`` and spawn real Spark streaming jobs. They are
skipped by default so ordinary ``pytest`` runs never touch the broker.

Opt in explicitly with ``pytest --run-kafka-live`` or by setting the
environment variable ``COLDGUARD_KAFKA_LIVE=1``.
"""

from __future__ import annotations

import os

import pytest


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption(
        "--run-kafka-live",
        action="store_true",
        default=False,
        help="Run tests marked 'kafka_live' (they publish to the production Kafka topic).",
    )


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    if config.getoption("--run-kafka-live") or os.getenv("COLDGUARD_KAFKA_LIVE") == "1":
        return
    skip = pytest.mark.skip(
        reason="kafka_live test skipped by default; pass --run-kafka-live or set COLDGUARD_KAFKA_LIVE=1 to opt in"
    )
    for item in items:
        if "kafka_live" in item.keywords:
            item.add_marker(skip)
