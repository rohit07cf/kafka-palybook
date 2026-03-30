"""Kafka configuration loaded from environment variables."""

from __future__ import annotations

import os

from dotenv import load_dotenv

load_dotenv()

BOOTSTRAP_SERVERS: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
SCHEMA_REGISTRY_URL: str = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")


def get_producer_config(overrides: dict[str, str] | None = None) -> dict[str, str]:
    """Return a confluent-kafka producer configuration dict."""
    config: dict[str, str] = {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "client.id": os.getenv("KAFKA_CLIENT_ID", "kafka-playbook-producer"),
    }
    if overrides:
        config.update(overrides)
    return config


def get_consumer_config(
    group_id: str,
    overrides: dict[str, str] | None = None,
) -> dict[str, str]:
    """Return a confluent-kafka consumer configuration dict.

    Defaults to manual commit (enable.auto.commit=False) and
    auto.offset.reset=earliest so new consumer groups start from the
    beginning of each partition.
    """
    config: dict[str, str] = {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": group_id,
        "enable.auto.commit": "false",
        "auto.offset.reset": "earliest",
    }
    if overrides:
        config.update(overrides)
    return config
