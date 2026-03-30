"""Producer that creates the app-metrics topic and rapidly emits 30 metric events.

Metric types: cpu_usage, memory_usage, request_latency, error_count.
Each event is keyed by service_name so all metrics for a given service
land on the same partition.
"""

from __future__ import annotations

import random
import sys
import time
from pathlib import Path

# ---------------------------------------------------------------------------
# Path setup so we can import the common package from the repo root.
# ---------------------------------------------------------------------------
REPO_ROOT = str(Path(__file__).resolve().parents[2])
sys.path.insert(0, REPO_ROOT)

from common.kafka_admin import create_topic, topic_exists
from common.logging_utils import log_info
from common.schemas import BaseEvent
from common.base_producer import BaseProducer

# ---------------------------------------------------------------------------
# Topic definition
# ---------------------------------------------------------------------------
TOPIC = "app-metrics"
NUM_PARTITIONS = 4

# ---------------------------------------------------------------------------
# Metric generation helpers
# ---------------------------------------------------------------------------

SERVICE_NAMES = [
    "auth-service",
    "payment-service",
    "order-service",
    "inventory-service",
    "notification-service",
]

METRIC_DEFINITIONS: dict[str, tuple[float, float, str]] = {
    # metric_name: (min_value, max_value, unit)
    "cpu_usage": (5.0, 95.0, "percent"),
    "memory_usage": (128.0, 4096.0, "MB"),
    "request_latency": (1.0, 500.0, "ms"),
    "error_count": (0.0, 50.0, "count"),
}


def ensure_topic() -> None:
    """Create the app-metrics topic if it does not exist."""
    if not topic_exists(TOPIC):
        create_topic(TOPIC, num_partitions=NUM_PARTITIONS)
    else:
        log_info(f"Topic '{TOPIC}' already exists, skipping creation.")


def build_metric_events(count: int = 30) -> list[tuple[str, BaseEvent]]:
    """Build *count* metric events with random services and metric types.

    Returns a list of (service_name, event) tuples so the caller can use
    service_name as the message key.
    """
    metric_names = list(METRIC_DEFINITIONS.keys())
    events: list[tuple[str, BaseEvent]] = []

    for _ in range(count):
        service = random.choice(SERVICE_NAMES)
        metric = random.choice(metric_names)
        min_val, max_val, unit = METRIC_DEFINITIONS[metric]

        # error_count should be an integer
        if metric == "error_count":
            value = random.randint(int(min_val), int(max_val))
        else:
            value = round(random.uniform(min_val, max_val), 2)

        event = BaseEvent(
            event_type="metric_recorded",
            payload={
                "service_name": service,
                "metric_name": metric,
                "value": value,
                "unit": unit,
                "timestamp": time.time(),
            },
        )
        events.append((service, event))

    return events


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    log_info("=== Metrics and Log Ingestion Producer ===")

    # Step 1: Ensure the topic exists.
    ensure_topic()

    # Step 2: Build and produce metric events rapidly.
    events = build_metric_events(count=30)

    start = time.time()

    with BaseProducer() as producer:
        for service_name, event in events:
            metric = event.payload["metric_name"]
            value = event.payload["value"]
            log_info(
                f"Producing metric: service={service_name}, "
                f"metric={metric}, value={value}"
            )
            producer.produce(
                topic=TOPIC,
                value=event,
                key=service_name,
            )

    elapsed = time.time() - start
    log_info(f"Produced {len(events)} metric events to '{TOPIC}' in {elapsed:.3f}s.")
    log_info(f"Throughput: {len(events) / elapsed:.1f} messages/sec")


if __name__ == "__main__":
    main()
