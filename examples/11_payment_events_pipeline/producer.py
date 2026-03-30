"""Producer for the payment events pipeline.

Creates the 'payment-events' topic with 4 partitions and publishes 12
payment events covering three lifecycle stages: payment_created,
payment_authorized, and payment_failed.  Each event is keyed by
payment_id so that all events for a given payment land on the same
partition, preserving per-payment ordering.
"""

from __future__ import annotations

import random
import sys
import uuid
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
# Topic definitions
# ---------------------------------------------------------------------------
TOPIC = "payment-events"
NUM_PARTITIONS = 4

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def ensure_topic() -> None:
    """Create the payment-events topic if it does not already exist."""
    if not topic_exists(TOPIC):
        create_topic(TOPIC, num_partitions=NUM_PARTITIONS)
    else:
        log_info(f"Topic '{TOPIC}' already exists, skipping creation.")


def build_payment_events(count: int = 12) -> list[BaseEvent]:
    """Build a batch of payment events with a realistic mix of event types.

    The events simulate a payment lifecycle:
    - payment_created:    a new payment is initiated
    - payment_authorized: the payment gateway approved the charge
    - payment_failed:     the payment was declined or timed out
    """
    events: list[BaseEvent] = []

    # Pre-defined scenarios to ensure a good mix of types, amounts, and
    # currencies.  Each tuple is (event_type, amount, currency).
    scenarios = [
        ("payment_created",    250.00,   "USD"),
        ("payment_authorized", 250.00,   "USD"),
        ("payment_created",    89.99,    "EUR"),
        ("payment_failed",     89.99,    "EUR"),
        ("payment_created",    15000.00, "USD"),  # high-value -> fraud alert
        ("payment_authorized", 15000.00, "USD"),
        ("payment_created",    42.50,    "GBP"),
        ("payment_authorized", 42.50,    "GBP"),
        ("payment_created",    12500.00, "EUR"),  # high-value -> fraud alert
        ("payment_failed",     12500.00, "EUR"),
        ("payment_created",    320.00,   "USD"),
        ("payment_authorized", 320.00,   "USD"),
    ]

    # Group related events by generating stable payment_ids.  Events at
    # indices (0,1), (2,3), (4,5), (6,7), (8,9), (10,11) share a payment_id
    # so that created->authorized / created->failed pairs are realistic.
    payment_ids: list[str] = []
    for i in range(count):
        if i % 2 == 0:
            payment_ids.append(str(uuid.uuid4()))
        else:
            payment_ids.append(payment_ids[-1])

    for i in range(count):
        event_type, amount, currency = scenarios[i]
        customer_id = f"cust-{1000 + (i // 2)}"

        event = BaseEvent(
            event_type=event_type,
            payload={
                "payment_id": payment_ids[i],
                "customer_id": customer_id,
                "amount": amount,
                "currency": currency,
                "description": f"Payment event #{i + 1}",
            },
        )
        events.append(event)

    return events


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    log_info("=== Payment Events Pipeline Producer ===")

    # Step 1: Ensure the topic exists.
    ensure_topic()

    # Step 2: Build and produce payment events.
    events = build_payment_events(count=12)

    with BaseProducer() as producer:
        for event in events:
            payment_id = event.payload["payment_id"]
            log_info(
                f"Producing {event.event_type}: "
                f"payment_id={payment_id}, "
                f"amount={event.payload['amount']} {event.payload['currency']}, "
                f"customer_id={event.payload['customer_id']}"
            )
            producer.produce(
                topic=TOPIC,
                value=event,
                key=payment_id,
            )

    log_info(f"Produced {len(events)} payment events to '{TOPIC}'.")
    log_info(
        "Event mix: payment_created, payment_authorized, payment_failed. "
        "High-value events (>10000) included for fraud detection demo."
    )


if __name__ == "__main__":
    main()
