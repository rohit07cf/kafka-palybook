"""Producer that sends payment events and deliberately resends duplicates.

Creates the 'order-payments' topic with 3 partitions, sends 10 unique
payment events, then resends 3 of them (same event_id) to simulate the
duplicates that occur in at-least-once delivery systems.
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
TOPIC = "order-payments"
NUM_PARTITIONS = 3

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def ensure_topic() -> None:
    """Create the order-payments topic if it doesn't exist."""
    if not topic_exists(TOPIC):
        create_topic(TOPIC, num_partitions=NUM_PARTITIONS)
    else:
        log_info(f"Topic '{TOPIC}' already exists, skipping creation.")


def build_payment_events(count: int = 10) -> list[BaseEvent]:
    """Build a batch of unique payment events."""
    events: list[BaseEvent] = []
    currencies = ["USD", "EUR", "GBP"]

    for i in range(count):
        order_id = str(uuid.uuid4())
        amount = round(random.uniform(10.0, 500.0), 2)
        currency = currencies[i % len(currencies)]

        event = BaseEvent(
            event_type="payment_received",
            payload={
                "order_id": order_id,
                "customer_id": f"cust-{random.randint(1000, 9999)}",
                "amount": amount,
                "currency": currency,
                "description": f"Payment for order #{i + 1}",
            },
        )
        events.append(event)

    return events


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    log_info("=== Order Payments Producer (Idempotent Consumer Demo) ===")

    # Step 1: Ensure topic exists.
    ensure_topic()

    # Step 2: Build and produce unique payment events.
    events = build_payment_events(count=10)

    with BaseProducer() as producer:
        for event in events:
            order_id = event.payload["order_id"]
            amount = event.payload["amount"]
            log_info(
                f"Producing payment event: order_id={order_id}, "
                f"amount={amount} {event.payload['currency']}, "
                f"event_id={event.event_id}"
            )
            producer.produce(
                topic=TOPIC,
                value=event,
                key=order_id,
            )

        log_info(f"Produced {len(events)} unique payment events to '{TOPIC}'.")

        # Step 3: Deliberately resend 3 events to simulate duplicates.
        duplicates = random.sample(events, 3)
        log_info("--- Simulating duplicates (resending 3 events with same event_id) ---")

        for event in duplicates:
            order_id = event.payload["order_id"]
            log_info(
                f"RESENDING DUPLICATE: order_id={order_id}, "
                f"event_id={event.event_id}"
            )
            producer.produce(
                topic=TOPIC,
                value=event,
                key=order_id,
            )

        log_info(f"Resent {len(duplicates)} duplicate events.")

    log_info(f"Total messages produced: {len(events) + len(duplicates)} "
             f"({len(events)} unique + {len(duplicates)} duplicates).")


if __name__ == "__main__":
    main()
