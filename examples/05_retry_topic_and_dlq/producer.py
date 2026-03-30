"""Producer that creates retry/DLQ topics and sends payment events.

Some events are designed to trigger specific failure paths:
- amount < 0          -> permanent failure (invalid payment)
- 999 <= amount < 1000 -> transient failure (simulates gateway timeout)
- all others           -> success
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
MAIN_TOPIC = "payment-requests"
RETRY_TOPIC = "payment-requests.retry"
DLQ_TOPIC = "payment-requests.dlq"
NUM_PARTITIONS = 3

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def ensure_topics() -> None:
    """Create the main, retry, and DLQ topics if they don't exist."""
    for topic_name in (MAIN_TOPIC, RETRY_TOPIC, DLQ_TOPIC):
        if not topic_exists(topic_name):
            create_topic(topic_name, num_partitions=NUM_PARTITIONS)
        else:
            log_info(f"Topic '{topic_name}' already exists, skipping creation.")


def build_payment_events(count: int = 10) -> list[BaseEvent]:
    """Build a batch of payment events with a mix of success, transient, and permanent scenarios."""
    events: list[BaseEvent] = []

    # Predefined amounts to guarantee coverage of all paths:
    #   negative   -> permanent failure
    #   999-1000   -> transient failure
    #   normal     -> success
    predefined_amounts = [
        150.00,    # success
        -25.00,    # permanent failure (negative amount)
        999.50,    # transient failure
        320.00,    # success
        -100.00,   # permanent failure
        999.99,    # transient failure
        75.50,     # success
        450.00,    # success
        -0.01,     # permanent failure
        999.01,    # transient failure
    ]

    currencies = ["USD", "EUR", "GBP"]

    for i in range(count):
        payment_id = str(uuid.uuid4())
        amount = predefined_amounts[i] if i < len(predefined_amounts) else round(random.uniform(10, 500), 2)
        currency = currencies[i % len(currencies)]

        event = BaseEvent(
            event_type="payment_requested",
            payload={
                "payment_id": payment_id,
                "customer_id": f"cust-{random.randint(1000, 9999)}",
                "amount": amount,
                "currency": currency,
                "description": f"Payment #{i + 1}",
            },
        )
        events.append(event)

    return events


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    log_info("=== Payment Requests Producer (Retry/DLQ Demo) ===")

    # Step 1: Ensure topics exist.
    ensure_topics()

    # Step 2: Build and produce payment events.
    events = build_payment_events(count=10)

    with BaseProducer() as producer:
        for event in events:
            payment_id = event.payload["payment_id"]
            amount = event.payload["amount"]
            log_info(
                f"Producing payment event: payment_id={payment_id}, "
                f"amount={amount}, currency={event.payload['currency']}"
            )
            producer.produce(
                topic=MAIN_TOPIC,
                value=event,
                key=payment_id,
            )

    log_info(f"Produced {len(events)} payment events to '{MAIN_TOPIC}'.")
    log_info("Events include: normal payments, negative amounts (permanent fail), 999-range amounts (transient fail).")


if __name__ == "__main__":
    main()
