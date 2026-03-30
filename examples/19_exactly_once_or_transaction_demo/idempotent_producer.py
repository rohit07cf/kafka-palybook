"""Idempotent producer that sends events with duplicate protection at the broker.

Creates the 'eos-events' topic with 3 partitions, configures the producer
with ``enable.idempotence=True``, and sends 10 events.

What the idempotent producer guarantees
----------------------------------------
When ``enable.idempotence`` is set to ``True``, the broker assigns the
producer a unique Producer ID (PID) and tracks a monotonically increasing
sequence number for each <PID, partition> pair.  If a produce request is
retried (e.g. because the original ACK was lost in transit), the broker
recognises the duplicate sequence number and silently discards the retry
-- returning success without writing a second copy.

This eliminates duplicates caused by **producer-side retries only**.  It
does NOT prevent application-level duplicates (e.g. your code calling
``produce()`` twice with the same payload) nor does it make consume-
transform-produce pipelines atomic.  For that, you need full Kafka
transactions (see ``transactional_demo.py``).

Enabling idempotence also forces:
  - ``acks = all``  (all ISRs must acknowledge)
  - ``max.in.flight.requests.per.connection <= 5``
These settings ensure the broker can correctly sequence and deduplicate
without reordering.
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
TOPIC = "eos-events"
NUM_PARTITIONS = 3

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def ensure_topic() -> None:
    """Create the eos-events topic if it doesn't exist."""
    if not topic_exists(TOPIC):
        create_topic(TOPIC, num_partitions=NUM_PARTITIONS)
    else:
        log_info(f"Topic '{TOPIC}' already exists, skipping creation.")


def build_events(count: int = 10) -> list[BaseEvent]:
    """Build a batch of sample events."""
    event_types = ["order_created", "payment_received", "item_shipped"]
    events: list[BaseEvent] = []

    for i in range(count):
        entity_id = str(uuid.uuid4())
        event = BaseEvent(
            event_type=event_types[i % len(event_types)],
            payload={
                "entity_id": entity_id,
                "sequence": i + 1,
                "amount": round(random.uniform(10.0, 500.0), 2),
                "description": f"Event #{i + 1} for EOS demo",
            },
        )
        events.append(event)

    return events


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    log_info("=== Idempotent Producer Demo ===")
    log_info(
        "Configuring producer with enable.idempotence=True. "
        "The broker will deduplicate any retried produce requests "
        "using PID + sequence numbers."
    )

    # Step 1: Ensure topic exists.
    ensure_topic()

    # Step 2: Create an idempotent producer.
    # When enable.idempotence is True, confluent-kafka automatically sets:
    #   acks=all
    #   max.in.flight.requests.per.connection=5 (if not explicitly set lower)
    # The broker assigns a PID and tracks sequence numbers per partition.
    idempotent_config = {
        "enable.idempotence": "true",
        # These are forced by idempotence but shown explicitly for clarity:
        "acks": "all",
        "max.in.flight.requests.per.connection": "5",
        # Retries are set high (default is already large with idempotence).
        # With idempotence, retries are safe -- no duplicates.
        "retries": "2147483647",
    }

    # Step 3: Build and produce events.
    events = build_events(count=10)

    with BaseProducer(config_overrides=idempotent_config) as producer:
        for event in events:
            entity_id = event.payload["entity_id"]
            log_info(
                f"Producing event: type={event.event_type}, "
                f"entity_id={entity_id}, "
                f"event_id={event.event_id}"
            )
            # Key on entity_id so all events for the same entity go to the
            # same partition, enabling correct sequence tracking.
            producer.produce(
                topic=TOPIC,
                value=event,
                key=entity_id,
            )

    log_info(f"Produced {len(events)} events to '{TOPIC}' with idempotent producer.")
    log_info(
        "If any produce was retried internally, the broker deduplicated it. "
        "No duplicate messages were written to the topic."
    )


if __name__ == "__main__":
    main()
