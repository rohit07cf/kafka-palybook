"""
Example 02 -- Partitioning and Ordering: Producer
==================================================

Produces ~20 order lifecycle events (created -> updated -> shipped) for five
different order IDs.  Each message is keyed by ``order_id`` so that all
events for the same order land on the same Kafka partition, preserving their
order.

Usage:
    python examples/02_partitioning_and_ordering/producer.py
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

# ---------------------------------------------------------------------------
# Make the common package importable when running from the repo root.
# ---------------------------------------------------------------------------
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from common.kafka_admin import create_topic, topic_exists
from common.logging_utils import log_info
from common.base_producer import BaseProducer
from common.schemas import BaseEvent

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
TOPIC = "order-events"
NUM_PARTITIONS = 4
ORDER_IDS = [f"order-{i:03d}" for i in range(1, 6)]  # order-001 .. order-005

# Each order goes through these lifecycle stages in sequence.
# Using 4 stages gives us 5 orders * 4 stages = 20 events total.
LIFECYCLE_STAGES = [
    "order_created",
    "order_updated",
    "order_payment_confirmed",
    "order_shipped",
]


def build_order_event(order_id: str, event_type: str, step: int) -> BaseEvent:
    """Create a BaseEvent representing one step in the order lifecycle."""
    return BaseEvent(
        event_type=event_type,
        payload={
            "order_id": order_id,
            "step": step,
            "description": f"{event_type} for {order_id}",
        },
    )


def main() -> None:
    # ------------------------------------------------------------------
    # 1. Ensure the topic exists with the desired partition count.
    # ------------------------------------------------------------------
    if not topic_exists(TOPIC):
        log_info(f"Creating topic '{TOPIC}' with {NUM_PARTITIONS} partitions...")
        create_topic(TOPIC, num_partitions=NUM_PARTITIONS)
    else:
        log_info(f"Topic '{TOPIC}' already exists.")

    # ------------------------------------------------------------------
    # 2. Produce events.  For each order we emit created -> updated ->
    #    shipped in sequence, keyed by order_id.
    #
    #    Because all events for a given order_id share the same key,
    #    Kafka's default murmur2 partitioner will route them to the same
    #    partition -- guaranteeing that the consumer sees them in order.
    # ------------------------------------------------------------------
    total_produced = 0

    with BaseProducer() as producer:
        for stage_index, event_type in enumerate(LIFECYCLE_STAGES):
            for order_id in ORDER_IDS:
                event = build_order_event(order_id, event_type, step=stage_index + 1)

                # Key by order_id -- this is the critical decision.
                # Same key => same partition => ordering preserved.
                producer.produce(
                    topic=TOPIC,
                    value=event,
                    key=order_id,
                )
                total_produced += 1

                # Small delay so delivery reports print in a readable order.
                time.sleep(0.1)

    # ------------------------------------------------------------------
    # 3. Summary
    # ------------------------------------------------------------------
    log_info(
        f"Produced {total_produced} events for {len(ORDER_IDS)} orders "
        f"across {NUM_PARTITIONS} partitions."
    )
    log_info(
        "Observe the delivery reports above: events with the same key "
        "(order_id) always land on the same partition."
    )


if __name__ == "__main__":
    main()
