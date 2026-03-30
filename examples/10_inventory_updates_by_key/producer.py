"""
Example 10 -- Inventory Updates by Key: Producer
=================================================

Produces inventory stock-change events for five products (product-001 through
product-005).  Each product goes through a realistic sequence of mutations:

    stock_received (+100) -> stock_reserved (-5) -> stock_reserved (-3) -> stock_shipped (-5)

Every event is keyed by ``product_id`` so that all mutations for the same
product land on the same Kafka partition, preserving per-product ordering.

Usage:
    python examples/10_inventory_updates_by_key/producer.py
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
TOPIC = "inventory-updates"
NUM_PARTITIONS = 4
PRODUCT_IDS = [f"product-{i:03d}" for i in range(1, 6)]  # product-001 .. product-005

# Each product goes through these stock mutations in sequence.
# (event_type, quantity_delta)
STOCK_MUTATIONS: list[tuple[str, int]] = [
    ("stock_received", +100),
    ("stock_reserved", -5),
    ("stock_reserved", -3),
    ("stock_shipped", -5),
]


def build_inventory_event(
    product_id: str,
    event_type: str,
    quantity_delta: int,
    step: int,
) -> BaseEvent:
    """Create a BaseEvent representing a single inventory stock change."""
    return BaseEvent(
        event_type=event_type,
        payload={
            "product_id": product_id,
            "quantity_delta": quantity_delta,
            "step": step,
            "description": (
                f"{event_type} for {product_id}: "
                f"{'+'if quantity_delta >= 0 else ''}{quantity_delta} units"
            ),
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
    # 2. Produce events.  For each product we emit the full mutation
    #    sequence in order, keyed by product_id.
    #
    #    Because all events for a given product_id share the same key,
    #    Kafka's default murmur2 partitioner routes them to the same
    #    partition -- guaranteeing that the consumer sees them in order.
    # ------------------------------------------------------------------
    total_produced = 0

    with BaseProducer() as producer:
        for product_id in PRODUCT_IDS:
            log_info(f"--- Sending mutation sequence for {product_id} ---")
            for step_index, (event_type, qty_delta) in enumerate(STOCK_MUTATIONS):
                event = build_inventory_event(
                    product_id=product_id,
                    event_type=event_type,
                    quantity_delta=qty_delta,
                    step=step_index + 1,
                )

                # Key by product_id -- this is the critical decision.
                # Same key => same partition => ordering preserved.
                producer.produce(
                    topic=TOPIC,
                    value=event,
                    key=product_id,
                )
                total_produced += 1

                # Small delay so delivery reports print in a readable order.
                time.sleep(0.1)

    # ------------------------------------------------------------------
    # 3. Summary
    # ------------------------------------------------------------------
    log_info(
        f"Produced {total_produced} events for {len(PRODUCT_IDS)} products "
        f"across {NUM_PARTITIONS} partitions."
    )
    log_info(
        "Observe the delivery reports above: events with the same key "
        "(product_id) always land on the same partition."
    )
    log_info(
        "Expected per-product sequence: "
        "stock_received(+100) -> stock_reserved(-5) -> stock_reserved(-3) -> stock_shipped(-5) "
        "=> final stock = 87"
    )


if __name__ == "__main__":
    main()
