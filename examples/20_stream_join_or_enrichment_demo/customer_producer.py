"""
Example 20 -- Customer Profile Producer
=========================================
Publishes 5 customer profiles to the "customer-profiles" topic, keyed by
customer_id.  These profiles serve as the "table" side of the stream-table
join performed by the enrichment service.

Run:
    python customer_producer.py
"""

import os
import sys
import time

# ---------------------------------------------------------------------------
# Allow imports from the repo root so we can reach the `common` package.
# ---------------------------------------------------------------------------
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))

from common.kafka_admin import create_topic, topic_exists
from common.logging_utils import log_info
from common.schemas import BaseEvent
from common.base_producer import BaseProducer

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
TOPIC = "customer-profiles"
NUM_PARTITIONS = 3

# Customer profile data -- the "table" side of the join.
CUSTOMERS = [
    {
        "customer_id": "customer-001",
        "name": "Alice Johnson",
        "email": "alice.johnson@example.com",
        "tier": "gold",
    },
    {
        "customer_id": "customer-002",
        "name": "Bob Martinez",
        "email": "bob.martinez@example.com",
        "tier": "silver",
    },
    {
        "customer_id": "customer-003",
        "name": "Carol Chen",
        "email": "carol.chen@example.com",
        "tier": "bronze",
    },
    {
        "customer_id": "customer-004",
        "name": "Dave Kim",
        "email": "dave.kim@example.com",
        "tier": "gold",
    },
    {
        "customer_id": "customer-005",
        "name": "Eve Patel",
        "email": "eve.patel@example.com",
        "tier": "silver",
    },
]


def main() -> None:
    # ------------------------------------------------------------------
    # 1. Ensure the topic exists.
    # ------------------------------------------------------------------
    if not topic_exists(TOPIC):
        log_info(f"Creating topic '{TOPIC}' with {NUM_PARTITIONS} partitions...")
        create_topic(TOPIC, num_partitions=NUM_PARTITIONS)
    else:
        log_info(f"Topic '{TOPIC}' already exists.")

    # ------------------------------------------------------------------
    # 2. Produce customer profiles keyed by customer_id.
    # ------------------------------------------------------------------
    with BaseProducer() as producer:
        for i, customer in enumerate(CUSTOMERS):
            customer_id = customer["customer_id"]

            event = BaseEvent(
                event_type="customer_profile",
                payload={
                    "customer_id": customer_id,
                    "name": customer["name"],
                    "email": customer["email"],
                    "tier": customer["tier"],
                },
            )

            log_info(
                f"Sending profile {i + 1}/{len(CUSTOMERS)}: "
                f"customer_id={customer_id} name={customer['name']} "
                f"tier={customer['tier']}"
            )

            # Key by customer_id for co-partitioned joins.
            producer.produce(topic=TOPIC, value=event, key=customer_id)

            time.sleep(0.3)

    log_info("All customer profiles produced.")


if __name__ == "__main__":
    main()
