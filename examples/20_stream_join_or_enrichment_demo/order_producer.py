"""
Example 20 -- Order Producer
==============================
Publishes 10 raw orders to the "raw-orders" topic, keyed by customer_id.
Each order references one of the 5 customer profiles.  These orders are the
"stream" side of the stream-table join.

Run:
    python order_producer.py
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
TOPIC = "raw-orders"
NUM_PARTITIONS = 3
NUM_ORDERS = 10

# Sample order data referencing 5 customers.
ORDERS = [
    {
        "order_id": "order-1001",
        "customer_id": "customer-001",
        "items": [{"sku": "WIDGET-A", "qty": 2, "price": 29.99}],
        "total": 59.98,
    },
    {
        "order_id": "order-1002",
        "customer_id": "customer-002",
        "items": [{"sku": "GADGET-B", "qty": 1, "price": 149.00}],
        "total": 149.00,
    },
    {
        "order_id": "order-1003",
        "customer_id": "customer-003",
        "items": [
            {"sku": "WIDGET-A", "qty": 1, "price": 29.99},
            {"sku": "GIZMO-C", "qty": 3, "price": 9.99},
        ],
        "total": 59.96,
    },
    {
        "order_id": "order-1004",
        "customer_id": "customer-001",
        "items": [{"sku": "GIZMO-C", "qty": 5, "price": 9.99}],
        "total": 49.95,
    },
    {
        "order_id": "order-1005",
        "customer_id": "customer-004",
        "items": [{"sku": "GADGET-B", "qty": 2, "price": 149.00}],
        "total": 298.00,
    },
    {
        "order_id": "order-1006",
        "customer_id": "customer-005",
        "items": [{"sku": "WIDGET-A", "qty": 4, "price": 29.99}],
        "total": 119.96,
    },
    {
        "order_id": "order-1007",
        "customer_id": "customer-002",
        "items": [
            {"sku": "GIZMO-C", "qty": 2, "price": 9.99},
            {"sku": "GADGET-B", "qty": 1, "price": 149.00},
        ],
        "total": 168.98,
    },
    {
        "order_id": "order-1008",
        "customer_id": "customer-003",
        "items": [{"sku": "WIDGET-A", "qty": 1, "price": 29.99}],
        "total": 29.99,
    },
    {
        "order_id": "order-1009",
        "customer_id": "customer-004",
        "items": [
            {"sku": "WIDGET-A", "qty": 3, "price": 29.99},
            {"sku": "GIZMO-C", "qty": 1, "price": 9.99},
        ],
        "total": 99.96,
    },
    {
        "order_id": "order-1010",
        "customer_id": "customer-005",
        "items": [{"sku": "GADGET-B", "qty": 1, "price": 149.00}],
        "total": 149.00,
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
    # 2. Produce orders keyed by customer_id.
    # ------------------------------------------------------------------
    with BaseProducer() as producer:
        for i, order in enumerate(ORDERS):
            customer_id = order["customer_id"]

            event = BaseEvent(
                event_type="raw_order",
                payload={
                    "order_id": order["order_id"],
                    "customer_id": customer_id,
                    "items": order["items"],
                    "total": order["total"],
                },
            )

            log_info(
                f"Sending order {i + 1}/{NUM_ORDERS}: "
                f"order_id={order['order_id']} customer_id={customer_id} "
                f"total=${order['total']:.2f}"
            )

            # Key by customer_id for co-partitioned joins.
            producer.produce(topic=TOPIC, value=event, key=customer_id)

            time.sleep(0.3)

    log_info("All orders produced. Run enrichment_service.py to enrich them.")


if __name__ == "__main__":
    main()
