"""
Example 20 -- Enriched Order Consumer
=======================================
Subscribes to the "enriched-orders" topic and prints each enriched order,
showing the result of the stream-table join performed by the enrichment
service.

Run:
    python enriched_consumer.py
"""

import json
import os
import sys
from typing import Any

# ---------------------------------------------------------------------------
# Allow imports from the repo root so we can reach the `common` package.
# ---------------------------------------------------------------------------
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))

from common.base_consumer import BaseConsumer
from common.logging_utils import log_info

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
TOPIC = "enriched-orders"
GROUP_ID = "enriched-consumer-group"


def handle_message(
    key: str | None,
    value: Any,
    partition: int,
    offset: int,
    headers: list[tuple[str, bytes]] | None,
) -> None:
    """Display the enriched order showing the join result."""
    if isinstance(value, dict):
        event_type = value.get("event_type", "unknown")
        event_id = value.get("event_id", "n/a")
        payload = value.get("payload", {})

        order_id = payload.get("order_id", "n/a")
        customer_id = payload.get("customer_id", "n/a")
        customer_name = payload.get("customer_name", "n/a")
        customer_email = payload.get("customer_email", "n/a")
        customer_tier = payload.get("customer_tier", "n/a")
        total = payload.get("total", 0)
        items = payload.get("items", [])

        log_info(
            f"  -> ENRICHED ORDER | order_id={order_id} | "
            f"customer={customer_name} ({customer_id}) | "
            f"tier={customer_tier} | total=${total:.2f}"
        )
        log_info(f"     email={customer_email}")
        log_info(f"     items={json.dumps(items)}")
        log_info(f"     event_id={event_id}")
    else:
        log_info(f"  -> raw value: {value}")


def main() -> None:
    log_info(f"Starting enriched order consumer | group_id={GROUP_ID} | topic={TOPIC}")
    log_info("Press Ctrl-C to stop.\n")

    consumer = BaseConsumer(group_id=GROUP_ID)
    consumer.consume_loop(
        topics=[TOPIC],
        handler_fn=handle_message,
    )


if __name__ == "__main__":
    main()
