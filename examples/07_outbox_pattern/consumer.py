"""Simple consumer for order events published via the outbox relay.

Subscribes to ``order-events-outbox`` and logs each received event.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

# ---------------------------------------------------------------------------
# Path setup so we can import the common package from the repo root.
# ---------------------------------------------------------------------------
REPO_ROOT = str(Path(__file__).resolve().parents[2])
sys.path.insert(0, REPO_ROOT)

from common.base_consumer import BaseConsumer
from common.logging_utils import log_info

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
TOPIC = "order-events-outbox"
GROUP_ID = "outbox-consumer-group"


# ---------------------------------------------------------------------------
# Handler
# ---------------------------------------------------------------------------


def handle_order_event(
    key: str | None,
    value: Any,
    partition: int,
    offset: int,
    headers: list[tuple[str, bytes]] | None,
) -> None:
    """Log the received order event."""
    if isinstance(value, dict):
        event_id = value.get("event_id", "unknown")
        event_type = value.get("event_type", "unknown")
        payload = value.get("payload", {})
        order_id = payload.get("order_id", key or "unknown")
        product = payload.get("product", "unknown")
        total_price = payload.get("total_price", "unknown")

        log_info(
            f"[ORDER EVENT] event_type={event_type} | order_id={order_id} | "
            f"product={product} | total={total_price} | event_id={event_id}"
        )
    else:
        log_info(f"[ORDER EVENT] raw value (partition={partition}, offset={offset}): {value}")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    log_info("=== Outbox Pattern: Order Events Consumer ===")
    log_info(f"Topic: {TOPIC} | Group: {GROUP_ID}")

    consumer = BaseConsumer(group_id=GROUP_ID)
    consumer.consume_loop(
        topics=[TOPIC],
        handler_fn=handle_order_event,
    )


if __name__ == "__main__":
    main()
