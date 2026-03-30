"""
Example 02 -- Partitioning and Ordering: Consumer
==================================================

Consumes from the ``order-events`` topic and prints partition, offset, and
key for every message.  This makes it easy to verify that:

  * All events for the same order_id arrive on the **same partition**.
  * Within that partition, they appear in **producer order**
    (created -> updated -> shipped).
  * Events for *different* orders may interleave -- Kafka does **not**
    guarantee global ordering across partitions.

Usage:
    python examples/02_partitioning_and_ordering/consumer.py
"""

from __future__ import annotations

import sys
from collections import defaultdict
from pathlib import Path
from typing import Any

# ---------------------------------------------------------------------------
# Make the common package importable when running from the repo root.
# ---------------------------------------------------------------------------
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from common.base_consumer import BaseConsumer
from common.logging_utils import log_info

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
TOPIC = "order-events"
GROUP_ID = "order-consumer-group"

# Track which events we see per order so we can print a summary at the end.
order_history: dict[str, list[dict[str, Any]]] = defaultdict(list)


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
    """Process a single order event.

    ORDERING GUARANTEES (important!):
    ---------------------------------
    * GUARANTEED:  Messages with the same key are consumed in the order they
      were produced, because they share a partition and Kafka preserves
      intra-partition order.
    * NOT GUARANTEED:  Ordering between messages with different keys.  Even
      if order-001 was produced before order-002, the consumer may see
      order-002 first if they live on different partitions.
    * NOT GUARANTEED:  Ordering across consumer group members.  If two
      consumers share the group, each handles different partitions and
      there is no coordination of processing order between them.
    """
    event_type = value.get("event_type", "unknown") if isinstance(value, dict) else "unknown"
    payload = value.get("payload", {}) if isinstance(value, dict) else {}
    order_id = payload.get("order_id", key or "unknown")
    step = payload.get("step", "?")

    # Store for summary.
    order_history[order_id].append(
        {
            "event_type": event_type,
            "step": step,
            "partition": partition,
            "offset": offset,
        }
    )

    # Pretty-print so the user can visually confirm partition affinity.
    log_info(
        f"  partition={partition}  offset={offset:>3}  "
        f"key={key!s:<10}  step={step}  event_type={event_type}"
    )


# ---------------------------------------------------------------------------
# Summary
# ---------------------------------------------------------------------------
def print_summary() -> None:
    """Print a per-order summary showing partition affinity and event order."""
    log_info("=" * 68)
    log_info("ORDER HISTORY SUMMARY")
    log_info("=" * 68)

    for order_id in sorted(order_history):
        events = order_history[order_id]
        partitions_seen = {e["partition"] for e in events}
        stages = " -> ".join(e["event_type"] for e in events)

        # If ordering is correct, every order should map to exactly one
        # partition and the stages should be created -> updated -> shipped.
        log_info(
            f"  {order_id}  |  partition(s): {partitions_seen}  |  {stages}"
        )

    log_info("-" * 68)
    log_info(
        "Each order should map to exactly ONE partition, and events within "
        "that partition should appear in the order: "
        "order_created -> order_updated -> order_payment_confirmed -> order_shipped."
    )
    log_info(
        "If you see multiple partitions for the same order, the partition "
        "count was changed after some events were already produced."
    )


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main() -> None:
    log_info(f"Starting consumer for topic '{TOPIC}', group '{GROUP_ID}'")
    log_info("Press Ctrl+C to stop.\n")

    consumer = BaseConsumer(group_id=GROUP_ID)

    # We expect 5 orders * 4 stages = 20 events.
    # Use max_messages so the consumer stops automatically in demo mode.
    # Remove or increase max_messages for a long-running consumer.
    consumer.consume_loop(
        topics=[TOPIC],
        handler_fn=handle_order_event,
        max_messages=20,
    )

    print_summary()


if __name__ == "__main__":
    main()
