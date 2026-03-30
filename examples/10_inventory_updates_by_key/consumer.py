"""
Example 10 -- Inventory Updates by Key: Consumer
=================================================

Consumes from the ``inventory-updates`` topic and maintains an in-memory
stock level per product.  Each event carries a ``quantity_delta`` that is
applied to the running total in order.

Because all events for the same ``product_id`` share the same key, they land
on the same partition and are consumed in the exact sequence they were
produced.  This guarantees that the computed stock level is always correct.

Usage:
    python examples/10_inventory_updates_by_key/consumer.py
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
TOPIC = "inventory-updates"
GROUP_ID = "inventory-service"

# In-memory stock levels per product.
stock_levels: dict[str, int] = defaultdict(int)

# Track events per product for the summary.
event_log: dict[str, list[dict[str, Any]]] = defaultdict(list)


# ---------------------------------------------------------------------------
# Handler
# ---------------------------------------------------------------------------
def handle_inventory_event(
    key: str | None,
    value: Any,
    partition: int,
    offset: int,
    headers: list[tuple[str, bytes]] | None,
) -> None:
    """Process a single inventory stock-change event.

    ORDERING GUARANTEES:
    --------------------
    * GUARANTEED:  All events for the same product_id arrive in producer
      order because they share the same key and therefore the same partition.
    * NOT GUARANTEED:  Ordering between events for different products.
      product-003 events may be consumed before product-001 events if they
      live on different partitions.

    This is exactly what we want -- stock correctness is a per-product
    concern, not a cross-product concern.
    """
    event_type = value.get("event_type", "unknown") if isinstance(value, dict) else "unknown"
    payload = value.get("payload", {}) if isinstance(value, dict) else {}
    product_id = payload.get("product_id", key or "unknown")
    quantity_delta = payload.get("quantity_delta", 0)
    step = payload.get("step", "?")

    # Apply the stock change.
    previous_level = stock_levels[product_id]
    stock_levels[product_id] += quantity_delta
    new_level = stock_levels[product_id]

    # Record for summary.
    event_log[product_id].append(
        {
            "event_type": event_type,
            "quantity_delta": quantity_delta,
            "step": step,
            "partition": partition,
            "offset": offset,
            "stock_after": new_level,
        }
    )

    # Pretty-print so the user can verify per-product ordering and stock.
    delta_str = f"+{quantity_delta}" if quantity_delta >= 0 else str(quantity_delta)
    log_info(
        f"  partition={partition}  offset={offset:>3}  "
        f"key={key!s:<12}  step={step}  {event_type:<16}  "
        f"delta={delta_str:>5}  stock: {previous_level} -> {new_level}"
    )


# ---------------------------------------------------------------------------
# Summary
# ---------------------------------------------------------------------------
def print_summary() -> None:
    """Print a per-product summary showing partition affinity, event order,
    and final stock level."""
    log_info("=" * 72)
    log_info("INVENTORY STOCK SUMMARY")
    log_info("=" * 72)

    for product_id in sorted(stock_levels):
        events = event_log[product_id]
        partitions_seen = {e["partition"] for e in events}
        deltas = " -> ".join(
            f"{e['event_type']}({'+' if e['quantity_delta'] >= 0 else ''}{e['quantity_delta']})"
            for e in events
        )
        final_stock = stock_levels[product_id]

        log_info(
            f"  {product_id}  |  partition(s): {partitions_seen}  |  "
            f"final_stock={final_stock}"
        )
        log_info(f"    sequence: {deltas}")

    log_info("-" * 72)
    log_info(
        "Each product should map to exactly ONE partition, and events within "
        "that partition should appear in order: "
        "stock_received(+100) -> stock_reserved(-5) -> stock_reserved(-3) -> stock_shipped(-5)."
    )
    log_info(
        "Expected final stock for every product: 100 - 5 - 3 - 5 = 87."
    )
    log_info(
        "If any product shows a different final stock or multiple partitions, "
        "ordering was broken."
    )


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main() -> None:
    log_info(f"Starting consumer for topic '{TOPIC}', group '{GROUP_ID}'")
    log_info("Maintaining in-memory stock levels per product.")
    log_info("Press Ctrl+C to stop.\n")

    consumer = BaseConsumer(group_id=GROUP_ID)

    # We expect 5 products * 4 mutations = 20 events.
    # Use max_messages so the consumer stops automatically in demo mode.
    consumer.consume_loop(
        topics=[TOPIC],
        handler_fn=handle_inventory_event,
        max_messages=20,
    )

    print_summary()


if __name__ == "__main__":
    main()
