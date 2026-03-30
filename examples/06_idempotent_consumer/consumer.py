"""Idempotent consumer using InMemoryDeduplicator.

Consumes from 'order-payments' and checks each event_id against an
in-memory set before processing.  Duplicates are logged and skipped;
new events are processed and marked.
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

# ---------------------------------------------------------------------------
# Path setup so we can import the common package from the repo root.
# ---------------------------------------------------------------------------
REPO_ROOT = str(Path(__file__).resolve().parents[2])
sys.path.insert(0, REPO_ROOT)

from common.base_consumer import BaseConsumer
from common.logging_utils import log_info, log_error
from common.utils import InMemoryDeduplicator

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
TOPIC = "order-payments"
GROUP_ID = "idempotent-consumer-group"

# ---------------------------------------------------------------------------
# Deduplicator instance
# ---------------------------------------------------------------------------
dedup = InMemoryDeduplicator()

# Counters for summary.
stats = {"processed": 0, "skipped": 0}

# ---------------------------------------------------------------------------
# Message handler
# ---------------------------------------------------------------------------


def handle_payment(
    key: str | None,
    value: Any,
    partition: int,
    offset: int,
    headers: list[tuple[str, bytes]] | None,
) -> None:
    """Handle a single order-payments message with dedup check."""
    if not isinstance(value, dict):
        log_error(f"Unexpected value type: {type(value)}. Skipping.")
        return

    event_id = value.get("event_id", "unknown")
    payload = value.get("payload", {})
    order_id = payload.get("order_id", key or "unknown")
    amount = payload.get("amount", 0)
    currency = payload.get("currency", "???")

    # ---- Dedup check ----
    if dedup.is_duplicate(event_id):
        log_info(
            f"[SKIPPED DUPLICATE] event_id={event_id} | "
            f"order_id={order_id} | amount={amount} {currency} | "
            f"partition={partition} offset={offset}"
        )
        stats["skipped"] += 1
        return

    # ---- Process the event ----
    log_info(
        f"[PROCESSED] event_id={event_id} | "
        f"order_id={order_id} | amount={amount} {currency} | "
        f"partition={partition} offset={offset}"
    )

    # Mark as processed so future duplicates are caught.
    dedup.mark_processed(event_id)
    stats["processed"] += 1


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    log_info("=== Idempotent Consumer (In-Memory Dedup) ===")
    log_info(f"Consuming from '{TOPIC}' with group '{GROUP_ID}'")

    consumer = BaseConsumer(group_id=GROUP_ID)
    consumer.consume_loop(
        topics=[TOPIC],
        handler_fn=handle_payment,
        max_messages=13,  # 10 unique + 3 duplicates
    )

    log_info("--- Summary ---")
    log_info(f"Processed: {stats['processed']} | Skipped duplicates: {stats['skipped']}")


if __name__ == "__main__":
    main()
