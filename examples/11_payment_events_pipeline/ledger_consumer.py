"""Ledger consumer for the payment events pipeline.

Consumer group: ledger-service

Records financial transactions for every payment event.  This is the most
critical consumer in the pipeline because a duplicate write means real money
is credited or debited twice.

Idempotency strategy: maintain an in-memory set of processed event_ids.
Before recording a ledger entry, check whether the event_id has already been
seen.  In production this would be a database unique constraint or a
deduplication table, but the principle is the same -- never apply the same
event twice.
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

# ---------------------------------------------------------------------------
# Path setup
# ---------------------------------------------------------------------------
REPO_ROOT = str(Path(__file__).resolve().parents[2])
sys.path.insert(0, REPO_ROOT)

from common.base_consumer import BaseConsumer
from common.logging_utils import log_info, log_error

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
TOPIC = "payment-events"
GROUP_ID = "ledger-service"

# ---------------------------------------------------------------------------
# In-memory idempotency store
# ---------------------------------------------------------------------------
# In production, this would be a database table or a distributed cache
# (e.g., Redis SET of processed event_ids, or a UNIQUE constraint on
# event_id in the ledger table).  The goal: if we crash after processing
# but before committing the Kafka offset, the redelivered message is
# detected as a duplicate and skipped.
_processed_event_ids: set[str] = set()

# ---------------------------------------------------------------------------
# Ledger logic
# ---------------------------------------------------------------------------

LEDGER_ACTIONS = {
    "payment_created": "PENDING",
    "payment_authorized": "CREDIT",
    "payment_failed": "REVERSAL",
}


def record_ledger_entry(event_type: str, payload: dict[str, Any]) -> str:
    """Simulate recording a financial transaction in the ledger.

    Returns a human-readable ledger entry description.
    """
    action = LEDGER_ACTIONS.get(event_type, "UNKNOWN")
    payment_id = payload.get("payment_id", "unknown")
    amount = payload.get("amount", 0)
    currency = payload.get("currency", "???")
    customer_id = payload.get("customer_id", "unknown")

    return (
        f"LEDGER {action} | payment_id={payment_id} | "
        f"amount={amount} {currency} | customer={customer_id}"
    )


# ---------------------------------------------------------------------------
# Message handler
# ---------------------------------------------------------------------------


def handle_message(
    key: str | None,
    value: Any,
    partition: int,
    offset: int,
    headers: list[tuple[str, bytes]] | None,
) -> None:
    """Handle a single payment event for ledger recording."""
    if not isinstance(value, dict):
        log_error(f"Unexpected value type: {type(value)}. Skipping.")
        return

    event_id = value.get("event_id", "unknown")
    event_type = value.get("event_type", "unknown")
    payload = value.get("payload", {})

    # --- Idempotency check ---
    # This is the critical guard against double-crediting.  If we've already
    # processed this event_id, skip it.  In a real system this check would
    # be: INSERT INTO ledger ... ON CONFLICT (event_id) DO NOTHING, or a
    # Redis SETNX.
    if event_id in _processed_event_ids:
        log_info(
            f"[DUPLICATE] Skipping already-processed event_id={event_id} "
            f"(type={event_type}).  Idempotency guard prevented double-entry."
        )
        return

    # Record the ledger entry.
    entry = record_ledger_entry(event_type, payload)
    log_info(f"[LEDGER] {entry} | event_id={event_id}")

    # Mark as processed.
    _processed_event_ids.add(event_id)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    log_info("=== Ledger Consumer (ledger-service) ===")
    log_info(
        "Recording financial transactions for all payment events.  "
        "Idempotent writes prevent double-crediting on redelivery."
    )

    consumer = BaseConsumer(group_id=GROUP_ID)
    consumer.consume_loop(
        topics=[TOPIC],
        handler_fn=handle_message,
        max_messages=12,
    )


if __name__ == "__main__":
    main()
