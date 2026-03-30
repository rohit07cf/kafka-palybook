"""Notification consumer for the payment events pipeline.

Consumer group: notification-service

Sends customer-facing notifications when payments are authorized or fail.
Ignores payment_created events -- customers don't need to be notified that
a payment is in progress (that feedback comes from the UI).

Duplicate notifications (from at-least-once delivery) are annoying but not
catastrophic, so this consumer does not implement strict deduplication.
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
GROUP_ID = "notification-service"

# Only these event types trigger a customer notification.
NOTIFIABLE_EVENTS = {"payment_authorized", "payment_failed"}

# ---------------------------------------------------------------------------
# Notification logic
# ---------------------------------------------------------------------------


def send_notification(event_type: str, payload: dict[str, Any]) -> None:
    """Simulate sending a customer notification.

    In production this would call an email/SMS/push service.
    """
    payment_id = payload.get("payment_id", "unknown")
    amount = payload.get("amount", 0)
    currency = payload.get("currency", "???")
    customer_id = payload.get("customer_id", "unknown")

    if event_type == "payment_authorized":
        log_info(
            f"[NOTIFY] Sending SUCCESS notification to {customer_id}: "
            f"Payment {payment_id} of {amount} {currency} has been authorized."
        )
    elif event_type == "payment_failed":
        log_info(
            f"[NOTIFY] Sending FAILURE notification to {customer_id}: "
            f"Payment {payment_id} of {amount} {currency} has failed. "
            f"Please try again or use a different payment method."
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
    """Handle a single payment event for notification dispatch."""
    if not isinstance(value, dict):
        log_error(f"Unexpected value type: {type(value)}. Skipping.")
        return

    event_id = value.get("event_id", "unknown")
    event_type = value.get("event_type", "unknown")
    payload = value.get("payload", {})

    if event_type not in NOTIFIABLE_EVENTS:
        log_info(
            f"[SKIP] Event type '{event_type}' does not require notification. "
            f"event_id={event_id}"
        )
        return

    send_notification(event_type, payload)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    log_info("=== Notification Consumer (notification-service) ===")
    log_info(
        "Sending customer notifications for payment_authorized and "
        "payment_failed events.  payment_created events are ignored."
    )

    consumer = BaseConsumer(group_id=GROUP_ID)
    consumer.consume_loop(
        topics=[TOPIC],
        handler_fn=handle_message,
        max_messages=12,
    )


if __name__ == "__main__":
    main()
