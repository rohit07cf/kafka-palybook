"""Fraud detection consumer for the payment events pipeline.

Consumer group: fraud-detection

Evaluates every payment event for suspicious patterns.  The primary rule
is a high-value threshold: any transaction with an amount exceeding 10,000
triggers a fraud alert for manual review.

In production, this consumer would feed a feature store or invoke an ML
model.  Here we keep it simple to demonstrate the pattern of a specialized
consumer group that applies domain-specific logic to the same event stream
that other services consume.

Duplicate fraud checks (from at-least-once delivery) are harmless -- the
same alert fires twice at worst, and the review dashboard can deduplicate
on event_id.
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
GROUP_ID = "fraud-detection"

# Transactions above this amount trigger a fraud alert.
FRAUD_THRESHOLD = 10_000

# ---------------------------------------------------------------------------
# Fraud detection logic
# ---------------------------------------------------------------------------


def check_for_fraud(event_type: str, payload: dict[str, Any], event_id: str) -> None:
    """Evaluate a payment event for suspicious patterns.

    Current rules:
    1. Amount exceeds FRAUD_THRESHOLD -> flag for review.
    2. All other transactions -> log as clean.

    In production you would also check:
    - Velocity (many transactions in a short window for the same customer).
    - Geographic anomalies (customer location vs billing address).
    - Device fingerprinting and behavioural signals.
    - ML risk scoring models.
    """
    amount = payload.get("amount", 0)
    currency = payload.get("currency", "???")
    payment_id = payload.get("payment_id", "unknown")
    customer_id = payload.get("customer_id", "unknown")

    if amount > FRAUD_THRESHOLD:
        log_info(
            f"[FRAUD ALERT] High-value {event_type} detected! "
            f"payment_id={payment_id} | amount={amount} {currency} | "
            f"customer={customer_id} | event_id={event_id} | "
            f"Action: flagged for manual review."
        )
    else:
        log_info(
            f"[FRAUD OK] {event_type} passed fraud check. "
            f"payment_id={payment_id} | amount={amount} {currency} | "
            f"customer={customer_id}"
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
    """Handle a single payment event for fraud evaluation."""
    if not isinstance(value, dict):
        log_error(f"Unexpected value type: {type(value)}. Skipping.")
        return

    event_id = value.get("event_id", "unknown")
    event_type = value.get("event_type", "unknown")
    payload = value.get("payload", {})

    check_for_fraud(event_type, payload, event_id)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    log_info("=== Fraud Detection Consumer (fraud-detection) ===")
    log_info(
        f"Evaluating all payment events for suspicious patterns. "
        f"Fraud threshold: amount > {FRAUD_THRESHOLD}."
    )

    consumer = BaseConsumer(group_id=GROUP_ID)
    consumer.consume_loop(
        topics=[TOPIC],
        handler_fn=handle_message,
        max_messages=12,
    )


if __name__ == "__main__":
    main()
