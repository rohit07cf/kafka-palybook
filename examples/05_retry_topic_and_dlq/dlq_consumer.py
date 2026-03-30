"""DLQ consumer for payment-requests.dlq topic.

Reads dead-letter messages and logs them for manual review. In production
this would feed a dashboard, alert an operations team, or store messages
in a database for later replay.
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
from common.logging_utils import log_error, log_info

# ---------------------------------------------------------------------------
# Topic definitions
# ---------------------------------------------------------------------------
DLQ_TOPIC = "payment-requests.dlq"
GROUP_ID = "payment-dlq-review-group"

# ---------------------------------------------------------------------------
# Header helpers
# ---------------------------------------------------------------------------


def extract_headers(headers: list[tuple[str, bytes]] | None) -> dict[str, str]:
    """Convert raw Kafka headers to a plain dict for logging."""
    if not headers:
        return {}
    result: dict[str, str] = {}
    for key, value in headers:
        try:
            result[key] = value.decode("utf-8")
        except (UnicodeDecodeError, AttributeError):
            result[key] = repr(value)
    return result


# ---------------------------------------------------------------------------
# Message handler
# ---------------------------------------------------------------------------


def handle_dead_letter(
    key: str | None,
    value: Any,
    partition: int,
    offset: int,
    headers: list[tuple[str, bytes]] | None,
) -> None:
    """Log a dead-letter message for manual review."""
    header_dict = extract_headers(headers)

    error_reason = header_dict.get("error_reason", "unknown")
    error_type = header_dict.get("error_type", "unknown")
    retry_count = header_dict.get("retry_count", "0")
    original_topic = header_dict.get("original_topic", "unknown")

    # Extract event details from the value.
    event_id = "unknown"
    payment_id = key or "unknown"
    amount = "unknown"

    if isinstance(value, dict):
        event_id = value.get("event_id", event_id)
        payload = value.get("payload", {})
        payment_id = payload.get("payment_id", payment_id)
        amount = payload.get("amount", amount)

    log_info("=" * 60)
    log_info("[DEAD LETTER] Message requires manual review")
    log_info(f"  Event ID      : {event_id}")
    log_info(f"  Payment ID    : {payment_id}")
    log_info(f"  Amount        : {amount}")
    log_info(f"  Error Type    : {error_type}")
    log_info(f"  Error Reason  : {error_reason}")
    log_info(f"  Retry Count   : {retry_count}")
    log_info(f"  Original Topic: {original_topic}")
    log_info(f"  Partition     : {partition} | Offset: {offset}")

    if isinstance(value, dict):
        log_info(f"  Full Payload  : {json.dumps(value, indent=2, default=str)}")

    log_info("=" * 60)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    log_info("=== Payment Requests DLQ Consumer (Manual Review) ===")
    log_info(f"Listening on '{DLQ_TOPIC}' for dead-letter messages...")

    consumer = BaseConsumer(group_id=GROUP_ID)
    consumer.consume_loop(
        topics=[DLQ_TOPIC],
        handler_fn=handle_dead_letter,
        max_messages=20,  # enough for demo
    )


if __name__ == "__main__":
    main()
