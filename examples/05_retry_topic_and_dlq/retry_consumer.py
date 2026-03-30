"""Retry consumer for payment-requests.retry topic.

Reads messages from the retry topic, checks the retry_count header, and
either re-publishes to the main topic (with incremented retry_count and
exponential backoff) or routes to the DLQ when retries are exhausted.
"""

from __future__ import annotations

import sys
import time
from pathlib import Path
from typing import Any

# ---------------------------------------------------------------------------
# Path setup so we can import the common package from the repo root.
# ---------------------------------------------------------------------------
REPO_ROOT = str(Path(__file__).resolve().parents[2])
sys.path.insert(0, REPO_ROOT)

from common.base_consumer import BaseConsumer
from common.base_producer import BaseProducer
from common.logging_utils import log_dlq, log_info, log_retry, log_error

# ---------------------------------------------------------------------------
# Topic definitions
# ---------------------------------------------------------------------------
MAIN_TOPIC = "payment-requests"
RETRY_TOPIC = "payment-requests.retry"
DLQ_TOPIC = "payment-requests.dlq"
GROUP_ID = "payment-retry-group"

MAX_RETRIES = 3
BASE_BACKOFF_SECONDS = 0.5  # kept short for demo; use longer values in production

# ---------------------------------------------------------------------------
# Header helpers
# ---------------------------------------------------------------------------


def get_retry_count(headers: list[tuple[str, bytes]] | None) -> int:
    """Extract retry_count from message headers, defaulting to 0."""
    if not headers:
        return 0
    for key, value in headers:
        if key == "retry_count":
            return int(value.decode("utf-8"))
    return 0


def get_header(headers: list[tuple[str, bytes]] | None, name: str) -> str | None:
    """Extract a single header value by name."""
    if not headers:
        return None
    for key, value in headers:
        if key == name:
            return value.decode("utf-8")
    return None


# ---------------------------------------------------------------------------
# Message handler
# ---------------------------------------------------------------------------

_retry_producer: BaseProducer | None = None


def handle_retry(
    key: str | None,
    value: Any,
    partition: int,
    offset: int,
    headers: list[tuple[str, bytes]] | None,
) -> None:
    """Handle a single message from the retry topic."""
    global _retry_producer

    if not isinstance(value, dict):
        log_error(f"Unexpected value type on retry topic: {type(value)}. Sending to DLQ.")
        _retry_producer.produce(
            topic=DLQ_TOPIC,
            value=value if isinstance(value, bytes) else str(value).encode("utf-8"),
            key=key,
            headers={"error_reason": "Unparseable message on retry topic", "error_type": "permanent"},
        )
        return

    event_id = value.get("event_id", "unknown")
    payload = value.get("payload", {})
    payment_id = payload.get("payment_id", key or "unknown")
    retry_count = get_retry_count(headers)
    error_reason = get_header(headers, "error_reason") or "unknown"

    log_info(
        f"Retry consumer received payment {payment_id} | "
        f"retry_count={retry_count}/{MAX_RETRIES} | reason={error_reason}"
    )

    if retry_count >= MAX_RETRIES:
        # Retries exhausted -- send to DLQ.
        log_dlq(DLQ_TOPIC, event_id, f"Retry exhausted after {retry_count} attempts: {error_reason}")
        log_info(f"Payment {payment_id} exceeded max retries ({MAX_RETRIES}). Routing to DLQ.")

        _retry_producer.produce(
            topic=DLQ_TOPIC,
            value=__import__("json").dumps(value).encode("utf-8"),
            key=payment_id,
            headers={
                "error_reason": f"Retry exhausted ({retry_count} attempts): {error_reason}",
                "error_type": "retry_exhausted",
                "original_topic": MAIN_TOPIC,
                "retry_count": str(retry_count),
            },
        )
        return

    # Exponential backoff: base * 2^(retry_count - 1)
    backoff = BASE_BACKOFF_SECONDS * (2 ** (retry_count - 1))
    log_info(f"Backing off {backoff:.2f}s before re-publishing payment {payment_id} (attempt {retry_count})")
    time.sleep(backoff)

    # Re-publish to main topic with the same retry_count (main consumer will
    # increment it if the failure recurs).
    log_retry(MAIN_TOPIC, retry_count, event_id)
    _retry_producer.produce(
        topic=MAIN_TOPIC,
        value=__import__("json").dumps(value).encode("utf-8"),
        key=payment_id,
        headers={
            "retry_count": str(retry_count),
            "original_topic": RETRY_TOPIC,
        },
    )
    log_info(f"Re-published payment {payment_id} to '{MAIN_TOPIC}' (retry_count={retry_count})")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    global _retry_producer

    log_info("=== Payment Requests Retry Consumer ===")
    log_info(f"Max retries: {MAX_RETRIES} | Base backoff: {BASE_BACKOFF_SECONDS}s")

    _retry_producer = BaseProducer()

    try:
        consumer = BaseConsumer(group_id=GROUP_ID)
        consumer.consume_loop(
            topics=[RETRY_TOPIC],
            handler_fn=handle_retry,
            max_messages=15,  # enough for demo; retries can multiply messages
        )
    finally:
        if _retry_producer:
            _retry_producer.flush()


if __name__ == "__main__":
    main()
