"""Main consumer for payment-requests topic.

Processes each payment event and routes failures:
- Transient errors  -> payment-requests.retry  (with retry_count header)
- Permanent errors  -> payment-requests.dlq    (with error_reason header)
- Success           -> log and commit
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
from common.base_producer import BaseProducer
from common.logging_utils import log_dlq, log_info, log_retry, log_error
from common.utils import classify_error

# ---------------------------------------------------------------------------
# Topic definitions
# ---------------------------------------------------------------------------
MAIN_TOPIC = "payment-requests"
RETRY_TOPIC = "payment-requests.retry"
DLQ_TOPIC = "payment-requests.dlq"
GROUP_ID = "payment-processor-group"

# ---------------------------------------------------------------------------
# Simulated processing logic
# ---------------------------------------------------------------------------


class TransientError(Exception):
    """Simulates a transient failure (e.g., gateway timeout)."""
    pass


class PermanentError(Exception):
    """Simulates a permanent failure (e.g., invalid data)."""
    pass


def process_payment(payload: dict[str, Any]) -> str:
    """Simulate payment processing.

    Returns a success message or raises an error based on the amount:
    - amount < 0          -> PermanentError (invalid payment)
    - 999 <= amount < 1000 -> TransientError (gateway timeout)
    - otherwise           -> success
    """
    amount = payload.get("amount", 0)

    if amount < 0:
        raise PermanentError(f"Invalid payment amount: {amount}. Negative amounts are not allowed.")

    if 999 <= amount < 1000:
        raise TransientError(f"Payment gateway timeout for amount {amount}. Service temporarily unavailable.")

    return f"Payment of {amount} {payload.get('currency', '???')} processed successfully."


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


# ---------------------------------------------------------------------------
# Message handler
# ---------------------------------------------------------------------------

# Producer shared across handler invocations (initialised in main).
_router_producer: BaseProducer | None = None


def handle_payment(
    key: str | None,
    value: Any,
    partition: int,
    offset: int,
    headers: list[tuple[str, bytes]] | None,
) -> None:
    """Handle a single payment-requests message."""
    global _router_producer

    if not isinstance(value, dict):
        log_error(f"Unexpected value type: {type(value)}. Skipping.")
        return

    event_id = value.get("event_id", "unknown")
    payload = value.get("payload", {})
    payment_id = payload.get("payment_id", key or "unknown")
    retry_count = get_retry_count(headers)

    if retry_count > 0:
        log_info(f"Processing payment {payment_id} (retry attempt {retry_count})")
    else:
        log_info(f"Processing payment {payment_id}, amount={payload.get('amount')}")

    try:
        result = process_payment(payload)
        log_info(f"[SUCCESS] {result} | event_id={event_id}")

    except TransientError as exc:
        error_class = classify_error(exc)
        # classify_error returns "permanent" for non-Kafka exceptions, but we
        # know this is our simulated transient error, so we route to retry.
        log_retry(RETRY_TOPIC, retry_count + 1, event_id)
        log_info(f"Transient failure for payment {payment_id}: {exc}")

        _router_producer.produce(
            topic=RETRY_TOPIC,
            value=value if isinstance(value, bytes) else __import__("json").dumps(value).encode("utf-8"),
            key=payment_id,
            headers={
                "retry_count": str(retry_count + 1),
                "error_reason": str(exc),
                "original_topic": MAIN_TOPIC,
            },
        )

    except PermanentError as exc:
        log_dlq(DLQ_TOPIC, event_id, str(exc))
        log_info(f"Permanent failure for payment {payment_id}: {exc}")

        _router_producer.produce(
            topic=DLQ_TOPIC,
            value=value if isinstance(value, bytes) else __import__("json").dumps(value).encode("utf-8"),
            key=payment_id,
            headers={
                "error_reason": str(exc),
                "error_type": "permanent",
                "original_topic": MAIN_TOPIC,
                "retry_count": str(retry_count),
            },
        )

    except Exception as exc:
        # Unexpected error -- treat as permanent to avoid infinite loops.
        log_dlq(DLQ_TOPIC, event_id, f"Unexpected: {exc}")
        log_error(f"Unexpected error processing payment {payment_id}", exc)

        _router_producer.produce(
            topic=DLQ_TOPIC,
            value=value if isinstance(value, bytes) else __import__("json").dumps(value).encode("utf-8"),
            key=payment_id,
            headers={
                "error_reason": f"Unexpected: {exc}",
                "error_type": "permanent",
                "original_topic": MAIN_TOPIC,
                "retry_count": str(retry_count),
            },
        )


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    global _router_producer

    log_info("=== Payment Requests Consumer (Main) ===")
    log_info("Routing: transient errors -> retry topic | permanent errors -> DLQ")

    _router_producer = BaseProducer()

    try:
        consumer = BaseConsumer(group_id=GROUP_ID)
        consumer.consume_loop(
            topics=[MAIN_TOPIC],
            handler_fn=handle_payment,
            max_messages=20,  # process up to 20 messages (originals + retries)
        )
    finally:
        if _router_producer:
            _router_producer.flush()


if __name__ == "__main__":
    main()
