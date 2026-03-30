"""
Example 16 -- Responder (Credit Check Service)
================================================
Consumes credit check requests from "credit-check-requests", simulates
processing time, generates a random credit score, and publishes the result
to "credit-check-responses" with the same correlation_id as the message key.

Run this first, then run requester.py in another terminal:
    python responder.py
"""

import os
import random
import sys
import time

# ---------------------------------------------------------------------------
# Allow imports from the repo root so we can reach the `common` package.
# ---------------------------------------------------------------------------
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))

from common.base_consumer import BaseConsumer
from common.base_producer import BaseProducer
from common.logging_utils import log_info, log_error
from common.schemas import BaseEvent

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
REQUEST_TOPIC = "credit-check-requests"
RESPONSE_TOPIC = "credit-check-responses"
GROUP_ID = "credit-check-service"

# Processing simulation parameters.
MIN_PROCESSING_TIME = 0.5  # seconds
MAX_PROCESSING_TIME = 2.0  # seconds
CREDIT_SCORE_MIN = 300
CREDIT_SCORE_MAX = 850
APPROVAL_THRESHOLD = 620

# Shared producer instance for publishing responses.
_producer: BaseProducer | None = None


def get_producer() -> BaseProducer:
    """Lazily initialize the shared producer."""
    global _producer
    if _producer is None:
        _producer = BaseProducer()
    return _producer


def process_credit_check(applicant_name: str, ssn_last4: str, loan_amount: int) -> dict:
    """Simulate a credit check.

    Returns a dict with credit_score and approved fields.
    """
    # Simulate variable processing time (database lookup, bureau API call, etc.).
    processing_time = random.uniform(MIN_PROCESSING_TIME, MAX_PROCESSING_TIME)
    log_info(
        f"Processing credit check for {applicant_name} "
        f"(simulated delay: {processing_time:.1f}s)..."
    )
    time.sleep(processing_time)

    # Generate a random credit score.
    credit_score = random.randint(CREDIT_SCORE_MIN, CREDIT_SCORE_MAX)

    # Simple approval logic: score must be above threshold and loan amount
    # must be reasonable relative to score.
    max_loan_for_score = (credit_score - CREDIT_SCORE_MIN) * 500
    approved = credit_score >= APPROVAL_THRESHOLD and loan_amount <= max_loan_for_score

    return {
        "credit_score": credit_score,
        "approved": approved,
        "max_approved_amount": max_loan_for_score if approved else 0,
    }


def handle_request(
    key: str | None,
    value: object,
    partition: int,
    offset: int,
    headers: list[tuple[str, bytes]] | None,
) -> None:
    """Handle an incoming credit check request."""
    if not isinstance(value, dict):
        log_error(f"Unexpected message format: {value}")
        return

    payload = value.get("payload", {})
    correlation_id = payload.get("correlation_id")
    applicant_name = payload.get("applicant_name", "Unknown")
    ssn_last4 = payload.get("ssn_last4", "0000")
    loan_amount = payload.get("loan_amount", 0)

    if not correlation_id:
        log_error("Request missing correlation_id, skipping.")
        return

    log_info(
        f"Received credit check request: applicant={applicant_name} "
        f"loan=${loan_amount:,} correlation_id={correlation_id}"
    )

    # Process the credit check (simulates latency).
    result = process_credit_check(applicant_name, ssn_last4, loan_amount)

    # Build the response event.
    response_event = BaseEvent(
        event_type="credit_check_response",
        payload={
            "correlation_id": correlation_id,
            "applicant_name": applicant_name,
            "credit_score": result["credit_score"],
            "approved": result["approved"],
            "max_approved_amount": result["max_approved_amount"],
            "loan_amount_requested": loan_amount,
        },
    )

    # Publish the response with correlation_id as the key.
    producer = get_producer()
    producer.produce(
        topic=RESPONSE_TOPIC,
        value=response_event,
        key=correlation_id,
    )
    producer.flush(timeout=5.0)

    log_info(
        f"Response sent: applicant={applicant_name} | "
        f"score={result['credit_score']} | approved={result['approved']} | "
        f"correlation_id={correlation_id}"
    )


def main() -> None:
    log_info(f"Starting credit check responder | group_id={GROUP_ID}")
    log_info(f"Consuming from: {REQUEST_TOPIC}")
    log_info(f"Publishing to:  {RESPONSE_TOPIC}")
    log_info("Press Ctrl-C to stop.\n")

    consumer = BaseConsumer(group_id=GROUP_ID)

    try:
        consumer.consume_loop(
            topics=[REQUEST_TOPIC],
            handler_fn=handle_request,
        )
    finally:
        # Flush any remaining messages in the producer.
        if _producer is not None:
            _producer.flush()


if __name__ == "__main__":
    main()
