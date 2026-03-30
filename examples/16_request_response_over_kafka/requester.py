"""
Example 16 -- Requester (Credit Check Gateway)
================================================
Publishes 5 credit check requests to "credit-check-requests", each with a
unique correlation_id.  Then consumes from "credit-check-responses" and
matches responses by correlation_id.

This deliberately demonstrates a pattern that is usually an anti-pattern --
synchronous request-response over Kafka.  In most cases, HTTP/gRPC is
simpler and faster.

Run the responder first (in another terminal):
    python responder.py

Then run this script:
    python requester.py
"""

import json
import os
import sys
import time
import uuid

# ---------------------------------------------------------------------------
# Allow imports from the repo root so we can reach the `common` package.
# ---------------------------------------------------------------------------
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))

from common.kafka_admin import create_topic, topic_exists
from common.logging_utils import log_info, log_error
from common.schemas import BaseEvent
from common.base_producer import BaseProducer
from common.base_consumer import BaseConsumer

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
REQUEST_TOPIC = "credit-check-requests"
RESPONSE_TOPIC = "credit-check-responses"
NUM_PARTITIONS = 3
NUM_REQUESTS = 5
RESPONSE_TIMEOUT_SECONDS = 30  # How long to wait for all responses

# Sample applicants for credit check requests.
SAMPLE_APPLICANTS = [
    {"name": "Alice Johnson",  "ssn_last4": "1234", "loan_amount": 25000},
    {"name": "Bob Williams",   "ssn_last4": "5678", "loan_amount": 50000},
    {"name": "Carol Davis",    "ssn_last4": "9012", "loan_amount": 10000},
    {"name": "Dave Martinez",  "ssn_last4": "3456", "loan_amount": 75000},
    {"name": "Eve Thompson",   "ssn_last4": "7890", "loan_amount": 150000},
]


def ensure_topics() -> None:
    """Create request and response topics if they do not exist."""
    for topic in (REQUEST_TOPIC, RESPONSE_TOPIC):
        if not topic_exists(topic):
            log_info(f"Creating topic '{topic}' with {NUM_PARTITIONS} partitions...")
            create_topic(topic, num_partitions=NUM_PARTITIONS)
        else:
            log_info(f"Topic '{topic}' already exists.")


def send_requests(producer: BaseProducer) -> dict[str, dict]:
    """Publish credit check requests and return a dict of pending
    correlation_id -> request payload."""
    pending: dict[str, dict] = {}

    for i in range(NUM_REQUESTS):
        correlation_id = str(uuid.uuid4())
        applicant = SAMPLE_APPLICANTS[i % len(SAMPLE_APPLICANTS)]

        event = BaseEvent(
            event_type="credit_check_request",
            payload={
                "correlation_id": correlation_id,
                "applicant_name": applicant["name"],
                "ssn_last4": applicant["ssn_last4"],
                "loan_amount": applicant["loan_amount"],
            },
        )

        log_info(
            f"Sending request {i + 1}/{NUM_REQUESTS}: "
            f"applicant={applicant['name']} correlation_id={correlation_id}"
        )

        producer.produce(
            topic=REQUEST_TOPIC,
            value=event,
            key=correlation_id,
        )

        pending[correlation_id] = {
            "applicant_name": applicant["name"],
            "loan_amount": applicant["loan_amount"],
            "sent_at": time.time(),
        }

        time.sleep(0.3)

    return pending


def wait_for_responses(pending: dict[str, dict]) -> None:
    """Consume from the response topic and match responses by correlation_id.

    Stops when all pending requests are matched or the timeout expires.
    """
    matched: dict[str, dict] = {}
    start_time = time.time()

    log_info(
        f"Waiting for {len(pending)} responses "
        f"(timeout={RESPONSE_TIMEOUT_SECONDS}s)..."
    )

    # Use a unique group ID so each requester instance reads all responses.
    consumer = BaseConsumer(
        group_id=f"credit-check-requester-{uuid.uuid4().hex[:8]}",
    )

    def handle_response(
        key: str | None,
        value: object,
        partition: int,
        offset: int,
        headers: list[tuple[str, bytes]] | None,
    ) -> None:
        if not isinstance(value, dict):
            return

        correlation_id = value.get("payload", {}).get("correlation_id")
        if correlation_id is None:
            return

        if correlation_id in pending and correlation_id not in matched:
            request_info = pending[correlation_id]
            credit_score = value["payload"].get("credit_score")
            approved = value["payload"].get("approved")
            round_trip_ms = (time.time() - request_info["sent_at"]) * 1000

            matched[correlation_id] = {
                "credit_score": credit_score,
                "approved": approved,
                "round_trip_ms": round(round_trip_ms, 1),
            }

            log_info(
                f"MATCHED response: applicant={request_info['applicant_name']} | "
                f"loan=${request_info['loan_amount']:,} | "
                f"score={credit_score} | approved={approved} | "
                f"round_trip={round_trip_ms:.1f}ms | "
                f"correlation_id={correlation_id}"
            )

            if len(matched) >= len(pending):
                log_info("All responses received!")
                consumer.stop()

        # Check timeout inside handler.
        elapsed = time.time() - start_time
        if elapsed >= RESPONSE_TIMEOUT_SECONDS:
            log_error(
                f"Timeout after {RESPONSE_TIMEOUT_SECONDS}s -- "
                f"{len(pending) - len(matched)} responses still missing"
            )
            consumer.stop()

    consumer.consume_loop(
        topics=[RESPONSE_TOPIC],
        handler_fn=handle_response,
        poll_timeout=1.0,
    )

    # ---------------------------------------------------------------------------
    # Summary
    # ---------------------------------------------------------------------------
    print("\n" + "=" * 70)
    print("REQUEST-RESPONSE SUMMARY")
    print("=" * 70)

    for cid, req in pending.items():
        resp = matched.get(cid)
        if resp:
            status = f"score={resp['credit_score']} approved={resp['approved']} ({resp['round_trip_ms']}ms)"
        else:
            status = "NO RESPONSE (timed out)"
        print(f"  {req['applicant_name']:<20} loan=${req['loan_amount']:>8,}  -> {status}")

    print(f"\nMatched: {len(matched)}/{len(pending)}")
    print("=" * 70)


def main() -> None:
    ensure_topics()

    with BaseProducer() as producer:
        pending = send_requests(producer)

    wait_for_responses(pending)


if __name__ == "__main__":
    main()
