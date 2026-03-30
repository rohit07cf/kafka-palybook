"""
Example 08 -- Analytics Consumer
===================================
Subscribes to "user-registrations" as consumer group "analytics-service".

Simulates recording signup metrics for each new user registration.
Runs independently of the email and CRM consumers -- each group
receives every message.

Run:
    python analytics_consumer.py
"""

import os
import sys
import time
from typing import Any

# ---------------------------------------------------------------------------
# Allow imports from the repo root so we can reach the `common` package.
# ---------------------------------------------------------------------------
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))

from common.base_consumer import BaseConsumer
from common.logging_utils import log_info

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
TOPIC = "user-registrations"
GROUP_ID = "analytics-service"


def handle_message(
    key: str | None,
    value: Any,
    partition: int,
    offset: int,
    headers: list[tuple[str, bytes]] | None,
) -> None:
    """Simulate recording signup analytics for a new user registration."""
    if isinstance(value, dict):
        payload = value.get("payload", {})
        user_id = payload.get("user_id", "unknown")
        signup_source = payload.get("signup_source", "unknown")

        log_info(
            f"Recording analytics for user {user_id} "
            f"(source={signup_source})"
        )

        # Simulate metrics recording latency.
        time.sleep(0.05)
    else:
        log_info(f"  -> Unexpected message format: {value}")


def main() -> None:
    log_info(f"Starting analytics consumer | group_id={GROUP_ID} | topic={TOPIC}")
    log_info("Press Ctrl-C to stop.\n")

    consumer = BaseConsumer(group_id=GROUP_ID)
    consumer.consume_loop(
        topics=[TOPIC],
        handler_fn=handle_message,
    )


if __name__ == "__main__":
    main()
