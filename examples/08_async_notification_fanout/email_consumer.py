"""
Example 08 -- Email Consumer
==============================
Subscribes to "user-registrations" as consumer group "email-service".

Simulates sending a welcome email for each new user registration.
Runs independently of the analytics and CRM consumers -- each group
receives every message.

Run:
    python email_consumer.py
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
GROUP_ID = "email-service"


def handle_message(
    key: str | None,
    value: Any,
    partition: int,
    offset: int,
    headers: list[tuple[str, bytes]] | None,
) -> None:
    """Simulate sending a welcome email for a new user registration."""
    if isinstance(value, dict):
        payload = value.get("payload", {})
        email = payload.get("email", "unknown")
        name = payload.get("name", "unknown")
        user_id = payload.get("user_id", "unknown")

        log_info(f"Sending welcome email to {email} (name={name}, user_id={user_id})")

        # Simulate email sending latency.
        time.sleep(0.1)
    else:
        log_info(f"  -> Unexpected message format: {value}")


def main() -> None:
    log_info(f"Starting email consumer | group_id={GROUP_ID} | topic={TOPIC}")
    log_info("Press Ctrl-C to stop.\n")

    consumer = BaseConsumer(group_id=GROUP_ID)
    consumer.consume_loop(
        topics=[TOPIC],
        handler_fn=handle_message,
    )


if __name__ == "__main__":
    main()
