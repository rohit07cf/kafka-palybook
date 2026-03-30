"""
Example 08 -- CRM Consumer
=============================
Subscribes to "user-registrations" as consumer group "crm-sync".

Simulates syncing each new user profile to an external CRM system.
Runs independently of the email and analytics consumers -- each group
receives every message.

Run:
    python crm_consumer.py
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
GROUP_ID = "crm-sync"


def handle_message(
    key: str | None,
    value: Any,
    partition: int,
    offset: int,
    headers: list[tuple[str, bytes]] | None,
) -> None:
    """Simulate syncing a new user to the CRM system."""
    if isinstance(value, dict):
        payload = value.get("payload", {})
        user_id = payload.get("user_id", "unknown")
        name = payload.get("name", "unknown")
        email = payload.get("email", "unknown")

        log_info(
            f"Syncing user {user_id} to CRM "
            f"(name={name}, email={email})"
        )

        # Simulate CRM API call latency (slower than other services).
        time.sleep(0.2)
    else:
        log_info(f"  -> Unexpected message format: {value}")


def main() -> None:
    log_info(f"Starting CRM consumer | group_id={GROUP_ID} | topic={TOPIC}")
    log_info("Press Ctrl-C to stop.\n")

    consumer = BaseConsumer(group_id=GROUP_ID)
    consumer.consume_loop(
        topics=[TOPIC],
        handler_fn=handle_message,
    )


if __name__ == "__main__":
    main()
