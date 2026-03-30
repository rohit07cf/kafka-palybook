"""
Example 01 -- Basic Consumer
==============================
Subscribes to the "basic-events" topic and prints every message it receives.

Uses manual offset commits (at-least-once semantics).  Shuts down gracefully
on Ctrl-C (SIGINT) or SIGTERM.

Run:
    python consumer.py
"""

import json
import os
import sys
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
TOPIC = "basic-events"
GROUP_ID = "basic-consumer-group"


def handle_message(
    key: str | None,
    value: Any,
    partition: int,
    offset: int,
    headers: list[tuple[str, bytes]] | None,
) -> None:
    """Process a single consumed message.

    The BaseConsumer already logs topic/partition/offset/key/event_id via
    ``log_consumed``.  Here we print the full payload so the user can see
    the event contents.
    """
    if isinstance(value, dict):
        event_type = value.get("event_type", "unknown")
        event_id = value.get("event_id", "n/a")
        payload = value.get("payload", {})

        log_info(
            f"  -> event_type={event_type} | event_id={event_id} | "
            f"partition={partition} | offset={offset} | key={key}"
        )
        log_info(f"     payload={json.dumps(payload, indent=2)}")
    else:
        # Fallback for non-JSON messages.
        log_info(f"  -> raw value: {value}")


def main() -> None:
    log_info(f"Starting consumer | group_id={GROUP_ID} | topic={TOPIC}")
    log_info("Press Ctrl-C to stop.\n")

    consumer = BaseConsumer(group_id=GROUP_ID)
    consumer.consume_loop(
        topics=[TOPIC],
        handler_fn=handle_message,
    )


if __name__ == "__main__":
    main()
