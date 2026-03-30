"""Normal consumer for Example 04 -- Replay and Offset Reset.

Consumes from ``replay-events`` using manual commit and the consumer
group ``replay-consumer-group``.  After running this consumer once,
the committed offsets will point to the end of the topic.  Running it
again will yield no new messages (until the producer writes more).

This is the *baseline* that contrasts with ``replay_consumer.py``.
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

# ---------------------------------------------------------------------------
# Path setup
# ---------------------------------------------------------------------------
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from common.base_consumer import BaseConsumer
from common.logging_utils import log_info

TOPIC = "replay-events"
GROUP_ID = "replay-consumer-group"


def handle_message(
    key: str | None,
    value: Any,
    partition: int,
    offset: int,
    headers: list[tuple[str, bytes]] | None,
) -> None:
    """Process each consumed message."""
    payload = value.get("payload", {}) if isinstance(value, dict) else {}
    log_info(
        f"[NORMAL] partition={partition}  offset={offset}  key={key}  "
        f"sequence={payload.get('sequence', '?')}  "
        f"label={payload.get('label', '?')}"
    )


def main() -> None:
    log_info(f"Starting normal consumer  group={GROUP_ID}  topic={TOPIC}")
    log_info("This consumer commits offsets after each message.")
    log_info("Press Ctrl+C to stop.\n")

    consumer = BaseConsumer(group_id=GROUP_ID)
    consumer.consume_loop(topics=[TOPIC], handler_fn=handle_message)


if __name__ == "__main__":
    main()
