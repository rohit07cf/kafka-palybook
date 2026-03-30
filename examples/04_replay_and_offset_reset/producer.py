"""Producer for Example 04 -- Replay and Offset Reset.

Creates the ``replay-events`` topic with 2 partitions and produces 15
timestamped events so that later consumers can demonstrate offset reset
and replay behaviour.
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

# ---------------------------------------------------------------------------
# Path setup -- allow running from the repository root
# ---------------------------------------------------------------------------
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from common.kafka_admin import create_topic, topic_exists
from common.logging_utils import log_info
from common.schemas import BaseEvent
from common.base_producer import BaseProducer

TOPIC = "replay-events"
NUM_PARTITIONS = 2
NUM_EVENTS = 15


def main() -> None:
    # ---- Ensure the topic exists ----
    if not topic_exists(TOPIC):
        create_topic(TOPIC, num_partitions=NUM_PARTITIONS, replication_factor=1)
    else:
        log_info(f"Topic '{TOPIC}' already exists, skipping creation.")

    # ---- Produce events ----
    with BaseProducer() as producer:
        for i in range(1, NUM_EVENTS + 1):
            event = BaseEvent(
                event_type="replay.data_point",
                payload={
                    "sequence": i,
                    "label": f"event-{i:03d}",
                    "produced_at": time.time(),
                },
            )
            # Distribute across partitions by using the sequence as a key.
            key = f"sensor-{(i % NUM_PARTITIONS) + 1}"
            producer.produce(TOPIC, value=event, key=key)

            log_info(
                f"Sent event {i}/{NUM_EVENTS}  key={key}  "
                f"event_id={event.event_id}"
            )
            # Small delay so timestamps are visibly different.
            time.sleep(0.3)

    log_info(f"Finished producing {NUM_EVENTS} events to '{TOPIC}'.")


if __name__ == "__main__":
    main()
