"""Producer for Example 17 -- Batching and Backpressure.

Creates the ``high-throughput-events`` topic with 4 partitions and produces
100 events as fast as possible, simulating a burst of high-throughput
traffic that will outpace the slow consumer.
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

TOPIC = "high-throughput-events"
NUM_PARTITIONS = 4
NUM_EVENTS = 100


def main() -> None:
    # ---- Ensure the topic exists ----
    if not topic_exists(TOPIC):
        create_topic(TOPIC, num_partitions=NUM_PARTITIONS, replication_factor=1)
    else:
        log_info(f"Topic '{TOPIC}' already exists, skipping creation.")

    # ---- Produce events as fast as possible ----
    log_info(f"Producing {NUM_EVENTS} events to '{TOPIC}' as fast as possible...")

    start_time = time.time()

    with BaseProducer() as producer:
        for i in range(1, NUM_EVENTS + 1):
            event = BaseEvent(
                event_type="throughput.burst_event",
                payload={
                    "sequence": i,
                    "batch_id": f"batch-{int(start_time)}",
                    "produced_at": time.time(),
                },
            )
            # Distribute across all partitions using a rotating key.
            key = f"source-{(i % NUM_PARTITIONS) + 1}"
            producer.produce(TOPIC, value=event, key=key)

            # Log progress every 10 messages to avoid flooding the console.
            if i % 10 == 0:
                elapsed = time.time() - start_time
                rate = i / elapsed if elapsed > 0 else float("inf")
                log_info(
                    f"Produced {i}/{NUM_EVENTS} events  "
                    f"rate={rate:.1f} msgs/sec"
                )

    elapsed = time.time() - start_time
    rate = NUM_EVENTS / elapsed if elapsed > 0 else float("inf")
    log_info(
        f"Finished producing {NUM_EVENTS} events to '{TOPIC}' "
        f"in {elapsed:.2f}s  ({rate:.1f} msgs/sec)"
    )


if __name__ == "__main__":
    main()
