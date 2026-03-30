"""
Example 09 -- Clickstream Producer
====================================
Generates 50 ``page_viewed`` events rapidly, simulating browser clickstream
data.  Each event is keyed by ``page_url`` so that all views for the same
page land on the same Kafka partition, enabling single-consumer aggregation.

Run:
    python producer.py
"""

import os
import random
import sys
import time

# ---------------------------------------------------------------------------
# Allow imports from the repo root so we can reach the `common` package.
# ---------------------------------------------------------------------------
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))

from common.kafka_admin import create_topic, topic_exists
from common.logging_utils import log_info
from common.schemas import BaseEvent
from common.base_producer import BaseProducer

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
TOPIC = "page-views"
NUM_PARTITIONS = 4
NUM_EVENTS = 50

# Pool of page URLs to simulate clickstream across a small site.
PAGE_URLS = [
    "/home",
    "/products",
    "/products/widget-pro",
    "/about",
    "/checkout",
]

# Simulated user pool.
USER_IDS = [f"user-{i:03d}" for i in range(1, 21)]


def main() -> None:
    # ------------------------------------------------------------------
    # 1. Ensure the topic exists.
    # ------------------------------------------------------------------
    if not topic_exists(TOPIC):
        log_info(f"Creating topic '{TOPIC}' with {NUM_PARTITIONS} partitions...")
        create_topic(TOPIC, num_partitions=NUM_PARTITIONS)
    else:
        log_info(f"Topic '{TOPIC}' already exists.")

    # ------------------------------------------------------------------
    # 2. Produce page-view events rapidly.
    # ------------------------------------------------------------------
    with BaseProducer() as producer:
        for i in range(NUM_EVENTS):
            page_url = random.choice(PAGE_URLS)
            user_id = random.choice(USER_IDS)
            timestamp = time.time()

            event = BaseEvent(
                event_type="page_viewed",
                payload={
                    "user_id": user_id,
                    "page_url": page_url,
                    "timestamp": timestamp,
                },
            )

            log_info(
                f"Sending event {i + 1}/{NUM_EVENTS}: "
                f"user={user_id} page={page_url} event_id={event.event_id}"
            )

            # Key by page URL so all views for the same page go to the
            # same partition.
            producer.produce(topic=TOPIC, value=event, key=page_url)

            # Tiny delay to spread events across a few seconds, making
            # window behaviour visible in the consumer.
            time.sleep(0.05)

    log_info("All page-view events produced. Run consumer.py to aggregate them.")


if __name__ == "__main__":
    main()
