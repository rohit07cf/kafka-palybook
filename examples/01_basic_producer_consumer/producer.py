"""
Example 01 -- Basic Producer
=============================
Publishes 10 `user_registered` events to the "basic-events" topic.

Each event carries a realistic payload (username, email, signup source).
No message key is set, so Kafka distributes messages round-robin across
the topic's 3 partitions.

Run:
    python producer.py
"""

import os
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
TOPIC = "basic-events"
NUM_PARTITIONS = 3
NUM_EVENTS = 10

# Realistic sample data for user signup events.
SAMPLE_USERS = [
    {"username": "alice",   "email": "alice@example.com",   "source": "web"},
    {"username": "bob",     "email": "bob@example.com",     "source": "mobile"},
    {"username": "carol",   "email": "carol@example.com",   "source": "api"},
    {"username": "dave",    "email": "dave@example.com",    "source": "web"},
    {"username": "eve",     "email": "eve@example.com",     "source": "mobile"},
    {"username": "frank",   "email": "frank@example.com",   "source": "web"},
    {"username": "grace",   "email": "grace@example.com",   "source": "api"},
    {"username": "heidi",   "email": "heidi@example.com",   "source": "mobile"},
    {"username": "ivan",    "email": "ivan@example.com",    "source": "web"},
    {"username": "judy",    "email": "judy@example.com",    "source": "api"},
]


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
    # 2. Produce events.
    # ------------------------------------------------------------------
    with BaseProducer() as producer:
        for i in range(NUM_EVENTS):
            user = SAMPLE_USERS[i % len(SAMPLE_USERS)]

            event = BaseEvent(
                event_type="user_registered",
                payload={
                    "username": user["username"],
                    "email": user["email"],
                    "signup_source": user["source"],
                    "user_index": i,
                },
            )

            log_info(
                f"Sending event {i + 1}/{NUM_EVENTS}: "
                f"user={user['username']} event_id={event.event_id}"
            )

            # No key -- round-robin across partitions.
            producer.produce(topic=TOPIC, value=event)

            # Small delay so the output is easy to follow.
            time.sleep(0.3)

    log_info("All events produced. Run consumer.py to read them.")


if __name__ == "__main__":
    main()
