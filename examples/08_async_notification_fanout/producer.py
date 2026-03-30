"""
Example 08 -- Async Notification Fan-Out Producer
===================================================
Publishes 8 `user_registered` events to the "user-registrations" topic.

Each event carries user details (name, email, signup source) and uses
`user_id` as the message key so that events for the same user always
land on the same partition.

Three independent consumer groups (email, analytics, CRM) will each
receive all 8 events.

Run:
    python producer.py
"""

import os
import sys
import time
import uuid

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
TOPIC = "user-registrations"
NUM_PARTITIONS = 3
NUM_EVENTS = 8

# Realistic sample data for user registration events.
SAMPLE_USERS = [
    {"user_id": "usr-1001", "name": "Alice Johnson",  "email": "alice@example.com",   "source": "web"},
    {"user_id": "usr-1002", "name": "Bob Martinez",   "email": "bob@example.com",     "source": "mobile"},
    {"user_id": "usr-1003", "name": "Carol Chen",     "email": "carol@example.com",   "source": "api"},
    {"user_id": "usr-1004", "name": "Dave Wilson",    "email": "dave@example.com",    "source": "web"},
    {"user_id": "usr-1005", "name": "Eve Nakamura",   "email": "eve@example.com",     "source": "mobile"},
    {"user_id": "usr-1006", "name": "Frank Okafor",   "email": "frank@example.com",   "source": "web"},
    {"user_id": "usr-1007", "name": "Grace Kim",      "email": "grace@example.com",   "source": "api"},
    {"user_id": "usr-1008", "name": "Heidi Rossi",    "email": "heidi@example.com",   "source": "mobile"},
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
    # 2. Produce user_registered events.
    # ------------------------------------------------------------------
    with BaseProducer() as producer:
        for i in range(NUM_EVENTS):
            user = SAMPLE_USERS[i]

            event = BaseEvent(
                event_type="user_registered",
                payload={
                    "user_id": user["user_id"],
                    "name": user["name"],
                    "email": user["email"],
                    "signup_source": user["source"],
                    "registration_id": str(uuid.uuid4()),
                },
            )

            log_info(
                f"Sending event {i + 1}/{NUM_EVENTS}: "
                f"user_id={user['user_id']} name={user['name']} "
                f"event_id={event.event_id}"
            )

            # Key by user_id so all events for the same user land on the
            # same partition, preserving per-user ordering.
            producer.produce(topic=TOPIC, value=event, key=user["user_id"])

            # Small delay so the output is easy to follow.
            time.sleep(0.3)

    log_info(
        f"All {NUM_EVENTS} events produced to '{TOPIC}'. "
        "Run email_consumer.py, analytics_consumer.py, and crm_consumer.py to consume them."
    )


if __name__ == "__main__":
    main()
