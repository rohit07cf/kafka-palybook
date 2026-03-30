"""
Example 15 -- Compacted Topic Producer
=======================================
Publishes multiple profile updates for the same user keys to the
"user-profiles" topic, simulating how a compacted topic accumulates
state over time.

Five users each receive 3 updates (initial profile, name change,
email/address change) for a total of 15 events.  The message key is
always the user_id so that all updates for one user land on the same
partition -- a requirement for correct log compaction.

Note: In a real deployment you would create the topic with
``cleanup.policy=compact``.  For this demo we simulate the concept
by producing multiple values per key and letting the consumer keep
only the latest.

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

from common.base_producer import BaseProducer
from common.kafka_admin import create_topic, topic_exists
from common.logging_utils import log_info
from common.schemas import BaseEvent

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
TOPIC = "user-profiles"
NUM_PARTITIONS = 3

# ---------------------------------------------------------------------------
# Sample profile update sequences.  Each user has 3 updates that reflect
# realistic mutations: initial creation, then field-level changes.
# ---------------------------------------------------------------------------
PROFILE_UPDATES: list[tuple[str, dict]] = [
    # ---- user-001: Alice ----
    ("user-001", {
        "version": 1,
        "name": "Alice Smith",
        "email": "alice@example.com",
        "address": "123 Main St",
        "change": "initial_profile",
    }),
    ("user-002", {
        "version": 1,
        "name": "Bob Johnson",
        "email": "bob@example.com",
        "address": "456 Oak Ave",
        "change": "initial_profile",
    }),
    ("user-003", {
        "version": 1,
        "name": "Carol Williams",
        "email": "carol@example.com",
        "address": "789 Pine Rd",
        "change": "initial_profile",
    }),
    ("user-004", {
        "version": 1,
        "name": "Dave Brown",
        "email": "dave@example.com",
        "address": "321 Elm St",
        "change": "initial_profile",
    }),
    ("user-005", {
        "version": 1,
        "name": "Eve Davis",
        "email": "eve@example.com",
        "address": "654 Birch Ln",
        "change": "initial_profile",
    }),

    # ---- Round 2: name changes ----
    ("user-001", {
        "version": 2,
        "name": "Alice Johnson",
        "email": "alice@example.com",
        "address": "123 Main St",
        "change": "name_change",
    }),
    ("user-002", {
        "version": 2,
        "name": "Robert Johnson",
        "email": "bob@example.com",
        "address": "456 Oak Ave",
        "change": "name_change",
    }),
    ("user-003", {
        "version": 2,
        "name": "Carol Williams-Lee",
        "email": "carol@example.com",
        "address": "789 Pine Rd",
        "change": "name_change",
    }),
    ("user-004", {
        "version": 2,
        "name": "David Brown",
        "email": "dave@example.com",
        "address": "321 Elm St",
        "change": "name_change",
    }),
    ("user-005", {
        "version": 2,
        "name": "Eve Davis-Miller",
        "email": "eve@example.com",
        "address": "654 Birch Ln",
        "change": "name_change",
    }),

    # ---- Round 3: email or address changes ----
    ("user-001", {
        "version": 3,
        "name": "Alice Johnson",
        "email": "alice.johnson@newdomain.com",
        "address": "123 Main St",
        "change": "email_change",
    }),
    ("user-002", {
        "version": 3,
        "name": "Robert Johnson",
        "email": "bob@example.com",
        "address": "999 Maple Dr",
        "change": "address_change",
    }),
    ("user-003", {
        "version": 3,
        "name": "Carol Williams-Lee",
        "email": "carol.lee@newdomain.com",
        "address": "789 Pine Rd",
        "change": "email_change",
    }),
    ("user-004", {
        "version": 3,
        "name": "David Brown",
        "email": "dave@example.com",
        "address": "555 Cedar Ct",
        "change": "address_change",
    }),
    ("user-005", {
        "version": 3,
        "name": "Eve Davis-Miller",
        "email": "eve.miller@newdomain.com",
        "address": "654 Birch Ln",
        "change": "email_change",
    }),
]


def main() -> None:
    # ------------------------------------------------------------------
    # 1. Ensure the topic exists.
    # ------------------------------------------------------------------
    if not topic_exists(TOPIC):
        log_info(f"Creating topic '{TOPIC}' with {NUM_PARTITIONS} partitions...")
        # In production you would pass config={"cleanup.policy": "compact"}.
        # For this demo we use default settings to keep broker setup simple.
        create_topic(TOPIC, num_partitions=NUM_PARTITIONS)
    else:
        log_info(f"Topic '{TOPIC}' already exists.")

    # ------------------------------------------------------------------
    # 2. Produce profile update events.
    # ------------------------------------------------------------------
    total = len(PROFILE_UPDATES)
    with BaseProducer() as producer:
        for i, (user_id, profile) in enumerate(PROFILE_UPDATES, start=1):
            event = BaseEvent(
                event_type="profile_updated",
                payload=profile,
            )

            log_info(
                f"Sending update {i}/{total}: "
                f"key={user_id} | change={profile['change']} | "
                f"version={profile['version']} | event_id={event.event_id}"
            )

            producer.produce(topic=TOPIC, value=event, key=user_id)

            # Small delay so the output is easy to follow.
            time.sleep(0.2)

    log_info(
        f"All {total} profile updates produced to '{TOPIC}'. "
        f"Run consumer.py or state_rebuilder.py to read them."
    )


if __name__ == "__main__":
    main()
