"""Producer for Example 03: Consumer Groups and Parallelism.

Creates the 'task-events' topic with 4 partitions and publishes 20 task
events using various keys so that messages are distributed across partitions.
"""

from __future__ import annotations

import sys
from pathlib import Path

# ---------------------------------------------------------------------------
# Allow imports from the project root.
# ---------------------------------------------------------------------------
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import random

from common.kafka_admin import create_topic, topic_exists
from common.base_producer import BaseProducer
from common.logging_utils import log_info
from common.schemas import BaseEvent

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
TOPIC = "task-events"
NUM_PARTITIONS = 4
NUM_MESSAGES = 20

TASK_TYPES = ["send-email", "generate-report", "resize-image", "sync-data"]
USER_IDS = [f"user-{i}" for i in range(1, 7)]


def main() -> None:
    # Ensure topic exists with the desired partition count.
    if not topic_exists(TOPIC):
        create_topic(TOPIC, num_partitions=NUM_PARTITIONS, replication_factor=1)
    else:
        log_info(f"Topic '{TOPIC}' already exists, skipping creation.")

    with BaseProducer() as producer:
        for i in range(1, NUM_MESSAGES + 1):
            user_id = random.choice(USER_IDS)
            task_type = random.choice(TASK_TYPES)

            event = BaseEvent(
                event_type="task.created",
                payload={
                    "task_number": i,
                    "task_type": task_type,
                    "user_id": user_id,
                    "priority": random.choice(["low", "medium", "high"]),
                },
            )

            # Use user_id as the key so all tasks for the same user go to
            # the same partition (and therefore the same worker).
            producer.produce(TOPIC, value=event, key=user_id)
            log_info(
                f"Sent task {i}/{NUM_MESSAGES}: type={task_type} key={user_id}"
            )

    log_info(f"All {NUM_MESSAGES} task events produced to '{TOPIC}'.")


if __name__ == "__main__":
    main()
