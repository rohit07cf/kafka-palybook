"""Producer for Example 14 -- Work Queue Style Processing.

Creates the ``image-processing-tasks`` topic with 4 partitions and produces
15 image processing task events (resize_image, generate_thumbnail,
convert_format).  Each task is keyed by ``file_id`` so that all operations
for the same file land on the same partition.
"""

from __future__ import annotations

import random
import sys
import time
import uuid
from pathlib import Path

# ---------------------------------------------------------------------------
# Path setup -- allow running from the repository root
# ---------------------------------------------------------------------------
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from common.kafka_admin import create_topic, topic_exists
from common.logging_utils import log_info
from common.schemas import BaseEvent
from common.base_producer import BaseProducer

TOPIC = "image-processing-tasks"
NUM_PARTITIONS = 4
NUM_TASKS = 15

# Task definitions
OPERATIONS = [
    {
        "operation": "resize_image",
        "params": {"width": 1920, "height": 1080, "quality": 85},
    },
    {
        "operation": "generate_thumbnail",
        "params": {"width": 150, "height": 150, "format": "png"},
    },
    {
        "operation": "convert_format",
        "params": {"target_format": "webp", "quality": 90},
    },
]

IMAGE_EXTENSIONS = ["jpg", "png", "bmp", "tiff", "gif"]


def _make_task(task_number: int) -> tuple[str, BaseEvent]:
    """Create a task event and return (file_id, event)."""
    file_id = f"file-{uuid.uuid4().hex[:8]}"
    ext = random.choice(IMAGE_EXTENSIONS)
    op = random.choice(OPERATIONS)

    event = BaseEvent(
        event_type=f"image_task.{op['operation']}",
        payload={
            "task_number": task_number,
            "file_id": file_id,
            "operation": op["operation"],
            "source_url": f"https://cdn.example.com/uploads/{file_id}.{ext}",
            "params": op["params"],
        },
    )
    return file_id, event


def main() -> None:
    # ---- Ensure the topic exists ----
    if not topic_exists(TOPIC):
        create_topic(TOPIC, num_partitions=NUM_PARTITIONS, replication_factor=1)
    else:
        log_info(f"Topic '{TOPIC}' already exists, skipping creation.")

    # ---- Produce tasks ----
    with BaseProducer() as producer:
        for i in range(1, NUM_TASKS + 1):
            file_id, event = _make_task(i)

            producer.produce(TOPIC, value=event, key=file_id)

            log_info(
                f"Submitted task {i}/{NUM_TASKS}  "
                f"operation={event.payload['operation']}  "
                f"file_id={file_id}  "
                f"event_id={event.event_id}"
            )
            time.sleep(0.2)

    log_info(f"Finished submitting {NUM_TASKS} tasks to '{TOPIC}'.")


if __name__ == "__main__":
    main()
