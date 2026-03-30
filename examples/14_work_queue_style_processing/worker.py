"""Worker consumer for Example 14 -- Work Queue Style Processing.

Joins the ``image-workers`` consumer group and processes image tasks from
the ``image-processing-tasks`` topic.  Each worker instance is identified
by a ``--worker-id`` argument.  Processing is simulated with a random sleep
(0.5--2 s) to mimic real image manipulation work.

Run multiple instances in separate terminals to see how Kafka distributes
partitions across workers:

    python examples/14_work_queue_style_processing/worker.py --worker-id 1
    python examples/14_work_queue_style_processing/worker.py --worker-id 2
    python examples/14_work_queue_style_processing/worker.py --worker-id 3
"""

from __future__ import annotations

import argparse
import random
import sys
import time
from pathlib import Path
from typing import Any

# ---------------------------------------------------------------------------
# Path setup -- allow running from the repository root
# ---------------------------------------------------------------------------
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from common.base_consumer import BaseConsumer
from common.logging_utils import log_info

TOPIC = "image-processing-tasks"
GROUP_ID = "image-workers"

# Simulated processing time range (seconds).
MIN_PROCESSING_TIME = 0.5
MAX_PROCESSING_TIME = 2.0


def make_handler(worker_id: str):
    """Return a message handler closure bound to the given worker_id."""

    def handle_message(
        key: str | None,
        value: Any,
        partition: int,
        offset: int,
        headers: list[tuple[str, bytes]] | None,
    ) -> None:
        """Process a single image task."""
        payload = value.get("payload", {}) if isinstance(value, dict) else {}
        operation = payload.get("operation", "unknown")
        file_id = payload.get("file_id", "unknown")
        source_url = payload.get("source_url", "")
        task_number = payload.get("task_number", "?")

        log_info(
            f"[Worker {worker_id}] START  task={task_number}  "
            f"operation={operation}  file_id={file_id}  "
            f"partition={partition}  offset={offset}"
        )

        # Simulate processing time.
        processing_time = random.uniform(MIN_PROCESSING_TIME, MAX_PROCESSING_TIME)
        time.sleep(processing_time)

        log_info(
            f"[Worker {worker_id}] COMPLETE  task={task_number}  "
            f"operation={operation}  file_id={file_id}  "
            f"duration={processing_time:.2f}s  "
            f"partition={partition}  offset={offset}"
        )

    return handle_message


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Image processing worker consumer"
    )
    parser.add_argument(
        "--worker-id",
        required=True,
        help="Unique identifier for this worker instance (e.g., 1, 2, 3)",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    worker_id = args.worker_id

    log_info(f"Starting worker {worker_id}  group={GROUP_ID}  topic={TOPIC}")
    log_info(
        f"Processing time range: {MIN_PROCESSING_TIME}--{MAX_PROCESSING_TIME}s"
    )
    log_info("Press Ctrl+C to stop.\n")

    consumer = BaseConsumer(group_id=GROUP_ID)
    consumer.consume_loop(
        topics=[TOPIC],
        handler_fn=make_handler(worker_id),
    )


if __name__ == "__main__":
    main()
