"""Consumer for Example 03: Consumer Groups and Parallelism.

Each instance joins the same consumer group ('task-workers') and receives a
subset of partitions from the 'task-events' topic. Run multiple instances with
different --worker-id values to observe partition distribution.

Usage:
    # Terminal 1
    python examples/03_consumer_groups_and_parallelism/consumer.py --worker-id worker-1

    # Terminal 2
    python examples/03_consumer_groups_and_parallelism/consumer.py --worker-id worker-2

    # Terminal 3 (optional -- triggers another rebalance)
    python examples/03_consumer_groups_and_parallelism/consumer.py --worker-id worker-3
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path
from typing import Any

# ---------------------------------------------------------------------------
# Allow imports from the project root.
# ---------------------------------------------------------------------------
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from common.base_consumer import BaseConsumer
from common.logging_utils import log_info

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
TOPIC = "task-events"
GROUP_ID = "task-workers"


def on_assign(consumer: Any, partitions: list[Any], worker_id: str) -> None:
    """Callback invoked when partitions are assigned after a rebalance."""
    assigned = [f"P{p.partition}" for p in partitions]
    log_info(
        f"[{worker_id}] Partitions ASSIGNED: {', '.join(assigned)} "
        f"(total: {len(partitions)})"
    )


def on_revoke(consumer: Any, partitions: list[Any], worker_id: str) -> None:
    """Callback invoked when partitions are revoked during a rebalance."""
    revoked = [f"P{p.partition}" for p in partitions]
    log_info(
        f"[{worker_id}] Partitions REVOKED: {', '.join(revoked)} "
        f"(total: {len(partitions)})"
    )


def build_handler(worker_id: str):
    """Return a message handler that includes the worker identity in output."""

    def handle_message(
        key: str | None,
        value: Any,
        partition: int,
        offset: int,
        headers: list[tuple[str, bytes]] | None,
    ) -> None:
        payload = value.get("payload", {}) if isinstance(value, dict) else {}
        task_number = payload.get("task_number", "?")
        task_type = payload.get("task_type", "?")
        priority = payload.get("priority", "?")

        log_info(
            f"[{worker_id}] Processing task #{task_number}: "
            f"type={task_type} priority={priority} key={key} "
            f"partition={partition} offset={offset}"
        )

        # Simulate work with a small delay.
        time.sleep(0.3)

    return handle_message


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Task worker consumer for Example 03.",
    )
    parser.add_argument(
        "--worker-id",
        required=True,
        help="Unique identifier for this worker instance (e.g., worker-1).",
    )
    parser.add_argument(
        "--max-messages",
        type=int,
        default=None,
        help="Stop after processing N messages (default: run forever).",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    worker_id: str = args.worker_id

    log_info(f"Starting {worker_id} in consumer group '{GROUP_ID}'...")

    consumer = BaseConsumer(
        group_id=GROUP_ID,
        config_overrides={"client.id": worker_id},
    )

    # Access the underlying confluent_kafka Consumer to register rebalance
    # callbacks so we can log partition assignment changes.
    raw_consumer = consumer._consumer
    raw_consumer.subscribe(
        [TOPIC],
        on_assign=lambda c, ps: on_assign(c, ps, worker_id),
        on_revoke=lambda c, ps: on_revoke(c, ps, worker_id),
    )
    log_info(f"[{worker_id}] Subscribed to '{TOPIC}', waiting for assignment...")

    # Use consume_loop for message processing. Since we already called
    # subscribe with callbacks above, we override the internal subscribe by
    # re-subscribing inside consume_loop -- BaseConsumer.subscribe will
    # refresh the subscription, but our callbacks still fire because
    # confluent_kafka retains the latest subscribe call's callbacks.
    handler = build_handler(worker_id)

    consumer.consume_loop(
        topics=[TOPIC],
        handler_fn=handler,
        max_messages=args.max_messages,
    )


if __name__ == "__main__":
    main()
