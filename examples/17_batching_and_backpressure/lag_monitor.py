"""Lag monitor for Example 17 -- Batching and Backpressure.

A standalone monitoring tool that checks consumer group lag by comparing
committed offsets against log-end offsets for each partition.  Run this
while the slow consumer is active to observe lag in real time.
"""

from __future__ import annotations

import signal
import sys
import time
from pathlib import Path
from typing import Any

# ---------------------------------------------------------------------------
# Path setup -- allow running from the repository root
# ---------------------------------------------------------------------------
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient

from common.config import BOOTSTRAP_SERVERS
from common.logging_utils import log_error, log_info

TOPIC = "high-throughput-events"
GROUP_ID = "slow-workers"
POLL_INTERVAL = 3.0  # seconds between lag checks


def get_topic_partitions(admin: AdminClient) -> list[int]:
    """Return a sorted list of partition IDs for the topic."""
    metadata = admin.list_topics(topic=TOPIC, timeout=10)
    topic_meta = metadata.topics.get(TOPIC)
    if topic_meta is None or topic_meta.error is not None:
        return []
    return sorted(topic_meta.partitions.keys())


def get_committed_offsets(consumer: Consumer, partitions: list[int]) -> dict[int, int | None]:
    """Return the committed offset for each partition (None if not committed)."""
    tps = [TopicPartition(TOPIC, p) for p in partitions]
    committed = consumer.committed(tps, timeout=10)
    result: dict[int, int | None] = {}
    for tp in committed:
        if tp.offset < 0:
            result[tp.partition] = None  # no committed offset
        else:
            result[tp.partition] = tp.offset
    return result


def get_high_watermarks(consumer: Consumer, partitions: list[int]) -> dict[int, int]:
    """Return the high-water mark (log-end offset) for each partition."""
    result: dict[int, int] = {}
    for p in partitions:
        tp = TopicPartition(TOPIC, p)
        try:
            _low, high = consumer.get_watermark_offsets(tp, timeout=5.0)
            result[p] = high
        except Exception as exc:
            log_error(f"Could not get watermark for partition {p}", exc)
            result[p] = -1
    return result


def print_lag_report(
    partitions: list[int],
    committed: dict[int, int | None],
    watermarks: dict[int, int],
) -> int:
    """Print per-partition lag and return total lag."""
    total_lag = 0
    log_info("=" * 60)
    log_info(f"  Lag report for group '{GROUP_ID}' on topic '{TOPIC}'")
    log_info(f"  {'Partition':<12} {'Committed':<12} {'Log-End':<12} {'Lag':<12}")
    log_info("  " + "-" * 48)

    for p in partitions:
        c = committed.get(p)
        hw = watermarks.get(p, -1)

        if c is None:
            lag_str = "N/A (no commit)"
            lag = hw  # effectively all messages are unconsumed
        else:
            lag = max(0, hw - c)
            lag_str = str(lag)

        total_lag += lag if lag > 0 else 0

        c_str = str(c) if c is not None else "-"
        hw_str = str(hw) if hw >= 0 else "?"
        log_info(f"  {p:<12} {c_str:<12} {hw_str:<12} {lag_str:<12}")

    log_info("  " + "-" * 48)
    log_info(f"  Total lag: {total_lag}")
    if total_lag > 50:
        log_info("  WARNING: High total lag -- consumer is significantly behind!")
    elif total_lag > 0:
        log_info("  Consumer is behind but within normal range.")
    else:
        log_info("  Consumer is fully caught up.")
    log_info("=" * 60)
    return total_lag


def main() -> None:
    log_info(f"Lag monitor for group '{GROUP_ID}' on topic '{TOPIC}'")
    log_info(f"Polling every {POLL_INTERVAL}s. Press Ctrl+C to stop.\n")

    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})

    # Create a lightweight consumer just for offset queries (not consuming).
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": GROUP_ID,
        "enable.auto.commit": "false",
    })

    running = True

    def signal_handler(signum: int, frame: Any) -> None:
        nonlocal running
        log_info(f"Received signal {signum}, stopping monitor...")
        running = False

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    try:
        while running:
            partitions = get_topic_partitions(admin)
            if not partitions:
                log_info(f"Topic '{TOPIC}' not found or has no partitions. Retrying...")
                time.sleep(POLL_INTERVAL)
                continue

            committed = get_committed_offsets(consumer, partitions)
            watermarks = get_high_watermarks(consumer, partitions)

            print_lag_report(partitions, committed, watermarks)

            time.sleep(POLL_INTERVAL)

    finally:
        consumer.close()
        log_info("Lag monitor stopped.")


if __name__ == "__main__":
    main()
