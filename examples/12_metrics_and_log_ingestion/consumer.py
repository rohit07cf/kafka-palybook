"""Consumer that simulates batch indexing of metric events.

Collects messages in batches of 10, then "indexes" them by printing a
summary with per-metric-type counts and average values. Logs throughput
after finishing.

Consumer group: metrics-indexer
"""

from __future__ import annotations

import sys
import time
from collections import defaultdict
from pathlib import Path
from typing import Any

# ---------------------------------------------------------------------------
# Path setup so we can import the common package from the repo root.
# ---------------------------------------------------------------------------
REPO_ROOT = str(Path(__file__).resolve().parents[2])
sys.path.insert(0, REPO_ROOT)

from common.base_consumer import BaseConsumer
from common.logging_utils import log_info

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
TOPIC = "app-metrics"
GROUP_ID = "metrics-indexer"
BATCH_SIZE = 10
MAX_MESSAGES = 30  # match the producer's event count

# ---------------------------------------------------------------------------
# Batch buffer
# ---------------------------------------------------------------------------

_batch: list[dict[str, Any]] = []
_total_processed: int = 0
_start_time: float | None = None


def _index_batch(batch: list[dict[str, Any]]) -> None:
    """Simulate batch indexing by printing a summary of the batch.

    Groups metrics by type and computes count and average value for each.
    """
    log_info(f"--- Indexing batch of {len(batch)} metrics ---")

    # Group by metric_name.
    by_metric: dict[str, list[float]] = defaultdict(list)
    services_seen: set[str] = set()

    for record in batch:
        payload = record.get("payload", {})
        metric_name = payload.get("metric_name", "unknown")
        value = payload.get("value", 0)
        service = payload.get("service_name", "unknown")
        by_metric[metric_name].append(value)
        services_seen.add(service)

    for metric_name, values in sorted(by_metric.items()):
        avg = sum(values) / len(values)
        log_info(
            f"  {metric_name}: count={len(values)}, "
            f"avg={avg:.2f}, min={min(values):.2f}, max={max(values):.2f}"
        )

    log_info(f"  Services in batch: {', '.join(sorted(services_seen))}")
    log_info(f"--- Batch indexed ---")


# ---------------------------------------------------------------------------
# Message handler
# ---------------------------------------------------------------------------


def handle_metric(
    key: str | None,
    value: Any,
    partition: int,
    offset: int,
    headers: list[tuple[str, bytes]] | None,
) -> None:
    """Collect metrics into a batch and index when the batch is full."""
    global _batch, _total_processed, _start_time

    if _start_time is None:
        _start_time = time.time()

    if not isinstance(value, dict):
        log_info(f"Skipping non-dict message from partition={partition} offset={offset}")
        return

    _batch.append(value)
    _total_processed += 1

    if len(_batch) >= BATCH_SIZE:
        _index_batch(_batch)
        _batch = []


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    global _batch, _start_time

    log_info("=== Metrics Indexer Consumer (Batch Mode) ===")
    log_info(f"Consumer group: {GROUP_ID}")
    log_info(f"Batch size: {BATCH_SIZE}")

    consumer = BaseConsumer(group_id=GROUP_ID)

    try:
        consumer.consume_loop(
            topics=[TOPIC],
            handler_fn=handle_metric,
            max_messages=MAX_MESSAGES,
        )
    finally:
        # Flush any remaining partial batch.
        if _batch:
            log_info(f"Flushing partial batch of {len(_batch)} metrics on shutdown.")
            _index_batch(_batch)
            _batch = []

        # Log throughput summary.
        if _start_time is not None:
            elapsed = time.time() - _start_time
            rate = _total_processed / elapsed if elapsed > 0 else 0
            log_info(f"Processed {_total_processed} metrics in {elapsed:.3f}s ({rate:.1f} msgs/sec)")
        else:
            log_info("No messages were processed.")


if __name__ == "__main__":
    main()
