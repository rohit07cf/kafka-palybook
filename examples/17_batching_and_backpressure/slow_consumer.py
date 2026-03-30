"""Slow consumer for Example 17 -- Batching and Backpressure.

Consumes from ``high-throughput-events`` with a deliberate 0.5-second sleep
per message, simulating a consumer that cannot keep up with the producer.
Tracks consumer lag by comparing the current offset against the high-water
mark and warns when lag is growing.
"""

from __future__ import annotations

import json
import signal
import sys
import time
from pathlib import Path
from typing import Any

# ---------------------------------------------------------------------------
# Path setup -- allow running from the repository root
# ---------------------------------------------------------------------------
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from common.config import get_consumer_config
from common.logging_utils import log_consumed, log_error, log_info

TOPIC = "high-throughput-events"
GROUP_ID = "slow-workers"
PROCESSING_DELAY = 0.5  # seconds -- simulates slow work

# Lag tracking state per partition.
_partition_lag: dict[int, int] = {}
_prev_lag: dict[int, int] = {}


def _estimate_lag(consumer: Consumer, partition: int, current_offset: int) -> int | None:
    """Estimate lag for a partition by querying the high-water mark."""
    try:
        tp = TopicPartition(TOPIC, partition)
        low, high = consumer.get_watermark_offsets(tp, timeout=5.0)
        if high is not None:
            return max(0, high - current_offset - 1)
    except Exception:
        pass
    return None


def _handle_message(
    consumer: Consumer,
    key: str | None,
    value: Any,
    partition: int,
    offset: int,
) -> None:
    """Process a single message with simulated slow processing."""
    payload = value.get("payload", {}) if isinstance(value, dict) else {}

    # Estimate and report lag.
    lag = _estimate_lag(consumer, partition, offset)
    lag_str = str(lag) if lag is not None else "?"
    _partition_lag[partition] = lag or 0

    log_info(
        f"Processing  partition={partition}  offset={offset}  key={key}  "
        f"sequence={payload.get('sequence', '?')}  lag={lag_str}"
    )

    # Warn if lag is growing.
    prev = _prev_lag.get(partition, 0)
    if lag is not None and lag > prev and lag > 5:
        log_info(f"WARNING: Lag is growing!  partition={partition}  lag={lag}  (was {prev})")
    _prev_lag[partition] = lag or 0

    # Simulate slow processing.
    time.sleep(PROCESSING_DELAY)


def main() -> None:
    log_info(f"Starting slow consumer  group={GROUP_ID}  topic={TOPIC}")
    log_info(f"Processing delay: {PROCESSING_DELAY}s per message")
    log_info("Press Ctrl+C to stop.\n")

    config = get_consumer_config(GROUP_ID)
    consumer = Consumer(config)
    consumer.subscribe([TOPIC])

    running = True

    def signal_handler(signum: int, frame: Any) -> None:
        nonlocal running
        log_info(f"Received signal {signum}, shutting down...")
        running = False

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    processed = 0

    try:
        while running:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaException(msg.error())

            # Decode key and value.
            key = msg.key().decode("utf-8") if msg.key() else None
            raw_value = msg.value()
            try:
                value = json.loads(raw_value)
            except (json.JSONDecodeError, TypeError):
                value = raw_value

            log_consumed(
                topic=msg.topic(),
                partition=msg.partition(),
                offset=msg.offset(),
                key=key,
                event_id=value.get("event_id") if isinstance(value, dict) else None,
            )

            _handle_message(consumer, key, value, msg.partition(), msg.offset())

            # Manual commit after processing.
            consumer.commit(message=msg, asynchronous=False)
            processed += 1

    except KafkaException as exc:
        log_error("Kafka consumer error", exc)
        raise
    finally:
        # Print final lag summary.
        log_info(f"\nProcessed {processed} messages total.")
        if _partition_lag:
            log_info("Final lag estimates per partition:")
            for p in sorted(_partition_lag):
                log_info(f"  partition {p}: lag={_partition_lag[p]}")
        log_info("Closing consumer.")
        consumer.close()


if __name__ == "__main__":
    main()
