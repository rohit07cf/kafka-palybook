"""Replay consumer for Example 04 -- Replay and Offset Reset.

Demonstrates two strategies for replaying events that have already been
consumed by another consumer group:

1. **New consumer group** (default) -- Uses a *different* group id
   (``replay-reprocess-group``) with ``auto.offset.reset=earliest`` so
   that the consumer starts from the very beginning of each partition.

2. **Manual assign + seek** (``--seek`` flag) -- Uses ``assign()`` to
   manually take ownership of all partitions and ``seek()`` to jump to
   offset 0, bypassing consumer-group offset management entirely.

Usage:
    # Strategy 1 -- fresh consumer group
    python examples/04_replay_and_offset_reset/replay_consumer.py

    # Strategy 2 -- manual assign + seek to beginning
    python examples/04_replay_and_offset_reset/replay_consumer.py --seek
"""

from __future__ import annotations

import argparse
import json
import signal
import sys
from pathlib import Path
from typing import Any

# ---------------------------------------------------------------------------
# Path setup
# ---------------------------------------------------------------------------
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from common.config import get_consumer_config
from common.logging_utils import log_consumed, log_error, log_info

TOPIC = "replay-events"
REPLAY_GROUP_ID = "replay-reprocess-group"


# -----------------------------------------------------------------------
# Strategy 1 -- fresh consumer group with auto.offset.reset=earliest
# -----------------------------------------------------------------------

def replay_via_new_group(max_messages: int | None = None) -> None:
    """Replay all retained events by using a brand-new consumer group.

    Because ``replay-reprocess-group`` has never committed offsets for
    ``replay-events``, the ``auto.offset.reset=earliest`` setting causes
    the consumer to start from offset 0 on every partition.
    """
    config = get_consumer_config(REPLAY_GROUP_ID)
    consumer = Consumer(config)
    consumer.subscribe([TOPIC])

    log_info(f"[REPLAY-GROUP] Subscribed to '{TOPIC}' with group '{REPLAY_GROUP_ID}'")
    log_info("[REPLAY-GROUP] auto.offset.reset=earliest  -->  reading from beginning\n")

    running = True
    processed = 0

    def _stop(signum: int, _: Any) -> None:
        nonlocal running
        log_info(f"Received signal {signum}, stopping replay consumer...")
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    try:
        while running:
            if max_messages is not None and processed >= max_messages:
                log_info(f"Reached max_messages={max_messages}, stopping.")
                break

            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    log_info(
                        f"[REPLAY-GROUP] Reached end of partition {msg.partition()}"
                    )
                    continue
                raise KafkaException(msg.error())

            key = msg.key().decode("utf-8") if msg.key() else None
            try:
                value = json.loads(msg.value())
            except (json.JSONDecodeError, TypeError):
                value = msg.value()

            event_id = value.get("event_id") if isinstance(value, dict) else None
            payload = value.get("payload", {}) if isinstance(value, dict) else {}

            log_consumed(
                topic=msg.topic(),
                partition=msg.partition(),
                offset=msg.offset(),
                key=key,
                event_id=event_id,
            )
            log_info(
                f"  --> [REPLAY] partition={msg.partition()}  "
                f"offset={msg.offset()}  sequence={payload.get('sequence', '?')}  "
                f"label={payload.get('label', '?')}"
            )

            # Commit after processing so offsets are tracked for this group.
            consumer.commit(message=msg, asynchronous=False)
            processed += 1

    except KafkaException as exc:
        log_error("Kafka consumer error", exc)
        raise
    finally:
        log_info(f"[REPLAY-GROUP] Processed {processed} messages total.")
        consumer.close()


# -----------------------------------------------------------------------
# Strategy 2 -- manual assign() + seek() to specific offsets
# -----------------------------------------------------------------------

def replay_via_seek(target_offset: int = 0, max_messages: int | None = None) -> None:
    """Replay by manually assigning partitions and seeking to a specific
    offset.  This approach does NOT use consumer-group subscription; the
    consumer takes direct control of partition assignment.
    """
    config = get_consumer_config(REPLAY_GROUP_ID, overrides={
        "group.id": f"{REPLAY_GROUP_ID}-seek",
    })
    consumer = Consumer(config)

    # Discover partition count from cluster metadata.
    metadata = consumer.list_topics(TOPIC, timeout=10)
    partitions = metadata.topics[TOPIC].partitions
    num_partitions = len(partitions)

    # Build TopicPartition list and seek each to the target offset.
    tp_list = [
        TopicPartition(TOPIC, pid, target_offset)
        for pid in range(num_partitions)
    ]
    consumer.assign(tp_list)

    for tp in tp_list:
        consumer.seek(tp)
        log_info(
            f"[SEEK] Assigned partition {tp.partition} and seeked to "
            f"offset {target_offset}"
        )

    log_info(f"[SEEK] Manually assigned {num_partitions} partitions, "
             f"starting from offset {target_offset}\n")

    running = True
    processed = 0

    def _stop(signum: int, _: Any) -> None:
        nonlocal running
        log_info(f"Received signal {signum}, stopping seek consumer...")
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    try:
        while running:
            if max_messages is not None and processed >= max_messages:
                log_info(f"Reached max_messages={max_messages}, stopping.")
                break

            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    log_info(
                        f"[SEEK] Reached end of partition {msg.partition()}"
                    )
                    continue
                raise KafkaException(msg.error())

            key = msg.key().decode("utf-8") if msg.key() else None
            try:
                value = json.loads(msg.value())
            except (json.JSONDecodeError, TypeError):
                value = msg.value()

            event_id = value.get("event_id") if isinstance(value, dict) else None
            payload = value.get("payload", {}) if isinstance(value, dict) else {}

            log_consumed(
                topic=msg.topic(),
                partition=msg.partition(),
                offset=msg.offset(),
                key=key,
                event_id=event_id,
            )
            log_info(
                f"  --> [SEEK-REPLAY] partition={msg.partition()}  "
                f"offset={msg.offset()}  sequence={payload.get('sequence', '?')}  "
                f"label={payload.get('label', '?')}"
            )

            processed += 1

    except KafkaException as exc:
        log_error("Kafka consumer error", exc)
        raise
    finally:
        log_info(f"[SEEK] Processed {processed} messages total.")
        consumer.close()


# -----------------------------------------------------------------------
# CLI
# -----------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(
        description="Replay consumer -- re-read events from the beginning."
    )
    parser.add_argument(
        "--seek",
        action="store_true",
        help="Use manual assign()+seek() instead of a new consumer group.",
    )
    parser.add_argument(
        "--offset",
        type=int,
        default=0,
        help="Target offset when using --seek (default: 0).",
    )
    parser.add_argument(
        "--max-messages",
        type=int,
        default=None,
        help="Stop after processing this many messages.",
    )
    args = parser.parse_args()

    if args.seek:
        log_info("=== Strategy 2: Manual assign() + seek() ===\n")
        replay_via_seek(target_offset=args.offset, max_messages=args.max_messages)
    else:
        log_info("=== Strategy 1: Fresh consumer group (earliest) ===\n")
        replay_via_new_group(max_messages=args.max_messages)


if __name__ == "__main__":
    main()
