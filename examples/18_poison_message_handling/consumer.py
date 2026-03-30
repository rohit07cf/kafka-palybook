"""Consumer that processes incoming events and routes poison messages to a DLQ.

For each message:
1. Try to parse raw bytes as JSON.
2. Validate that required fields ('event_type', 'payload') are present.
3. If valid: process normally, log success.
4. If poison: log the error, publish to DLQ with context headers, commit, move on.

A poison message NEVER crashes the consumer or blocks the partition.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

# ---------------------------------------------------------------------------
# Path setup
# ---------------------------------------------------------------------------
REPO_ROOT = str(Path(__file__).resolve().parents[2])
sys.path.insert(0, REPO_ROOT)

from common.base_consumer import BaseConsumer
from common.base_producer import BaseProducer
from common.logging_utils import log_dlq, log_error, log_info

# ---------------------------------------------------------------------------
# Topic and group definitions
# ---------------------------------------------------------------------------
MAIN_TOPIC = "incoming-events"
DLQ_TOPIC = "incoming-events.dlq"
GROUP_ID = "event-processor"

REQUIRED_FIELDS = ["event_type", "payload"]

# ---------------------------------------------------------------------------
# Poison message statistics
# ---------------------------------------------------------------------------
_stats = {"processed": 0, "valid": 0, "poison": 0}

# ---------------------------------------------------------------------------
# DLQ routing
# ---------------------------------------------------------------------------

# Producer shared across handler invocations (initialised in main).
_dlq_producer: BaseProducer | None = None


def route_to_dlq(
    raw_value: bytes,
    error_reason: str,
    partition: int,
    offset: int,
    key: str | None,
) -> None:
    """Publish a poison message to the DLQ with full error context."""
    global _dlq_producer

    event_id = key or "unknown"
    log_dlq(DLQ_TOPIC, event_id, error_reason)

    # Build a DLQ envelope: original payload + error context.
    dlq_envelope = {
        "original_payload_b64": raw_value.decode("utf-8", errors="replace"),
        "error_reason": error_reason,
        "source_topic": MAIN_TOPIC,
        "source_partition": partition,
        "source_offset": offset,
        "source_key": key,
    }

    _dlq_producer.produce(
        topic=DLQ_TOPIC,
        value=json.dumps(dlq_envelope).encode("utf-8"),
        key=key,
        headers={
            "error_reason": error_reason,
            "source_partition": str(partition),
            "source_offset": str(offset),
            "source_topic": MAIN_TOPIC,
        },
    )


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------


def validate_event(parsed: dict[str, Any]) -> list[str]:
    """Return a list of missing required fields. Empty list means valid."""
    missing = [f for f in REQUIRED_FIELDS if f not in parsed]
    return missing


# ---------------------------------------------------------------------------
# Message handler
# ---------------------------------------------------------------------------


def handle_message(
    key: str | None,
    value: Any,
    partition: int,
    offset: int,
    headers: list[tuple[str, bytes]] | None,
) -> None:
    """Handle a single incoming-events message.

    Note: BaseConsumer already attempts JSON decoding. If it fails, *value*
    is the raw bytes. We use this to detect invalid JSON poison messages.
    """
    _stats["processed"] += 1

    # ------------------------------------------------------------------
    # Step 1: Check if JSON parsing succeeded (BaseConsumer passes raw
    # bytes when JSON decoding fails).
    # ------------------------------------------------------------------
    if isinstance(value, (bytes, bytearray)):
        raw_bytes = value if isinstance(value, bytes) else bytes(value)
        error_reason = "Invalid JSON: message could not be parsed as JSON"
        log_error(
            f"POISON MESSAGE detected at partition={partition} offset={offset}: "
            f"{error_reason}"
        )
        route_to_dlq(raw_bytes, error_reason, partition, offset, key)
        _stats["poison"] += 1
        return

    # ------------------------------------------------------------------
    # Step 2: Validate required fields.
    # ------------------------------------------------------------------
    if not isinstance(value, dict):
        raw_bytes = json.dumps(value).encode("utf-8")
        error_reason = f"Invalid structure: expected JSON object, got {type(value).__name__}"
        log_error(
            f"POISON MESSAGE detected at partition={partition} offset={offset}: "
            f"{error_reason}"
        )
        route_to_dlq(raw_bytes, error_reason, partition, offset, key)
        _stats["poison"] += 1
        return

    missing = validate_event(value)
    if missing:
        raw_bytes = json.dumps(value).encode("utf-8")
        error_reason = f"Missing required fields: {', '.join(missing)}"
        log_error(
            f"POISON MESSAGE detected at partition={partition} offset={offset}: "
            f"{error_reason}"
        )
        route_to_dlq(raw_bytes, error_reason, partition, offset, key)
        _stats["poison"] += 1
        return

    # ------------------------------------------------------------------
    # Step 3: Process valid message.
    # ------------------------------------------------------------------
    event_id = value.get("event_id", "unknown")
    event_type = value.get("event_type", "unknown")
    log_info(
        f"[VALID] Processed event: event_id={event_id} "
        f"event_type={event_type} partition={partition} offset={offset}"
    )
    _stats["valid"] += 1


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    global _dlq_producer

    log_info("=== Poison Message Handling Consumer ===")
    log_info(f"Group: {GROUP_ID} | Topic: {MAIN_TOPIC} | DLQ: {DLQ_TOPIC}")
    log_info(f"Required fields: {REQUIRED_FIELDS}")

    _dlq_producer = BaseProducer()

    try:
        consumer = BaseConsumer(group_id=GROUP_ID)
        consumer.consume_loop(
            topics=[MAIN_TOPIC],
            handler_fn=handle_message,
            max_messages=15,
        )
    finally:
        if _dlq_producer:
            _dlq_producer.flush()

        # Print summary statistics.
        log_info("--- Processing Summary ---")
        log_info(f"Total processed: {_stats['processed']}")
        log_info(f"Valid messages:  {_stats['valid']}")
        log_info(f"Poison messages: {_stats['poison']}")
        if _stats["processed"] > 0:
            rate = _stats["poison"] / _stats["processed"] * 100
            log_info(f"Poison rate:     {rate:.1f}%")


if __name__ == "__main__":
    main()
