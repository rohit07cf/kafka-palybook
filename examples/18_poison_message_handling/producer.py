"""Producer that creates topics and sends a mix of valid and poison messages.

Sends 15 events to the 'incoming-events' topic:
- 10 valid JSON events with all required fields
- 3  invalid JSON (garbled / unparseable bytes)
- 2  valid JSON but missing required fields

Poison messages are interleaved with valid ones so they share partitions.
"""

from __future__ import annotations

import json
import random
import sys
import uuid
from pathlib import Path

# ---------------------------------------------------------------------------
# Path setup so we can import the common package from the repo root.
# ---------------------------------------------------------------------------
REPO_ROOT = str(Path(__file__).resolve().parents[2])
sys.path.insert(0, REPO_ROOT)

from common.kafka_admin import create_topic, topic_exists
from common.logging_utils import log_info, log_error
from common.schemas import BaseEvent
from common.base_producer import BaseProducer

# ---------------------------------------------------------------------------
# Topic definitions
# ---------------------------------------------------------------------------
MAIN_TOPIC = "incoming-events"
DLQ_TOPIC = "incoming-events.dlq"
NUM_PARTITIONS = 3

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def ensure_topics() -> None:
    """Create the main and DLQ topics if they don't exist."""
    for topic_name in (MAIN_TOPIC, DLQ_TOPIC):
        if not topic_exists(topic_name):
            create_topic(topic_name, num_partitions=NUM_PARTITIONS)
        else:
            log_info(f"Topic '{topic_name}' already exists, skipping creation.")


def build_messages() -> list[tuple[str | None, bytes, str]]:
    """Build a list of 15 messages: (key, value_bytes, description).

    Returns raw bytes so we can include intentionally broken payloads.
    """
    messages: list[tuple[str | None, bytes, str]] = []

    # --- 10 valid events ---------------------------------------------------
    event_types = [
        "user.signup", "order.created", "payment.processed",
        "item.shipped", "user.login", "order.updated",
        "payment.refunded", "item.returned", "user.logout",
        "order.cancelled",
    ]

    for i, etype in enumerate(event_types):
        event = BaseEvent(
            event_type=etype,
            payload={
                "entity_id": str(uuid.uuid4()),
                "detail": f"Valid event #{i + 1}",
                "amount": round(random.uniform(10, 500), 2),
            },
        )
        messages.append((event.event_id, event.to_json_bytes(), f"valid: {etype}"))

    # --- 3 invalid JSON (garbled bytes) ------------------------------------
    invalid_json_payloads = [
        b'{this is not json at all!!!',
        b'\x80\x81\x82\x83 binary garbage \xff\xfe',
        b'{"truncated": "missing closing brace"',
    ]
    for i, raw in enumerate(invalid_json_payloads):
        messages.append((f"poison-json-{i}", raw, f"poison: invalid JSON #{i + 1}"))

    # --- 2 valid JSON but missing required fields --------------------------
    missing_fields_payloads = [
        # Missing 'event_type'
        json.dumps({
            "event_id": str(uuid.uuid4()),
            "payload": {"detail": "I forgot the event_type field"},
        }).encode("utf-8"),
        # Missing 'payload'
        json.dumps({
            "event_id": str(uuid.uuid4()),
            "event_type": "order.created",
        }).encode("utf-8"),
    ]
    for i, raw in enumerate(missing_fields_payloads):
        messages.append(
            (f"poison-fields-{i}", raw, f"poison: missing required fields #{i + 1}")
        )

    # Interleave: place poison messages at indices 2, 5, 7, 10, 13
    # so they are spread across the stream of valid messages.
    ordered: list[tuple[str | None, bytes, str]] = []
    valid_iter = iter([m for m in messages if m[2].startswith("valid")])
    poison_iter = iter([m for m in messages if m[2].startswith("poison")])

    poison_positions = {2, 5, 7, 10, 13}
    for idx in range(15):
        if idx in poison_positions:
            msg = next(poison_iter, None)
        else:
            msg = next(valid_iter, None)
        if msg:
            ordered.append(msg)

    return ordered


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    log_info("=== Poison Message Handling Producer ===")

    # Step 1: Ensure topics exist.
    ensure_topics()

    # Step 2: Build and produce messages.
    messages = build_messages()

    valid_count = sum(1 for m in messages if m[2].startswith("valid"))
    poison_count = sum(1 for m in messages if m[2].startswith("poison"))
    log_info(f"Prepared {len(messages)} messages: {valid_count} valid, {poison_count} poison")

    with BaseProducer() as producer:
        for i, (key, value_bytes, description) in enumerate(messages):
            log_info(f"[{i + 1:2d}/15] Producing: {description} (key={key})")
            producer.produce(
                topic=MAIN_TOPIC,
                value=value_bytes,
                key=key,
            )

    log_info(f"Produced {len(messages)} messages to '{MAIN_TOPIC}'.")
    log_info(
        "Mix includes: valid events, invalid JSON payloads, "
        "and events with missing required fields."
    )


if __name__ == "__main__":
    main()
