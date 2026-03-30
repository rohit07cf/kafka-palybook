"""Producer that simulates DB updates and emits cache invalidation events.

Each event represents a change to a database entity (product or user).
Events are keyed by entity_id so all changes for the same entity are
ordered within the same Kafka partition.
"""

from __future__ import annotations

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
from common.logging_utils import log_info
from common.schemas import BaseEvent
from common.base_producer import BaseProducer

# ---------------------------------------------------------------------------
# Topic definition
# ---------------------------------------------------------------------------
TOPIC = "cache-invalidation"
NUM_PARTITIONS = 3

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def ensure_topic() -> None:
    """Create the cache-invalidation topic if it doesn't exist."""
    if not topic_exists(TOPIC):
        create_topic(TOPIC, num_partitions=NUM_PARTITIONS)
    else:
        log_info(f"Topic '{TOPIC}' already exists, skipping creation.")


def build_invalidation_events() -> list[tuple[str, BaseEvent]]:
    """Build a sequence of cache invalidation events simulating DB writes.

    Returns a list of (entity_id, event) tuples.
    """
    events: list[tuple[str, BaseEvent]] = []

    # --- Product price changes ---
    product_ids = [f"product-{i}" for i in range(1, 4)]
    price_updates = [
        (product_ids[0], 29.99, "Wireless Mouse"),
        (product_ids[1], 149.00, "Mechanical Keyboard"),
        (product_ids[2], 59.50, "USB-C Hub"),
        # Second update to product-1 (price drop) -- ordering matters!
        (product_ids[0], 24.99, "Wireless Mouse"),
        # Third update to product-1 (flash sale)
        (product_ids[0], 19.99, "Wireless Mouse"),
    ]

    for product_id, price, name in price_updates:
        event = BaseEvent(
            event_type="cache_invalidation",
            payload={
                "entity_type": "product",
                "entity_id": product_id,
                "action": "update",
                "new_value": {
                    "name": name,
                    "price": price,
                    "currency": "USD",
                },
            },
        )
        events.append((product_id, event))

    # --- User profile updates ---
    user_ids = [f"user-{i}" for i in range(1, 3)]
    user_updates = [
        (user_ids[0], "update", {"username": "alice", "email": "alice@example.com", "tier": "premium"}),
        (user_ids[1], "update", {"username": "bob", "email": "bob@example.com", "tier": "standard"}),
        # Alice updates her email
        (user_ids[0], "update", {"username": "alice", "email": "alice@newdomain.com", "tier": "premium"}),
        # Bob deletes his account -- cache entry should be removed
        (user_ids[1], "delete", None),
    ]

    for user_id, action, new_value in user_updates:
        event = BaseEvent(
            event_type="cache_invalidation",
            payload={
                "entity_type": "user",
                "entity_id": user_id,
                "action": action,
                "new_value": new_value,
            },
        )
        events.append((user_id, event))

    # --- Product deletion ---
    event = BaseEvent(
        event_type="cache_invalidation",
        payload={
            "entity_type": "product",
            "entity_id": product_ids[2],
            "action": "delete",
            "new_value": None,
        },
    )
    events.append((product_ids[2], event))

    return events


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    log_info("=== Cache Invalidation Events Producer ===")

    # Step 1: Ensure topic exists.
    ensure_topic()

    # Step 2: Build and produce invalidation events.
    events = build_invalidation_events()

    with BaseProducer() as producer:
        for entity_id, event in events:
            action = event.payload["action"]
            entity_type = event.payload["entity_type"]
            log_info(
                f"DB {action.upper()} -> {entity_type}/{entity_id} | "
                f"new_value={event.payload.get('new_value')}"
            )
            producer.produce(
                topic=TOPIC,
                value=event,
                key=entity_id,
            )

    log_info(f"Produced {len(events)} invalidation events to '{TOPIC}'.")
    log_info(
        "Events include: product price changes, user profile updates, "
        "and entity deletions."
    )


if __name__ == "__main__":
    main()
