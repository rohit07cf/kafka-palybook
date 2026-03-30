"""
Example 20 -- Enrichment Service (Stream-Table Join)
=====================================================
Performs a stream-table join:

1. Consumes the "customer-profiles" topic to build an in-memory state store
   (a dict keyed by customer_id).
2. Consumes the "raw-orders" topic.
3. For each order, looks up the customer profile from the state store.
4. Publishes the enriched order (order + customer name, email, tier) to
   the "enriched-orders" topic.

This is the Python equivalent of a Kafka Streams KStream-KTable join.

Run:
    python enrichment_service.py
"""

import json
import os
import sys
import time
from typing import Any

# ---------------------------------------------------------------------------
# Allow imports from the repo root so we can reach the `common` package.
# ---------------------------------------------------------------------------
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))

from common.kafka_admin import create_topic, topic_exists
from common.base_consumer import BaseConsumer
from common.base_producer import BaseProducer
from common.logging_utils import log_error, log_info
from common.schemas import BaseEvent

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
PROFILES_TOPIC = "customer-profiles"
ORDERS_TOPIC = "raw-orders"
ENRICHED_TOPIC = "enriched-orders"
NUM_PARTITIONS = 3

GROUP_ID = "enrichment-service"

# How many seconds of silence on the profiles topic before we consider
# the state store fully loaded.
PROFILE_LOAD_TIMEOUT = 3.0

# ---------------------------------------------------------------------------
# In-memory state store -- the "table" side of the join.
# ---------------------------------------------------------------------------
state_store: dict[str, dict[str, Any]] = {}


def load_customer_profiles() -> None:
    """Consume the customer-profiles topic to populate the state store.

    Reads until no new messages arrive for PROFILE_LOAD_TIMEOUT seconds,
    then returns.  Uses a dedicated consumer group so it always reads
    from the earliest offset.
    """
    log_info("Loading customer profiles into state store...")

    consumer = BaseConsumer(
        group_id=f"{GROUP_ID}-profile-loader",
        config_overrides={"auto.offset.reset": "earliest"},
    )

    def handle_profile(
        key: str | None,
        value: Any,
        partition: int,
        offset: int,
        headers: list[tuple[str, bytes]] | None,
    ) -> None:
        if not isinstance(value, dict):
            log_error(f"Unexpected profile value type: {type(value)}")
            return

        payload = value.get("payload", {})
        customer_id = payload.get("customer_id") or key

        if customer_id:
            state_store[customer_id] = {
                "name": payload.get("name"),
                "email": payload.get("email"),
                "tier": payload.get("tier"),
            }
            log_info(
                f"  State store updated: {customer_id} -> "
                f"{payload.get('name')} ({payload.get('tier')})"
            )

    # Consume profiles until the topic is drained.
    consumer.consume_loop(
        topics=[PROFILES_TOPIC],
        handler_fn=handle_profile,
        poll_timeout=PROFILE_LOAD_TIMEOUT,
    )

    log_info(
        f"State store loaded with {len(state_store)} customer profiles: "
        f"{list(state_store.keys())}"
    )


def enrich_orders() -> None:
    """Consume raw orders, join with customer profiles from the state store,
    and publish enriched orders."""

    # Ensure the output topic exists.
    if not topic_exists(ENRICHED_TOPIC):
        log_info(
            f"Creating topic '{ENRICHED_TOPIC}' with {NUM_PARTITIONS} partitions..."
        )
        create_topic(ENRICHED_TOPIC, num_partitions=NUM_PARTITIONS)
    else:
        log_info(f"Topic '{ENRICHED_TOPIC}' already exists.")

    producer = BaseProducer()
    consumer = BaseConsumer(group_id=GROUP_ID)

    enriched_count = 0
    missed_count = 0

    def handle_order(
        key: str | None,
        value: Any,
        partition: int,
        offset: int,
        headers: list[tuple[str, bytes]] | None,
    ) -> None:
        nonlocal enriched_count, missed_count

        if not isinstance(value, dict):
            log_error(f"Unexpected order value type: {type(value)}")
            return

        payload = value.get("payload", {})
        customer_id = payload.get("customer_id") or key
        order_id = payload.get("order_id", "unknown")

        # ------------------------------------------------------------------
        # Perform the join: look up customer profile in the state store.
        # ------------------------------------------------------------------
        profile = state_store.get(customer_id) if customer_id else None

        if profile:
            # Build the enriched payload by merging order + profile data.
            enriched_payload = {
                "order_id": order_id,
                "customer_id": customer_id,
                "items": payload.get("items", []),
                "total": payload.get("total", 0),
                # Enrichment fields from the customer profile.
                "customer_name": profile["name"],
                "customer_email": profile["email"],
                "customer_tier": profile["tier"],
            }

            enriched_event = BaseEvent(
                event_type="enriched_order",
                payload=enriched_payload,
            )

            log_info(
                f"  Enriched {order_id} with profile for {customer_id} "
                f"({profile['name']}, {profile['tier']})"
            )

            producer.produce(
                topic=ENRICHED_TOPIC,
                value=enriched_event,
                key=customer_id,
            )
            enriched_count += 1
        else:
            # Profile not found -- in production, you might buffer the order
            # or send it to a retry/DLQ topic.
            log_error(
                f"  No profile found for {customer_id} -- "
                f"order {order_id} cannot be enriched"
            )
            missed_count += 1

    log_info(f"Starting order enrichment | group_id={GROUP_ID}")
    log_info("Press Ctrl-C to stop.\n")

    try:
        consumer.consume_loop(
            topics=[ORDERS_TOPIC],
            handler_fn=handle_order,
        )
    finally:
        producer.flush()
        log_info(
            f"Enrichment complete. Enriched: {enriched_count}, "
            f"Missing profile: {missed_count}"
        )


def main() -> None:
    # ------------------------------------------------------------------
    # Phase 1: Load customer profiles into the state store.
    # ------------------------------------------------------------------
    load_customer_profiles()

    # ------------------------------------------------------------------
    # Phase 2: Consume and enrich orders.
    # ------------------------------------------------------------------
    enrich_orders()


if __name__ == "__main__":
    main()
