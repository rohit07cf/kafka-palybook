"""
Example 15 -- Compacted Topic Consumer (Profile Materializer)
==============================================================
Subscribes to the "user-profiles" topic as part of the
"profile-materializer" consumer group.  Reads from earliest and
builds an in-memory state store (dict) by keeping only the latest
value per key.

After consuming all events, prints the final materialized state to
demonstrate "latest wins" semantics -- the same behavior you would
get from a Kafka Streams KTable backed by a compacted topic.

Run:
    python consumer.py
"""

import json
import os
import sys
from typing import Any

# ---------------------------------------------------------------------------
# Allow imports from the repo root so we can reach the `common` package.
# ---------------------------------------------------------------------------
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))

from common.base_consumer import BaseConsumer
from common.logging_utils import log_info

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
TOPIC = "user-profiles"
GROUP_ID = "profile-materializer"

# ---------------------------------------------------------------------------
# In-memory state store: {user_id: latest_profile_dict}
# ---------------------------------------------------------------------------
state_store: dict[str, dict[str, Any]] = {}
update_counts: dict[str, int] = {}


def handle_message(
    key: str | None,
    value: Any,
    partition: int,
    offset: int,
    headers: list[tuple[str, bytes]] | None,
) -> None:
    """Process a profile update by upserting the state store.

    This is the core of "latest wins" semantics: each new message for a
    given key simply overwrites whatever was stored before.  After log
    compaction runs on the broker, only the final value per key would
    remain in the topic -- but the consumer logic is the same either way.
    """
    if key is None:
        log_info(f"  -> Skipping message with null key at offset {offset}")
        return

    if isinstance(value, dict):
        payload = value.get("payload", value)
        change = payload.get("change", "unknown")
        version = payload.get("version", "?")

        # Track how many updates we have seen for this key.
        update_counts[key] = update_counts.get(key, 0) + 1

        # Upsert: overwrite with latest profile data.
        state_store[key] = payload

        log_info(
            f"  -> key={key} | version={version} | change={change} | "
            f"updates_seen={update_counts[key]} | partition={partition} | "
            f"offset={offset}"
        )
    else:
        log_info(f"  -> raw value for key={key}: {value}")


def print_final_state() -> None:
    """Pretty-print the materialized state store."""
    log_info("")
    log_info("=" * 60)
    log_info("FINAL MATERIALIZED STATE (latest value per key)")
    log_info("=" * 60)

    if not state_store:
        log_info("  (empty -- no messages consumed)")
        return

    for user_id in sorted(state_store.keys()):
        profile = state_store[user_id]
        log_info(f"  {user_id}:")
        log_info(f"    name    = {profile.get('name', 'N/A')}")
        log_info(f"    email   = {profile.get('email', 'N/A')}")
        log_info(f"    address = {profile.get('address', 'N/A')}")
        log_info(f"    version = {profile.get('version', 'N/A')}")
        log_info(
            f"    (consumed {update_counts.get(user_id, 0)} updates, "
            f"kept only the latest)"
        )

    log_info("")
    log_info(f"Total keys in state store: {len(state_store)}")
    log_info(f"Total updates processed:   {sum(update_counts.values())}")
    log_info("=" * 60)


def main() -> None:
    log_info(f"Starting profile materializer | group_id={GROUP_ID} | topic={TOPIC}")
    log_info("Building in-memory state store from topic events...")
    log_info("Press Ctrl-C to stop.\n")

    consumer = BaseConsumer(group_id=GROUP_ID)

    try:
        consumer.consume_loop(
            topics=[TOPIC],
            handler_fn=handle_message,
        )
    except KeyboardInterrupt:
        pass
    finally:
        print_final_state()


if __name__ == "__main__":
    main()
