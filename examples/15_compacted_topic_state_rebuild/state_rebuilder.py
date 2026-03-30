"""
Example 15 -- State Rebuilder
==============================
Simulates what happens when a new service instance starts and needs
to rebuild its local state from a compacted topic.

Each run uses a fresh consumer group (timestamped) so it always reads
the entire "user-profiles" topic from the beginning.  It prints the
state store after every message to show how the materialized view
evolves, then prints a before/after comparison of the compaction
effect -- how many raw messages were consumed versus how many unique
keys ended up in the final state.

Run:
    python state_rebuilder.py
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

from common.base_consumer import BaseConsumer
from common.logging_utils import log_info

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
TOPIC = "user-profiles"

# Use a unique group ID each run so we always start from offset 0.
GROUP_ID = f"state-rebuilder-{int(time.time())}"

# ---------------------------------------------------------------------------
# State tracking
# ---------------------------------------------------------------------------
state_store: dict[str, dict[str, Any]] = {}
messages_consumed: int = 0
overwrite_count: int = 0
change_log: list[dict[str, Any]] = []


def handle_message(
    key: str | None,
    value: Any,
    partition: int,
    offset: int,
    headers: list[tuple[str, bytes]] | None,
) -> None:
    """Process a profile update, tracking both the current state and
    the full sequence of changes for the before/after comparison."""
    global messages_consumed, overwrite_count

    messages_consumed += 1

    if key is None:
        log_info(f"  -> Skipping null-key message at offset {offset}")
        return

    if not isinstance(value, dict):
        log_info(f"  -> Skipping non-JSON message for key={key}")
        return

    payload = value.get("payload", value)
    change = payload.get("change", "unknown")
    version = payload.get("version", "?")

    was_overwrite = key in state_store
    if was_overwrite:
        overwrite_count += 1
        old_version = state_store[key].get("version", "?")
        log_info(
            f"  -> OVERWRITE key={key} | v{old_version} -> v{version} | "
            f"change={change}"
        )
    else:
        log_info(
            f"  -> NEW KEY   key={key} | version={version} | "
            f"change={change}"
        )

    # Record the change for the before/after log.
    change_log.append({
        "key": key,
        "version": version,
        "change": change,
        "was_overwrite": was_overwrite,
    })

    # Upsert: latest value wins.
    state_store[key] = payload

    # Print a snapshot of current state store size.
    log_info(
        f"     State store: {len(state_store)} keys | "
        f"messages consumed: {messages_consumed} | "
        f"overwrites: {overwrite_count}"
    )


def print_rebuild_summary() -> None:
    """Print a comprehensive summary of the state rebuild."""
    log_info("")
    log_info("=" * 70)
    log_info("STATE REBUILD COMPLETE")
    log_info("=" * 70)

    # ---- Before: all messages consumed ----
    log_info("")
    log_info("BEFORE compaction (all messages in topic):")
    log_info(f"  Total messages consumed:  {messages_consumed}")
    log_info(f"  Overwrites (duplicates):  {overwrite_count}")
    log_info("")
    log_info("  Change log:")
    for entry in change_log:
        marker = "OVERWRITE" if entry["was_overwrite"] else "NEW      "
        log_info(
            f"    [{marker}] key={entry['key']} | "
            f"version={entry['version']} | change={entry['change']}"
        )

    # ---- After: compacted state ----
    log_info("")
    log_info("AFTER compaction (final state per key):")
    log_info(f"  Unique keys in state store: {len(state_store)}")
    log_info(
        f"  Messages that would be removed by compaction: "
        f"{messages_consumed - len(state_store)}"
    )
    log_info(
        f"  Space reduction: {messages_consumed} messages -> "
        f"{len(state_store)} records "
        f"({100 - (len(state_store) / max(messages_consumed, 1) * 100):.0f}% "
        f"reduction)"
    )
    log_info("")

    for user_id in sorted(state_store.keys()):
        profile = state_store[user_id]
        log_info(f"  {user_id}:")
        log_info(f"    name    = {profile.get('name', 'N/A')}")
        log_info(f"    email   = {profile.get('email', 'N/A')}")
        log_info(f"    address = {profile.get('address', 'N/A')}")
        log_info(f"    version = {profile.get('version', 'N/A')}")

    log_info("")
    log_info("-" * 70)
    log_info("KEY INSIGHT: A new service instance can rebuild its full state")
    log_info("by reading the compacted topic from the beginning.  With log")
    log_info("compaction enabled, Kafka retains only the latest value per key,")
    log_info(f"so the rebuild reads {len(state_store)} records instead of the")
    log_info(f"full {messages_consumed} that were originally produced.")
    log_info("=" * 70)


def main() -> None:
    log_info(f"Starting state rebuilder | group_id={GROUP_ID} | topic={TOPIC}")
    log_info("Reading entire topic from beginning to rebuild state...")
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
        print_rebuild_summary()


if __name__ == "__main__":
    main()
