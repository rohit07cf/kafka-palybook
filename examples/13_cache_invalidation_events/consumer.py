"""Cache service consumer that maintains an in-memory cache.

Consumes cache invalidation events from the 'cache-invalidation' topic and
updates or deletes entries in a local dict that simulates a cache (e.g., Redis).
Prints the full cache state after each event to show eventual consistency.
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
from common.logging_utils import log_info, log_error

# ---------------------------------------------------------------------------
# Topic and consumer config
# ---------------------------------------------------------------------------
TOPIC = "cache-invalidation"
GROUP_ID = "cache-service"

# ---------------------------------------------------------------------------
# In-memory cache
# ---------------------------------------------------------------------------
cache: dict[str, Any] = {}


def print_cache_state() -> None:
    """Pretty-print the current cache contents."""
    if not cache:
        log_info("[CACHE STATE] (empty)")
        return
    log_info("[CACHE STATE]")
    for key in sorted(cache.keys()):
        log_info(f"  {key} -> {json.dumps(cache[key])}")


# ---------------------------------------------------------------------------
# Message handler
# ---------------------------------------------------------------------------


def handle_invalidation(
    key: str | None,
    value: Any,
    partition: int,
    offset: int,
    headers: list[tuple[str, bytes]] | None,
) -> None:
    """Process a single cache invalidation event."""
    if not isinstance(value, dict):
        log_error(f"Unexpected value type: {type(value)}. Skipping.")
        return

    payload = value.get("payload", {})
    entity_type = payload.get("entity_type", "unknown")
    entity_id = payload.get("entity_id", key or "unknown")
    action = payload.get("action", "unknown")
    new_value = payload.get("new_value")

    # Build a composite cache key: "entity_type:entity_id"
    cache_key = f"{entity_type}:{entity_id}"

    if action == "update":
        cache[cache_key] = new_value
        log_info(
            f"[CACHE UPDATE] {cache_key} -> {json.dumps(new_value)}"
        )
    elif action == "delete":
        removed = cache.pop(cache_key, None)
        if removed is not None:
            log_info(f"[CACHE DELETE] {cache_key} (was {json.dumps(removed)})")
        else:
            log_info(f"[CACHE DELETE] {cache_key} (key not in cache, no-op)")
    else:
        log_error(f"Unknown action '{action}' for {cache_key}. Skipping.")
        return

    print_cache_state()


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    log_info("=== Cache Invalidation Consumer (Cache Service) ===")
    log_info(f"Consumer group: {GROUP_ID}")
    log_info("Maintaining an in-memory cache, updated by invalidation events.")

    consumer = BaseConsumer(group_id=GROUP_ID)
    consumer.consume_loop(
        topics=[TOPIC],
        handler_fn=handle_invalidation,
        max_messages=10,
    )

    log_info("=== Final Cache State ===")
    print_cache_state()


if __name__ == "__main__":
    main()
