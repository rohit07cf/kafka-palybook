"""Consumer with event_id deduplication for exactly-once external writes.

This consumer demonstrates the practical pattern for achieving exactly-once
processing when writing to external systems (databases, APIs, etc.) where
Kafka transactions cannot help.

The strategy is simple:
    at-least-once delivery (Kafka's default) + application-level dedup

For each consumed message:
    1. Extract the event_id.
    2. Check if the event_id has already been processed (dedup store lookup).
    3. If duplicate -> skip and commit the offset.
    4. If new -> process the event, record the event_id, commit the offset.

In production, the dedup store would be a database table or Redis set that
survives restarts and is shared across consumer instances.  Here we use an
in-memory set for simplicity.

Why this is necessary
---------------------
Kafka transactions guarantee exactly-once for consume-transform-produce
pipelines that stay **within Kafka**.  The moment you write to an external
system (INSERT into Postgres, call a REST API, send an email), that write
is outside the transaction boundary.  If the consumer crashes after the
external write but before committing the Kafka offset, the message will be
redelivered and the external write will happen again.

The only defense is making the external write idempotent:
- Use DB upserts (INSERT ON CONFLICT DO NOTHING) keyed on event_id.
- Check a "processed events" table before performing side effects.
- Design operations to be naturally idempotent (setting a value vs.
  incrementing it).
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

# ---------------------------------------------------------------------------
# Path setup so we can import the common package from the repo root.
# ---------------------------------------------------------------------------
REPO_ROOT = str(Path(__file__).resolve().parents[2])
sys.path.insert(0, REPO_ROOT)

from common.base_consumer import BaseConsumer
from common.logging_utils import log_info, log_error

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
TOPIC = "eos-events"
GROUP_ID = "eos-dedup-consumer-group"

# ---------------------------------------------------------------------------
# In-memory dedup store
# ---------------------------------------------------------------------------
# In production, replace this with a persistent store:
#   - A database table: CREATE TABLE processed_events (event_id TEXT PRIMARY KEY);
#   - A Redis set: SADD processed_events <event_id>
#   - A DB upsert: INSERT INTO results (...) ON CONFLICT (event_id) DO NOTHING;
#
# The in-memory set works for demos but is lost on restart, which means
# duplicates may be reprocessed after a consumer restart.

_processed_event_ids: set[str] = set()

# Counters for summary reporting.
stats = {"processed": 0, "skipped_duplicate": 0, "errors": 0}


# ---------------------------------------------------------------------------
# Simulated external system write
# ---------------------------------------------------------------------------


def write_to_external_system(event_id: str, payload: dict) -> bool:
    """Simulate writing to an external system (DB, API, etc.).

    In production this would be something like:
        cursor.execute(
            \"\"\"INSERT INTO order_results (event_id, order_id, amount, processed_at)
               VALUES (%s, %s, %s, NOW())
               ON CONFLICT (event_id) DO NOTHING\"\"\",
            (event_id, payload['entity_id'], payload['amount'])
        )

    Returns True on success, False on failure.
    """
    # Simulate the external write (always succeeds in this demo).
    entity_id = payload.get("entity_id", "unknown")
    amount = payload.get("amount", 0)
    log_info(
        f"  [EXTERNAL WRITE] event_id={event_id}, "
        f"entity_id={entity_id}, amount={amount}"
    )
    return True


# ---------------------------------------------------------------------------
# Message handler with dedup
# ---------------------------------------------------------------------------


def handle_event(
    key: str | None,
    value: Any,
    partition: int,
    offset: int,
    headers: list[tuple[str, bytes]] | None,
) -> None:
    """Handle a consumed event with deduplication.

    The dedup flow:
    1. Extract event_id from the message.
    2. Check if event_id is in the dedup store.
    3. If duplicate -> log, skip, and return (offset will be committed
       by BaseConsumer after this handler returns).
    4. If new -> write to external system, record event_id in dedup store.
    """
    if not isinstance(value, dict):
        log_error(f"Unexpected value type: {type(value)}. Skipping.")
        stats["errors"] += 1
        return

    event_id = value.get("event_id", "unknown")
    event_type = value.get("event_type", "unknown")
    payload = value.get("payload", {})

    # ---- Step 1: Dedup check ----
    # In production with a DB, this would be:
    #   SELECT 1 FROM processed_events WHERE event_id = %s
    # Or better, use an upsert in the write step itself.
    if event_id in _processed_event_ids:
        log_info(
            f"[SKIPPED DUPLICATE] event_id={event_id} | "
            f"type={event_type} | partition={partition} | offset={offset}"
        )
        stats["skipped_duplicate"] += 1
        return

    # ---- Step 2: Process the event (write to external system) ----
    log_info(
        f"[PROCESSING] event_id={event_id} | type={event_type} | "
        f"partition={partition} | offset={offset}"
    )

    success = write_to_external_system(event_id, payload)

    if not success:
        # In production, you might raise an exception here to prevent
        # the offset from being committed, causing a retry on the next
        # poll.  Or route to a DLQ.
        log_error(f"External write failed for event_id={event_id}. Will be retried.")
        stats["errors"] += 1
        return

    # ---- Step 3: Record event_id in dedup store ----
    # IMPORTANT: Record AFTER the external write succeeds.  If we record
    # before and the write fails, we would skip the event on retry.
    #
    # The ideal production pattern is an atomic operation:
    #   BEGIN TRANSACTION;
    #     INSERT INTO results (...) VALUES (...);
    #     INSERT INTO processed_events (event_id) VALUES (%s);
    #   COMMIT;
    #
    # This ensures the write and the dedup record are atomic.
    _processed_event_ids.add(event_id)
    stats["processed"] += 1


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    log_info("=== Consumer with Event ID Deduplication ===")
    log_info(
        "This consumer uses at-least-once delivery from Kafka combined with "
        "application-level dedup to achieve effectively-once processing for "
        "external system writes."
    )
    log_info(f"Consuming from '{TOPIC}' with group '{GROUP_ID}'")

    consumer = BaseConsumer(group_id=GROUP_ID)
    consumer.consume_loop(
        topics=[TOPIC],
        handler_fn=handle_event,
        max_messages=10,
    )

    log_info("--- Summary ---")
    log_info(
        f"Processed: {stats['processed']} | "
        f"Skipped duplicates: {stats['skipped_duplicate']} | "
        f"Errors: {stats['errors']}"
    )


if __name__ == "__main__":
    main()
