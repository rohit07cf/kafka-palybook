"""Outbox relay process that polls the outbox table and publishes to Kafka.

Runs in a continuous loop:
1. Query the outbox table for rows where ``published = 0``.
2. For each row, publish the event to the Kafka topic stored in the row.
3. Mark the row as ``published = 1`` in the database.
4. Sleep for 1 second before the next poll cycle.

The relay provides **at-least-once** delivery: if it crashes after
publishing to Kafka but before updating the database, the event will
be published again on the next cycle.  Consumers must be idempotent.
"""

from __future__ import annotations

import signal
import sqlite3
import sys
import time
from pathlib import Path
from typing import Any

# ---------------------------------------------------------------------------
# Path setup so we can import the common package from the repo root.
# ---------------------------------------------------------------------------
REPO_ROOT = str(Path(__file__).resolve().parents[2])
sys.path.insert(0, REPO_ROOT)

from common.base_producer import BaseProducer
from common.logging_utils import log_info, log_error

from db_setup import DB_PATH

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
POLL_INTERVAL_SECONDS = 1.0
BATCH_SIZE = 50  # Max rows to process per poll cycle.

# ---------------------------------------------------------------------------
# Graceful shutdown
# ---------------------------------------------------------------------------
_running = True


def _signal_handler(signum: int, frame: Any) -> None:
    global _running
    log_info(f"Received signal {signum}, shutting down relay...")
    _running = False


signal.signal(signal.SIGINT, _signal_handler)
signal.signal(signal.SIGTERM, _signal_handler)


# ---------------------------------------------------------------------------
# Relay logic
# ---------------------------------------------------------------------------


def fetch_unpublished(conn: sqlite3.Connection) -> list[tuple[str, str, str, str]]:
    """Return up to BATCH_SIZE unpublished outbox rows.

    Each row is a tuple of (event_id, topic, key, payload).
    """
    cursor = conn.cursor()
    cursor.execute(
        "SELECT event_id, topic, key, payload FROM outbox "
        "WHERE published = 0 ORDER BY created_at ASC LIMIT ?",
        (BATCH_SIZE,),
    )
    return cursor.fetchall()


def mark_published(conn: sqlite3.Connection, event_id: str) -> None:
    """Mark an outbox row as published."""
    conn.execute("UPDATE outbox SET published = 1 WHERE event_id = ?", (event_id,))
    conn.commit()


def relay_cycle(conn: sqlite3.Connection, producer: BaseProducer) -> int:
    """Run one poll-publish-mark cycle.  Returns the number of events relayed."""
    rows = fetch_unpublished(conn)
    if not rows:
        return 0

    relayed = 0
    for event_id, topic, key, payload in rows:
        try:
            # Publish to Kafka.
            producer.produce(
                topic=topic,
                value=payload.encode("utf-8"),
                key=key,
            )
            # Flush to ensure delivery before marking as published.
            producer.flush(timeout=5.0)

            # Mark as published in the database.
            mark_published(conn, event_id)

            log_info(
                f"Relayed event: event_id={event_id}, topic={topic}, key={key}"
            )
            relayed += 1

        except Exception as exc:
            log_error(f"Failed to relay event_id={event_id}", exc)
            # Do not mark as published -- it will be retried on the next cycle.

    return relayed


# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------


def main() -> None:
    log_info("=== Outbox Pattern: Relay Process ===")
    log_info(f"Polling interval: {POLL_INTERVAL_SECONDS}s | Batch size: {BATCH_SIZE}")
    log_info(f"Database: {DB_PATH}")

    conn = sqlite3.connect(DB_PATH)
    producer = BaseProducer()

    try:
        while _running:
            relayed = relay_cycle(conn, producer)
            if relayed > 0:
                log_info(f"Poll cycle complete: relayed {relayed} event(s)")
            time.sleep(POLL_INTERVAL_SECONDS)
    finally:
        producer.flush()
        conn.close()
        log_info("Relay shut down.")


if __name__ == "__main__":
    main()
