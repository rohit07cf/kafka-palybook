"""Idempotent consumer using SQLite as a persistent dedup store.

This demonstrates the production pattern: a durable database table tracks
which event_ids have already been processed.  Unlike the in-memory
deduplicator this survives consumer restarts.
"""

from __future__ import annotations

import sqlite3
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
TOPIC = "order-payments"
GROUP_ID = "idempotent-consumer-db-group"
DB_PATH = str(Path(__file__).resolve().parent / "processed_events.db")

# ---------------------------------------------------------------------------
# SQLite dedup store
# ---------------------------------------------------------------------------


class SQLiteDeduplicator:
    """Persistent deduplication backed by a local SQLite database.

    Stores processed event_ids in a ``processed_events`` table.  Suitable
    for single-node consumers that need dedup state to survive restarts.
    For multi-node deployments, replace with PostgreSQL or Redis.
    """

    def __init__(self, db_path: str) -> None:
        self._conn = sqlite3.connect(db_path)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS processed_events (
                event_id   TEXT PRIMARY KEY,
                processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        self._conn.commit()

    def is_duplicate(self, event_id: str) -> bool:
        """Return True if the event_id has already been processed."""
        cursor = self._conn.execute(
            "SELECT 1 FROM processed_events WHERE event_id = ?",
            (event_id,),
        )
        return cursor.fetchone() is not None

    def mark_processed(self, event_id: str) -> None:
        """Record the event_id as processed."""
        self._conn.execute(
            "INSERT OR IGNORE INTO processed_events (event_id) VALUES (?)",
            (event_id,),
        )
        self._conn.commit()

    def close(self) -> None:
        """Close the database connection."""
        self._conn.close()

    def count(self) -> int:
        """Return the number of processed events."""
        cursor = self._conn.execute("SELECT COUNT(*) FROM processed_events")
        return cursor.fetchone()[0]


# ---------------------------------------------------------------------------
# Deduplicator and stats
# ---------------------------------------------------------------------------
dedup = SQLiteDeduplicator(DB_PATH)
stats = {"processed": 0, "skipped": 0}

# ---------------------------------------------------------------------------
# Message handler
# ---------------------------------------------------------------------------


def handle_payment(
    key: str | None,
    value: Any,
    partition: int,
    offset: int,
    headers: list[tuple[str, bytes]] | None,
) -> None:
    """Handle a single order-payments message with SQLite dedup check."""
    if not isinstance(value, dict):
        log_error(f"Unexpected value type: {type(value)}. Skipping.")
        return

    event_id = value.get("event_id", "unknown")
    payload = value.get("payload", {})
    order_id = payload.get("order_id", key or "unknown")
    amount = payload.get("amount", 0)
    currency = payload.get("currency", "???")

    # ---- Dedup check ----
    if dedup.is_duplicate(event_id):
        log_info(
            f"[SKIPPED DUPLICATE] event_id={event_id} | "
            f"order_id={order_id} | amount={amount} {currency} | "
            f"partition={partition} offset={offset}"
        )
        stats["skipped"] += 1
        return

    # ---- Process the event ----
    log_info(
        f"[PROCESSED] event_id={event_id} | "
        f"order_id={order_id} | amount={amount} {currency} | "
        f"partition={partition} offset={offset}"
    )

    # Persist the event_id so it survives restarts.
    dedup.mark_processed(event_id)
    stats["processed"] += 1


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    log_info("=== Idempotent Consumer (SQLite Dedup Store) ===")
    log_info(f"Consuming from '{TOPIC}' with group '{GROUP_ID}'")
    log_info(f"Dedup database: {DB_PATH}")

    try:
        consumer = BaseConsumer(group_id=GROUP_ID)
        consumer.consume_loop(
            topics=[TOPIC],
            handler_fn=handle_payment,
            max_messages=13,  # 10 unique + 3 duplicates
        )
    finally:
        total_in_db = dedup.count()
        dedup.close()

    log_info("--- Summary ---")
    log_info(f"Processed: {stats['processed']} | Skipped duplicates: {stats['skipped']}")
    log_info(f"Total unique events in SQLite: {total_in_db}")


if __name__ == "__main__":
    main()
