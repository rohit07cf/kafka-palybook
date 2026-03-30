"""Order service that writes orders and outbox events in a single DB transaction.

For each order, a single SQLite transaction inserts:
1. A row into the ``orders`` table (business data).
2. A row into the ``outbox`` table (event to be relayed to Kafka).

If either insert fails, both are rolled back -- no partial state.
"""

from __future__ import annotations

import json
import random
import sqlite3
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

# ---------------------------------------------------------------------------
# Path setup so we can import the common package from the repo root.
# ---------------------------------------------------------------------------
REPO_ROOT = str(Path(__file__).resolve().parents[2])
sys.path.insert(0, REPO_ROOT)

from common.logging_utils import log_info, log_error

from db_setup import DB_PATH, setup_database

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
OUTBOX_TOPIC = "order-events-outbox"
NUM_ORDERS = 10

PRODUCTS = [
    ("Mechanical Keyboard", 89.99),
    ("USB-C Hub", 34.50),
    ("Monitor Stand", 45.00),
    ("Wireless Mouse", 29.99),
    ("Laptop Sleeve", 19.95),
    ("Webcam HD", 59.99),
    ("Desk Lamp", 42.00),
    ("Cable Organizer", 12.50),
    ("Headphone Stand", 24.99),
    ("Screen Protector", 9.99),
]


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _utcnow() -> str:
    """Return the current UTC time as an ISO-8601 string."""
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def create_order(conn: sqlite3.Connection, index: int) -> None:
    """Create a single order with a matching outbox entry in one transaction.

    Both the ``orders`` insert and the ``outbox`` insert happen inside
    the same SQLite transaction (implicit via ``conn`` without autocommit).
    """
    order_id = str(uuid.uuid4())
    customer_id = f"cust-{random.randint(1000, 9999)}"
    product, unit_price = PRODUCTS[index % len(PRODUCTS)]
    quantity = random.randint(1, 5)
    total_price = round(unit_price * quantity, 2)
    created_at = _utcnow()

    # Build the event payload that will be published to Kafka.
    event_id = str(uuid.uuid4())
    event_payload = json.dumps({
        "event_id": event_id,
        "event_type": "order_created",
        "event_version": 1,
        "occurred_at": created_at,
        "payload": {
            "order_id": order_id,
            "customer_id": customer_id,
            "product": product,
            "quantity": quantity,
            "total_price": total_price,
        },
    })

    cursor = conn.cursor()

    # --- Single transaction: order + outbox ---
    cursor.execute(
        "INSERT INTO orders (order_id, customer_id, product, quantity, total_price, created_at) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        (order_id, customer_id, product, quantity, total_price, created_at),
    )

    cursor.execute(
        "INSERT INTO outbox (event_id, topic, key, payload, created_at, published) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        (event_id, OUTBOX_TOPIC, order_id, event_payload, created_at, 0),
    )

    conn.commit()

    log_info(
        f"Order created: order_id={order_id}, product={product}, "
        f"qty={quantity}, total={total_price}, event_id={event_id}"
    )


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    log_info("=== Outbox Pattern: Order Service ===")

    # Ensure the database and tables exist.
    setup_database()

    conn = sqlite3.connect(DB_PATH)
    try:
        for i in range(NUM_ORDERS):
            try:
                create_order(conn, i)
            except sqlite3.Error as exc:
                conn.rollback()
                log_error(f"Failed to create order #{i + 1}", exc)

        # Show summary.
        cursor = conn.cursor()
        order_count = cursor.execute("SELECT COUNT(*) FROM orders").fetchone()[0]
        outbox_count = cursor.execute(
            "SELECT COUNT(*) FROM outbox WHERE published = 0"
        ).fetchone()[0]

        log_info(f"Total orders in DB: {order_count}")
        log_info(f"Unpublished outbox events: {outbox_count}")
        log_info("Run relay.py to publish outbox events to Kafka.")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
