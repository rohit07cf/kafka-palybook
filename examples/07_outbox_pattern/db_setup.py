"""Create the SQLite database with orders and outbox tables.

Run this once before app.py and relay.py to initialise the schema.
"""

from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

# ---------------------------------------------------------------------------
# Path setup so we can import the common package from the repo root.
# ---------------------------------------------------------------------------
REPO_ROOT = str(Path(__file__).resolve().parents[2])
sys.path.insert(0, REPO_ROOT)

from common.logging_utils import log_info

# ---------------------------------------------------------------------------
# Database path (co-located with this script for simplicity).
# ---------------------------------------------------------------------------
DB_PATH = str(Path(__file__).resolve().parent / "outbox_demo.db")

# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------

ORDERS_TABLE = """
CREATE TABLE IF NOT EXISTS orders (
    order_id    TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL,
    product     TEXT NOT NULL,
    quantity    INTEGER NOT NULL,
    total_price REAL NOT NULL,
    created_at  TEXT NOT NULL
);
"""

OUTBOX_TABLE = """
CREATE TABLE IF NOT EXISTS outbox (
    event_id    TEXT PRIMARY KEY,
    topic       TEXT NOT NULL,
    key         TEXT NOT NULL,
    payload     TEXT NOT NULL,
    created_at  TEXT NOT NULL,
    published   INTEGER NOT NULL DEFAULT 0
);
"""


# ---------------------------------------------------------------------------
# Setup function
# ---------------------------------------------------------------------------


def setup_database(db_path: str = DB_PATH) -> None:
    """Create the orders and outbox tables if they do not exist."""
    conn = sqlite3.connect(db_path)
    try:
        cursor = conn.cursor()
        cursor.execute(ORDERS_TABLE)
        cursor.execute(OUTBOX_TABLE)
        conn.commit()
        log_info(f"Database initialised at {db_path}")
        log_info("Tables created: orders, outbox")
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    log_info("=== Outbox Pattern: Database Setup ===")
    setup_database()
    log_info("Done. You can now run app.py to create orders.")


if __name__ == "__main__":
    main()
