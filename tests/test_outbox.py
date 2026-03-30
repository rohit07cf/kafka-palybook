"""Tests for outbox pattern logic — simulates the relay selection used in example 07."""

import sys
import os
import sqlite3
import json
import tempfile
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))


def create_test_db(db_path: str):
    """Create a test SQLite database with outbox table."""
    conn = sqlite3.connect(db_path)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS outbox (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            event_id TEXT NOT NULL,
            topic TEXT NOT NULL,
            key TEXT,
            payload TEXT NOT NULL,
            created_at TEXT NOT NULL,
            published INTEGER DEFAULT 0
        )
    """)
    conn.commit()
    return conn


def insert_outbox_row(conn, event_id: str, topic: str, key: str, payload: dict, published: bool = False):
    """Insert a row into the outbox table."""
    conn.execute(
        "INSERT INTO outbox (event_id, topic, key, payload, created_at, published) VALUES (?, ?, ?, ?, ?, ?)",
        (event_id, topic, key, json.dumps(payload), datetime.now(timezone.utc).isoformat(), int(published)),
    )
    conn.commit()


def get_unpublished_rows(conn):
    """Select unpublished outbox rows (the relay query)."""
    cursor = conn.execute(
        "SELECT id, event_id, topic, key, payload FROM outbox WHERE published = 0 ORDER BY id"
    )
    return cursor.fetchall()


def mark_published(conn, row_id: int):
    """Mark an outbox row as published."""
    conn.execute("UPDATE outbox SET published = 1 WHERE id = ?", (row_id,))
    conn.commit()


class TestOutboxRelay:
    def setup_method(self):
        self.tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        self.db_path = self.tmp.name
        self.tmp.close()
        self.conn = create_test_db(self.db_path)

    def teardown_method(self):
        self.conn.close()
        os.unlink(self.db_path)

    def test_unpublished_rows_selected(self):
        insert_outbox_row(self.conn, "evt-1", "orders", "order-1", {"action": "create"})
        insert_outbox_row(self.conn, "evt-2", "orders", "order-2", {"action": "create"})
        rows = get_unpublished_rows(self.conn)
        assert len(rows) == 2

    def test_published_rows_excluded(self):
        insert_outbox_row(self.conn, "evt-1", "orders", "order-1", {"action": "create"}, published=True)
        insert_outbox_row(self.conn, "evt-2", "orders", "order-2", {"action": "create"}, published=False)
        rows = get_unpublished_rows(self.conn)
        assert len(rows) == 1
        assert rows[0][1] == "evt-2"

    def test_mark_published_removes_from_selection(self):
        insert_outbox_row(self.conn, "evt-1", "orders", "order-1", {"action": "create"})
        rows = get_unpublished_rows(self.conn)
        assert len(rows) == 1
        mark_published(self.conn, rows[0][0])
        rows = get_unpublished_rows(self.conn)
        assert len(rows) == 0

    def test_ordering_preserved(self):
        insert_outbox_row(self.conn, "evt-1", "orders", "order-1", {"action": "create"})
        insert_outbox_row(self.conn, "evt-2", "orders", "order-1", {"action": "update"})
        insert_outbox_row(self.conn, "evt-3", "orders", "order-1", {"action": "ship"})
        rows = get_unpublished_rows(self.conn)
        event_ids = [r[1] for r in rows]
        assert event_ids == ["evt-1", "evt-2", "evt-3"], "Outbox relay must preserve insertion order"

    def test_payload_roundtrip(self):
        payload = {"order_id": "abc", "items": [{"sku": "X", "qty": 2}], "total": 49.99}
        insert_outbox_row(self.conn, "evt-1", "orders", "order-1", payload)
        rows = get_unpublished_rows(self.conn)
        restored = json.loads(rows[0][4])
        assert restored == payload

    def test_empty_outbox(self):
        rows = get_unpublished_rows(self.conn)
        assert len(rows) == 0

    def test_atomic_business_and_outbox_write(self):
        """Simulate the core outbox guarantee: business row + outbox row in one transaction."""
        self.conn.execute("CREATE TABLE IF NOT EXISTS orders (id TEXT PRIMARY KEY, status TEXT)")
        self.conn.execute("BEGIN")
        self.conn.execute("INSERT INTO orders (id, status) VALUES ('order-1', 'created')")
        self.conn.execute(
            "INSERT INTO outbox (event_id, topic, key, payload, created_at, published) VALUES (?, ?, ?, ?, ?, ?)",
            ("evt-1", "orders", "order-1", '{"status": "created"}', datetime.now(timezone.utc).isoformat(), 0),
        )
        self.conn.commit()

        # Both should exist
        order = self.conn.execute("SELECT * FROM orders WHERE id = 'order-1'").fetchone()
        outbox = get_unpublished_rows(self.conn)
        assert order is not None
        assert len(outbox) == 1


class TestOutboxIdempotentRelay:
    """Test that relay can be run multiple times safely."""

    def setup_method(self):
        self.tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        self.db_path = self.tmp.name
        self.tmp.close()
        self.conn = create_test_db(self.db_path)

    def teardown_method(self):
        self.conn.close()
        os.unlink(self.db_path)

    def test_relay_is_idempotent(self):
        insert_outbox_row(self.conn, "evt-1", "orders", "order-1", {"action": "create"})

        # First relay pass
        rows = get_unpublished_rows(self.conn)
        assert len(rows) == 1
        mark_published(self.conn, rows[0][0])

        # Second relay pass — should find nothing
        rows = get_unpublished_rows(self.conn)
        assert len(rows) == 0
