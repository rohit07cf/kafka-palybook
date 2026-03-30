"""Tests for aggregation logic used in clickstream (example 09) and inventory (example 10)."""

import sys
import os
from collections import defaultdict
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))


# ------------------------------------------------------------------
# Tumbling window aggregation (clickstream pattern)
# ------------------------------------------------------------------

def get_window_key(timestamp: float, window_seconds: int = 10) -> int:
    """Return the start of the tumbling window containing this timestamp."""
    return int(timestamp // window_seconds) * window_seconds


class TestTumblingWindowAggregation:
    def test_same_window(self):
        t1 = 1000.0
        t2 = 1005.0
        assert get_window_key(t1) == get_window_key(t2)

    def test_different_windows(self):
        t1 = 1000.0
        t2 = 1010.0
        assert get_window_key(t1) != get_window_key(t2)

    def test_window_boundary(self):
        assert get_window_key(9.9) == 0
        assert get_window_key(10.0) == 10
        assert get_window_key(19.9) == 10
        assert get_window_key(20.0) == 20

    def test_aggregate_counts(self):
        events = [
            ("/home", 1000.1),
            ("/home", 1002.5),
            ("/about", 1003.0),
            ("/home", 1011.0),  # next window
        ]
        counts = defaultdict(lambda: defaultdict(int))
        for page, ts in events:
            window = get_window_key(ts)
            counts[window][page] += 1

        assert counts[1000]["/home"] == 2
        assert counts[1000]["/about"] == 1
        assert counts[1010]["/home"] == 1

    def test_custom_window_size(self):
        assert get_window_key(25.0, window_seconds=30) == 0
        assert get_window_key(30.0, window_seconds=30) == 30
        assert get_window_key(59.9, window_seconds=30) == 30


# ------------------------------------------------------------------
# Inventory state aggregation (inventory by key pattern)
# ------------------------------------------------------------------

class TestInventoryAggregation:
    def test_stock_operations(self):
        stock = defaultdict(int)
        events = [
            ("product-001", "stock_received", 100),
            ("product-001", "stock_reserved", -5),
            ("product-001", "stock_reserved", -3),
            ("product-001", "stock_shipped", -5),
        ]
        for product_id, event_type, quantity in events:
            stock[product_id] += quantity

        assert stock["product-001"] == 87

    def test_multiple_products_independent(self):
        stock = defaultdict(int)
        events = [
            ("product-001", "stock_received", 100),
            ("product-002", "stock_received", 50),
            ("product-001", "stock_reserved", -10),
            ("product-002", "stock_reserved", -5),
        ]
        for product_id, event_type, quantity in events:
            stock[product_id] += quantity

        assert stock["product-001"] == 90
        assert stock["product-002"] == 45

    def test_stock_can_go_negative(self):
        """In some systems, overselling is possible. Stock can go negative."""
        stock = defaultdict(int)
        stock["product-001"] += 10
        stock["product-001"] -= 15
        assert stock["product-001"] == -5

    def test_ordering_matters(self):
        """Out-of-order events produce different results — this is why key-based partitioning matters."""
        # Correct order
        stock_correct = 0
        stock_correct += 100   # received
        stock_correct -= 10    # reserved
        assert stock_correct == 90

        # If we only see the reserve first (out of order), state is wrong temporarily
        stock_wrong = 0
        stock_wrong -= 10     # reserved (before received!)
        assert stock_wrong == -10  # temporarily wrong


# ------------------------------------------------------------------
# Latest-value-per-key (compacted topic pattern)
# ------------------------------------------------------------------

class TestLatestValuePerKey:
    def test_last_write_wins(self):
        state = {}
        updates = [
            ("user-001", {"name": "Alice", "email": "alice@v1.com"}),
            ("user-002", {"name": "Bob", "email": "bob@v1.com"}),
            ("user-001", {"name": "Alice", "email": "alice@v2.com"}),  # update
        ]
        for key, value in updates:
            state[key] = value

        assert state["user-001"]["email"] == "alice@v2.com"
        assert state["user-002"]["email"] == "bob@v1.com"

    def test_delete_via_tombstone(self):
        state = {}
        state["user-001"] = {"name": "Alice"}
        state["user-001"] = None  # tombstone
        assert state["user-001"] is None

    def test_rebuild_from_scratch(self):
        """Simulates a new consumer rebuilding state from a compacted topic."""
        log = [
            ("user-001", {"name": "Alice", "v": 1}),
            ("user-002", {"name": "Bob", "v": 1}),
            ("user-001", {"name": "Alice Updated", "v": 2}),
            ("user-003", {"name": "Charlie", "v": 1}),
            ("user-002", {"name": "Bob Updated", "v": 2}),
        ]
        state = {}
        for key, value in log:
            state[key] = value

        assert len(state) == 3
        assert state["user-001"]["v"] == 2
        assert state["user-002"]["v"] == 2
        assert state["user-003"]["v"] == 1


# ------------------------------------------------------------------
# Correlation ID matching (request-response pattern)
# ------------------------------------------------------------------

class TestCorrelationIdMatching:
    def test_match_response_to_request(self):
        pending = {
            "corr-001": {"request": "check credit for user-A"},
            "corr-002": {"request": "check credit for user-B"},
        }
        response = {"correlation_id": "corr-001", "score": 750}
        corr_id = response["correlation_id"]
        assert corr_id in pending
        matched = pending.pop(corr_id)
        assert matched["request"] == "check credit for user-A"
        assert "corr-001" not in pending

    def test_unmatched_response_ignored(self):
        pending = {"corr-001": {"request": "check credit"}}
        response = {"correlation_id": "corr-999", "score": 500}
        assert response["correlation_id"] not in pending
