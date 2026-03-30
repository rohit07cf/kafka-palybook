"""Tests for common/utils.py — deduplication, retry classification, partition keys."""

import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from common.utils import (
    InMemoryDeduplicator,
    RetryClassifier,
    PartitionKeyHelper,
    classify_error,
    generate_event_id,
)


# ------------------------------------------------------------------
# generate_event_id
# ------------------------------------------------------------------

class TestGenerateEventId:
    def test_returns_string(self):
        eid = generate_event_id()
        assert isinstance(eid, str)

    def test_unique_ids(self):
        ids = {generate_event_id() for _ in range(100)}
        assert len(ids) == 100, "event IDs should be unique"

    def test_uuid_format(self):
        eid = generate_event_id()
        parts = eid.split("-")
        assert len(parts) == 5, "should be UUID4 format (5 groups)"


# ------------------------------------------------------------------
# InMemoryDeduplicator
# ------------------------------------------------------------------

class TestInMemoryDeduplicator:
    def test_new_event_is_not_duplicate(self):
        dedup = InMemoryDeduplicator()
        assert dedup.is_duplicate("event-001") is False

    def test_processed_event_is_duplicate(self):
        dedup = InMemoryDeduplicator()
        dedup.mark_processed("event-001")
        assert dedup.is_duplicate("event-001") is True

    def test_different_events_are_independent(self):
        dedup = InMemoryDeduplicator()
        dedup.mark_processed("event-001")
        assert dedup.is_duplicate("event-002") is False

    def test_multiple_marks_idempotent(self):
        dedup = InMemoryDeduplicator()
        dedup.mark_processed("event-001")
        dedup.mark_processed("event-001")
        assert dedup.is_duplicate("event-001") is True

    def test_large_volume(self):
        dedup = InMemoryDeduplicator()
        for i in range(1000):
            dedup.mark_processed(f"event-{i}")
        assert dedup.is_duplicate("event-0") is True
        assert dedup.is_duplicate("event-999") is True
        assert dedup.is_duplicate("event-1000") is False


# ------------------------------------------------------------------
# RetryClassifier
# ------------------------------------------------------------------

class TestRetryClassifier:
    def test_timeout_is_retryable(self):
        classifier = RetryClassifier()
        assert classifier.is_retryable(TimeoutError("timed out")) is True

    def test_connection_error_is_retryable(self):
        classifier = RetryClassifier()
        assert classifier.is_retryable(ConnectionError("refused")) is True

    def test_os_error_is_retryable(self):
        classifier = RetryClassifier()
        assert classifier.is_retryable(OSError("network down")) is True

    def test_value_error_is_permanent(self):
        classifier = RetryClassifier()
        assert classifier.is_retryable(ValueError("bad data")) is False

    def test_key_error_is_permanent(self):
        classifier = RetryClassifier()
        assert classifier.is_retryable(KeyError("missing")) is False

    def test_runtime_error_is_permanent(self):
        classifier = RetryClassifier()
        assert classifier.is_retryable(RuntimeError("bug")) is False

    def test_generic_exception_is_permanent(self):
        classifier = RetryClassifier()
        assert classifier.is_retryable(Exception("unknown")) is False


# ------------------------------------------------------------------
# classify_error (function-level)
# ------------------------------------------------------------------

class TestClassifyError:
    def test_timeout_transient(self):
        assert classify_error(TimeoutError()) == "transient"

    def test_connection_transient(self):
        assert classify_error(ConnectionError()) == "transient"

    def test_value_error_permanent(self):
        assert classify_error(ValueError()) == "permanent"

    def test_type_error_permanent(self):
        assert classify_error(TypeError()) == "permanent"


# ------------------------------------------------------------------
# PartitionKeyHelper
# ------------------------------------------------------------------

class TestPartitionKeyHelper:
    def test_consistent_key(self):
        key1 = PartitionKeyHelper.consistent_partition_key("order", "123")
        key2 = PartitionKeyHelper.consistent_partition_key("order", "123")
        assert key1 == key2

    def test_different_entities_different_keys(self):
        key1 = PartitionKeyHelper.consistent_partition_key("order", "123")
        key2 = PartitionKeyHelper.consistent_partition_key("order", "456")
        assert key1 != key2

    def test_different_types_different_keys(self):
        key1 = PartitionKeyHelper.consistent_partition_key("order", "123")
        key2 = PartitionKeyHelper.consistent_partition_key("payment", "123")
        assert key1 != key2

    def test_key_format(self):
        key = PartitionKeyHelper.consistent_partition_key("order", "abc-123")
        assert key == "order:abc-123"

    def test_empty_id_still_works(self):
        key = PartitionKeyHelper.consistent_partition_key("order", "")
        assert key == "order:"
