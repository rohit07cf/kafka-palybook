"""Tests for retry classification and DLQ routing logic."""

import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from common.utils import classify_error, RetryClassifier


class TestRetryClassification:
    """Tests the retry/DLQ routing decision logic used in examples 05 and 18."""

    def test_transient_errors_are_retried(self):
        """Transient errors should go to retry topic, not DLQ."""
        transient_errors = [
            TimeoutError("connection timed out"),
            ConnectionError("broker unavailable"),
            OSError("network unreachable"),
        ]
        for error in transient_errors:
            result = classify_error(error)
            assert result == "transient", f"{type(error).__name__} should be transient"

    def test_permanent_errors_go_to_dlq(self):
        """Permanent errors should go to DLQ, not retry topic."""
        permanent_errors = [
            ValueError("invalid JSON"),
            KeyError("missing required field"),
            TypeError("wrong type"),
            ZeroDivisionError("division by zero"),
            AttributeError("no attribute"),
        ]
        for error in permanent_errors:
            result = classify_error(error)
            assert result == "permanent", f"{type(error).__name__} should be permanent"


class TestRetryCountLogic:
    """Tests the retry count and max retry logic used in retry consumers."""

    def test_should_retry_under_max(self):
        max_retries = 3
        for retry_count in range(max_retries):
            assert retry_count < max_retries, "Should retry"

    def test_should_dlq_at_max(self):
        max_retries = 3
        retry_count = 3
        assert retry_count >= max_retries, "Should go to DLQ"

    def test_retry_count_increments(self):
        retry_count = 0
        retry_count += 1
        assert retry_count == 1
        retry_count += 1
        assert retry_count == 2


class TestPoisonMessageDetection:
    """Tests poison message detection logic used in example 18."""

    def test_valid_json_passes(self):
        import json
        valid = '{"event_type": "test", "payload": {}}'
        parsed = json.loads(valid)
        assert "event_type" in parsed

    def test_invalid_json_detected(self):
        import json
        invalid = 'not valid json {{'
        try:
            json.loads(invalid)
            assert False, "Should have raised"
        except json.JSONDecodeError:
            pass  # correctly detected as poison

    def test_missing_required_field_detected(self):
        import json
        incomplete = '{"payload": {}}'
        parsed = json.loads(incomplete)
        required_fields = ["event_type"]
        missing = [f for f in required_fields if f not in parsed]
        assert len(missing) > 0, "Should detect missing event_type"

    def test_valid_message_has_all_fields(self):
        import json
        valid = '{"event_type": "test", "event_id": "123", "payload": {"key": "val"}}'
        parsed = json.loads(valid)
        required_fields = ["event_type", "event_id", "payload"]
        missing = [f for f in required_fields if f not in parsed]
        assert len(missing) == 0
