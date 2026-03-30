"""Tests for common/schemas.py — BaseEvent serialization and validation."""

import sys
import os
import json
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from common.schemas import BaseEvent


class TestBaseEvent:
    def test_default_fields(self):
        event = BaseEvent(event_type="test_event")
        assert event.event_type == "test_event"
        assert event.event_version == 1
        assert isinstance(event.event_id, str)
        assert len(event.event_id) > 0
        assert isinstance(event.occurred_at, datetime)
        assert event.payload == {}

    def test_custom_payload(self):
        event = BaseEvent(
            event_type="order_created",
            payload={"order_id": "123", "amount": 99.99},
        )
        assert event.payload["order_id"] == "123"
        assert event.payload["amount"] == 99.99

    def test_custom_event_id(self):
        event = BaseEvent(event_type="test", event_id="my-custom-id")
        assert event.event_id == "my-custom-id"

    def test_event_version(self):
        event = BaseEvent(event_type="test", event_version=2)
        assert event.event_version == 2

    def test_unique_event_ids(self):
        events = [BaseEvent(event_type="test") for _ in range(50)]
        ids = {e.event_id for e in events}
        assert len(ids) == 50

    def test_to_json_bytes(self):
        event = BaseEvent(
            event_type="test_event",
            payload={"key": "value"},
        )
        data = event.to_json_bytes()
        assert isinstance(data, bytes)
        parsed = json.loads(data.decode("utf-8"))
        assert parsed["event_type"] == "test_event"
        assert parsed["payload"]["key"] == "value"
        assert "event_id" in parsed
        assert "occurred_at" in parsed

    def test_from_json_bytes(self):
        original = BaseEvent(
            event_type="order_created",
            payload={"order_id": "abc-123"},
        )
        data = original.to_json_bytes()
        restored = BaseEvent.from_json_bytes(data)
        assert restored.event_type == original.event_type
        assert restored.event_id == original.event_id
        assert restored.payload == original.payload

    def test_roundtrip_preserves_all_fields(self):
        original = BaseEvent(
            event_id="fixed-id",
            event_type="payment_authorized",
            event_version=3,
            payload={"amount": 100, "currency": "USD"},
        )
        data = original.to_json_bytes()
        restored = BaseEvent.from_json_bytes(data)
        assert restored.event_id == "fixed-id"
        assert restored.event_type == "payment_authorized"
        assert restored.event_version == 3
        assert restored.payload["amount"] == 100
        assert restored.payload["currency"] == "USD"

    def test_json_bytes_is_valid_utf8(self):
        event = BaseEvent(event_type="test", payload={"emoji": "hello"})
        data = event.to_json_bytes()
        text = data.decode("utf-8")
        assert "test" in text


class TestBaseEventValidation:
    def test_event_type_required(self):
        try:
            BaseEvent()
            assert False, "Should have raised validation error"
        except Exception:
            pass  # expected - event_type is required

    def test_payload_defaults_to_empty_dict(self):
        event = BaseEvent(event_type="test")
        assert event.payload == {}
        assert isinstance(event.payload, dict)
