"""Pydantic base schemas for Kafka events."""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from typing import Any

from pydantic import BaseModel, Field, model_serializer


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class BaseEvent(BaseModel):
    """Base schema for all Kafka events.

    Provides automatic ``event_id`` generation, UTC timestamps, and
    convenient JSON-bytes serialisation helpers.
    """

    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    event_type: str
    event_version: int = 1
    occurred_at: datetime = Field(default_factory=_utcnow)
    payload: dict[str, Any] = Field(default_factory=dict)

    model_config = {"json_encoders": {datetime: lambda v: v.isoformat()}}

    # ------------------------------------------------------------------
    # Serialisation helpers
    # ------------------------------------------------------------------

    def to_json_bytes(self) -> bytes:
        """Serialize the event to UTF-8 JSON bytes."""
        return self.model_dump_json().encode("utf-8")

    @classmethod
    def from_json_bytes(cls, data: bytes) -> "BaseEvent":
        """Deserialize an event from UTF-8 JSON bytes."""
        return cls.model_validate_json(data)

    # Allow subclasses to add extra fields transparently.
    model_config = {"populate_by_name": True}
