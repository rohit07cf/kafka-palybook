"""Small helper utilities for the Kafka playbook."""

from __future__ import annotations

import uuid
from typing import Set

from confluent_kafka import KafkaError, KafkaException


def generate_event_id() -> str:
    """Return a new random UUID string suitable for use as an event id."""
    return str(uuid.uuid4())


# ------------------------------------------------------------------
# Error classification
# ------------------------------------------------------------------

# Kafka error codes generally considered transient (broker unavailable,
# request timed out, coordinator load in progress, etc.).
_TRANSIENT_CODES: set[int] = {
    KafkaError._TRANSPORT,
    KafkaError._TIMED_OUT,
    KafkaError._MSG_TIMED_OUT,
    KafkaError.REQUEST_TIMED_OUT,
    KafkaError.NOT_LEADER_FOR_PARTITION,
    KafkaError.LEADER_NOT_AVAILABLE,
    KafkaError.COORDINATOR_NOT_AVAILABLE,
    KafkaError.COORDINATOR_LOAD_IN_PROGRESS,
    KafkaError._ALL_BROKERS_DOWN,
}


def classify_error(exception: BaseException) -> str:
    """Classify an exception as ``"transient"`` or ``"permanent"``.

    Uses a simple heuristic: if the exception wraps a Kafka error code
    known to be retriable, it is transient; everything else is permanent.
    """
    if isinstance(exception, KafkaException):
        kafka_error = exception.args[0]
        if hasattr(kafka_error, "code") and kafka_error.code() in _TRANSIENT_CODES:
            return "transient"
    if isinstance(exception, (TimeoutError, ConnectionError, OSError)):
        return "transient"
    return "permanent"


class RetryClassifier:
    """Classifies whether an error is retryable."""

    def is_retryable(self, error: BaseException) -> bool:
        """Return ``True`` if the error is likely transient and worth retrying."""
        return classify_error(error) == "transient"


# ------------------------------------------------------------------
# Deduplication
# ------------------------------------------------------------------

class InMemoryDeduplicator:
    """Simple in-memory deduplication based on event IDs.

    Not suitable for production workloads that span multiple processes
    or survive restarts, but handy for demos and testing.
    """

    def __init__(self) -> None:
        self._seen: Set[str] = set()

    def is_duplicate(self, event_id: str) -> bool:
        """Return ``True`` if *event_id* has already been processed."""
        return event_id in self._seen

    def mark_processed(self, event_id: str) -> None:
        """Record *event_id* as processed."""
        self._seen.add(event_id)


# ------------------------------------------------------------------
# Partition key helpers
# ------------------------------------------------------------------

class PartitionKeyHelper:
    """Builds consistent partition keys from entity identifiers."""

    @staticmethod
    def consistent_partition_key(entity_type: str, entity_id: str) -> str:
        """Return a deterministic partition key string.

        Using the same ``(entity_type, entity_id)`` pair always produces
        the same key, ensuring messages for a given entity land on the
        same partition.
        """
        return f"{entity_type}:{entity_id}"
