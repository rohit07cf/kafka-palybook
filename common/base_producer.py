"""Reusable Kafka producer wrapper."""

from __future__ import annotations

from typing import Any

from confluent_kafka import Producer

from common.config import get_producer_config
from common.logging_utils import log_error, log_produced
from common.schemas import BaseEvent


class BaseProducer:
    """Thin wrapper around confluent_kafka.Producer with logging and
    automatic serialisation of :class:`BaseEvent` instances.

    Supports use as a context manager::

        with BaseProducer() as producer:
            producer.produce("my-topic", event)
    """

    def __init__(self, config_overrides: dict[str, str] | None = None) -> None:
        self._config = get_producer_config(config_overrides)
        self._producer = Producer(self._config)

    # ------------------------------------------------------------------
    # Context manager
    # ------------------------------------------------------------------

    def __enter__(self) -> "BaseProducer":
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.flush()

    # ------------------------------------------------------------------
    # Core API
    # ------------------------------------------------------------------

    def _delivery_report(self, err: Any, msg: Any) -> None:
        """Callback invoked once per produced message."""
        if err is not None:
            log_error(f"Delivery failed for {msg.topic()} [{msg.partition()}]: {err}")
        else:
            key = msg.key().decode("utf-8") if msg.key() else None
            log_produced(
                topic=msg.topic(),
                partition=msg.partition(),
                offset=msg.offset(),
                key=key,
            )

    def produce(
        self,
        topic: str,
        value: BaseEvent | bytes | str,
        key: str | None = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        """Produce a message to *topic*.

        If *value* is a :class:`BaseEvent` it is automatically serialised
        to JSON bytes.
        """
        if isinstance(value, BaseEvent):
            raw_value = value.to_json_bytes()
        elif isinstance(value, str):
            raw_value = value.encode("utf-8")
        else:
            raw_value = value

        raw_key = key.encode("utf-8") if key else None

        kafka_headers = (
            [(k, v.encode("utf-8")) for k, v in headers.items()] if headers else None
        )

        self._producer.produce(
            topic=topic,
            value=raw_value,
            key=raw_key,
            headers=kafka_headers,
            callback=self._delivery_report,
        )
        # Trigger delivery callbacks for any previously buffered messages.
        self._producer.poll(0)

    def flush(self, timeout: float = 10.0) -> int:
        """Flush buffered messages. Returns the number of messages still
        in the queue (ideally 0)."""
        return self._producer.flush(timeout)
