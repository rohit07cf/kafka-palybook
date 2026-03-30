"""Reusable Kafka consumer wrapper with manual commit and graceful shutdown."""

from __future__ import annotations

import json
import signal
from typing import Any, Callable

from confluent_kafka import Consumer, KafkaError, KafkaException

from common.config import get_consumer_config
from common.logging_utils import log_consumed, log_error, log_info

# Type alias for the message handler function.
HandlerFn = Callable[[str | None, Any, int, int, list[tuple[str, bytes]] | None], None]


class BaseConsumer:
    """Thin wrapper around confluent_kafka.Consumer.

    Provides a ``consume_loop`` that polls messages, deserialises JSON
    values, invokes a handler, manually commits offsets, and shuts down
    gracefully on SIGINT / SIGTERM.
    """

    def __init__(
        self,
        group_id: str,
        config_overrides: dict[str, str] | None = None,
    ) -> None:
        self._config = get_consumer_config(group_id, config_overrides)
        self._consumer = Consumer(self._config)
        self._running = True

        # Register signal handlers for graceful shutdown.
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)

    # ------------------------------------------------------------------
    # Signal handling
    # ------------------------------------------------------------------

    def _signal_handler(self, signum: int, frame: Any) -> None:
        log_info(f"Received signal {signum}, shutting down consumer...")
        self._running = False

    # ------------------------------------------------------------------
    # Core loop
    # ------------------------------------------------------------------

    def consume_loop(
        self,
        topics: list[str],
        handler_fn: HandlerFn,
        max_messages: int | None = None,
        poll_timeout: float = 1.0,
    ) -> None:
        """Subscribe to *topics* and process messages until shutdown.

        Parameters
        ----------
        topics:
            List of topic names to subscribe to.
        handler_fn:
            Callback receiving ``(key, value, partition, offset, headers)``.
            ``value`` is the JSON-decoded message body (dict/list) or raw
            bytes if decoding fails.
        max_messages:
            Stop after processing this many messages (useful for testing).
            ``None`` means run indefinitely.
        poll_timeout:
            Seconds to block waiting for a message on each poll.
        """
        self._consumer.subscribe(topics)
        log_info(f"Subscribed to topics: {topics}")

        processed = 0

        try:
            while self._running:
                if max_messages is not None and processed >= max_messages:
                    log_info(f"Reached max_messages={max_messages}, stopping.")
                    break

                msg = self._consumer.poll(timeout=poll_timeout)
                if msg is None:
                    continue

                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    raise KafkaException(msg.error())

                # Decode key and value.
                key = msg.key().decode("utf-8") if msg.key() else None
                raw_value = msg.value()
                try:
                    value = json.loads(raw_value)
                except (json.JSONDecodeError, TypeError):
                    value = raw_value

                headers = msg.headers()

                # Extract event_id for logging if present.
                event_id: str | None = None
                if isinstance(value, dict):
                    event_id = value.get("event_id")

                log_consumed(
                    topic=msg.topic(),
                    partition=msg.partition(),
                    offset=msg.offset(),
                    key=key,
                    event_id=event_id,
                )

                # Invoke user handler.
                handler_fn(key, value, msg.partition(), msg.offset(), headers)

                # Manual commit.
                self._consumer.commit(message=msg, asynchronous=False)

                processed += 1

        except KafkaException as exc:
            log_error("Kafka consumer error", exc)
            raise
        finally:
            log_info("Closing consumer.")
            self._consumer.close()

    # ------------------------------------------------------------------
    # Convenience
    # ------------------------------------------------------------------

    def stop(self) -> None:
        """Programmatically request the consume loop to stop."""
        self._running = False
