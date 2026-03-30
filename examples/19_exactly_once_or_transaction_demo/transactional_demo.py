"""Transactional consume-transform-produce demo.

Demonstrates Kafka transactions using confluent_kafka's transactional
producer API.  The pattern is:

    1. Consume a message from 'txn-input'.
    2. Transform it (enrich / modify).
    3. Produce the result to 'txn-output'.
    4. Commit the consumer offset as part of the same transaction.

If any step fails, the entire transaction is aborted -- no partial writes
and no orphaned consumer offsets.

Key concepts
------------
- ``transactional.id``: a stable identifier for this producer instance.
  On restart, the transaction coordinator uses it to fence (kill) any
  zombie instance of the same producer that might still be running.
- ``init_transactions()``: registers the transactional.id with the
  coordinator.  Must be called exactly once before any transaction.
- ``begin_transaction()``: starts a new transaction boundary.
- ``produce()``: writes are buffered as part of the open transaction.
- ``send_offsets_to_transaction()``: includes consumer group offset
  commits in the transaction, making consume+produce atomic.
- ``commit_transaction()``: atomically commits all buffered produces
  and the offset commit.  Either everything is visible to downstream
  consumers (with isolation.level=read_committed) or nothing is.
- ``abort_transaction()``: rolls back all buffered produces and offset
  updates from the current transaction.

This is the foundation of Kafka's exactly-once semantics (EOS) for
stream processing pipelines that stay within Kafka.
"""

from __future__ import annotations

import json
import random
import signal
import sys
import uuid
from pathlib import Path
from typing import Any

# ---------------------------------------------------------------------------
# Path setup so we can import the common package from the repo root.
# ---------------------------------------------------------------------------
REPO_ROOT = str(Path(__file__).resolve().parents[2])
sys.path.insert(0, REPO_ROOT)

from confluent_kafka import Consumer, Producer, KafkaError, KafkaException, TopicPartition

from common.config import BOOTSTRAP_SERVERS, get_consumer_config
from common.kafka_admin import create_topic, topic_exists
from common.logging_utils import log_error, log_info
from common.schemas import BaseEvent
from common.base_producer import BaseProducer

# ---------------------------------------------------------------------------
# Topic definitions
# ---------------------------------------------------------------------------
INPUT_TOPIC = "txn-input"
OUTPUT_TOPIC = "txn-output"
NUM_PARTITIONS = 3

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

_running = True


def _signal_handler(signum: int, frame: Any) -> None:
    global _running
    log_info(f"Received signal {signum}, shutting down...")
    _running = False


signal.signal(signal.SIGINT, _signal_handler)
signal.signal(signal.SIGTERM, _signal_handler)


def ensure_topics() -> None:
    """Create input and output topics if they don't exist."""
    for topic in (INPUT_TOPIC, OUTPUT_TOPIC):
        if not topic_exists(topic):
            create_topic(topic, num_partitions=NUM_PARTITIONS)
        else:
            log_info(f"Topic '{topic}' already exists, skipping creation.")


def seed_input_topic(count: int = 5) -> None:
    """Produce sample order events into txn-input using a regular producer."""
    log_info(f"Seeding '{INPUT_TOPIC}' with {count} sample events...")

    with BaseProducer() as producer:
        for i in range(count):
            order_id = str(uuid.uuid4())
            event = BaseEvent(
                event_type="order_placed",
                payload={
                    "order_id": order_id,
                    "customer_id": f"cust-{random.randint(1000, 9999)}",
                    "amount": round(random.uniform(25.0, 300.0), 2),
                    "currency": "USD",
                    "item_count": random.randint(1, 10),
                },
            )
            producer.produce(
                topic=INPUT_TOPIC,
                value=event,
                key=order_id,
            )

    log_info(f"Seeded {count} events into '{INPUT_TOPIC}'.")


def transform_event(input_value: dict) -> BaseEvent:
    """Transform an input order event into an enriched invoice event.

    This simulates a real consume-transform-produce pipeline where the
    transformation adds business logic (tax calculation, status update).
    """
    payload = input_value.get("payload", {})
    amount = payload.get("amount", 0.0)
    tax = round(amount * 0.08, 2)  # 8% tax

    return BaseEvent(
        event_type="invoice_generated",
        payload={
            "order_id": payload.get("order_id", "unknown"),
            "customer_id": payload.get("customer_id", "unknown"),
            "subtotal": amount,
            "tax": tax,
            "total": round(amount + tax, 2),
            "currency": payload.get("currency", "USD"),
            "source_event_id": input_value.get("event_id", "unknown"),
        },
    )


# ---------------------------------------------------------------------------
# Transactional consume-transform-produce loop
# ---------------------------------------------------------------------------


def run_transactional_pipeline(max_messages: int = 5) -> None:
    """Consume from txn-input, transform, and produce to txn-output
    inside Kafka transactions.

    Each message is processed in its own transaction.  In production you
    would typically batch multiple messages per transaction to amortize
    the commit overhead.
    """

    # --- Transactional producer configuration ---
    # The transactional.id MUST be stable across restarts for the same
    # logical producer instance.  The transaction coordinator uses it to
    # fence zombies: if a new instance starts with the same id, the old
    # one is fenced and can no longer commit.
    txn_producer_config = {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "transactional.id": "eos-demo-txn-producer-001",
        "enable.idempotence": "true",  # Required for transactions.
        "acks": "all",
    }

    # --- Consumer configuration ---
    # We disable auto-commit because offsets are committed as part of
    # the transaction via send_offsets_to_transaction().
    consumer_config = get_consumer_config(
        group_id="eos-demo-txn-consumer-group",
        overrides={"enable.auto.commit": "false"},
    )

    txn_producer = Producer(txn_producer_config)
    consumer = Consumer(consumer_config)

    # --- Initialize the transactional producer ---
    # This call registers the transactional.id with the transaction
    # coordinator.  It must be called once before begin_transaction().
    # It also aborts any pending transactions from a previous instance
    # with the same transactional.id (zombie fencing).
    log_info("Initializing transactions (registering transactional.id)...")
    txn_producer.init_transactions()
    log_info("Transactions initialized successfully.")

    consumer.subscribe([INPUT_TOPIC])
    log_info(f"Subscribed to '{INPUT_TOPIC}'. Starting transactional pipeline...")

    processed = 0

    try:
        while _running and processed < max_messages:
            msg = consumer.poll(timeout=2.0)

            if msg is None:
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaException(msg.error())

            # --- Deserialize input ---
            try:
                input_value = json.loads(msg.value())
            except (json.JSONDecodeError, TypeError):
                log_error(f"Cannot deserialize message at offset {msg.offset()}. Skipping.")
                continue

            source_event_id = input_value.get("event_id", "unknown")
            order_id = input_value.get("payload", {}).get("order_id", "unknown")

            log_info(
                f"Consumed from '{INPUT_TOPIC}': event_id={source_event_id}, "
                f"order_id={order_id}, partition={msg.partition()}, offset={msg.offset()}"
            )

            # --- Begin transaction ---
            txn_producer.begin_transaction()

            try:
                # --- Transform ---
                output_event = transform_event(input_value)

                log_info(
                    f"  Transformed: invoice total={output_event.payload['total']} "
                    f"(subtotal={output_event.payload['subtotal']} + "
                    f"tax={output_event.payload['tax']})"
                )

                # --- Produce to output topic (within the transaction) ---
                txn_producer.produce(
                    topic=OUTPUT_TOPIC,
                    value=output_event.to_json_bytes(),
                    key=order_id.encode("utf-8") if order_id else None,
                )

                # --- Include consumer offset commit in the transaction ---
                # This is what makes consume+produce atomic.  The consumer's
                # offset for this partition is committed as part of the
                # transaction.  If the transaction aborts, the offset is
                # not committed and the message will be re-consumed.
                txn_producer.send_offsets_to_transaction(
                    [TopicPartition(msg.topic(), msg.partition(), msg.offset() + 1)],
                    consumer.consumer_group_metadata(),
                )

                # --- Commit the transaction ---
                # This is a synchronous call that blocks until the coordinator
                # confirms.  After this, the output message is visible to
                # read_committed consumers and the input offset is committed.
                txn_producer.commit_transaction()

                log_info(
                    f"  Transaction COMMITTED: produced to '{OUTPUT_TOPIC}' "
                    f"and committed offset {msg.offset() + 1} for "
                    f"partition {msg.partition()}"
                )
                processed += 1

            except KafkaException as exc:
                # --- Abort the transaction on any error ---
                # This rolls back all produces and offset commits from
                # the current transaction.  The input message will be
                # re-consumed on the next iteration.
                log_error(f"  Transaction ABORTED due to error: {exc}")
                try:
                    txn_producer.abort_transaction()
                    log_info("  Transaction aborted successfully. No partial writes.")
                except KafkaException as abort_exc:
                    log_error("  Failed to abort transaction", abort_exc)
                    # In production, you may need to re-create the producer.
                    break

    finally:
        log_info("Closing consumer and flushing transactional producer...")
        consumer.close()
        txn_producer.flush(timeout=10.0)

    log_info(f"Transactional pipeline complete. Processed {processed} messages.")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    log_info("=== Kafka Transactions Demo (Consume-Transform-Produce) ===")

    # Step 1: Ensure topics exist.
    ensure_topics()

    # Step 2: Seed input topic with sample events.
    seed_input_topic(count=5)

    # Step 3: Run the transactional pipeline.
    run_transactional_pipeline(max_messages=5)

    log_info("Done. Output events are in 'txn-output' topic.")
    log_info(
        "Downstream consumers with isolation.level=read_committed "
        "will only see messages from committed transactions."
    )


if __name__ == "__main__":
    main()
