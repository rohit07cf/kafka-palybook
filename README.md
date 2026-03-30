# Mini Kafka Use Cases: Interview-Ready Kafka Patterns

A hands-on learning repository containing **20 production-style Apache Kafka examples** designed for system design interview preparation. Each example is a self-contained, runnable Python project that demonstrates a real-world Kafka pattern -- from basic produce/consume to exactly-once transactions and stream enrichment joins.

Whether you are preparing for a staff-level system design interview or building your first event-driven microservice, this repo gives you working code you can run locally, break, and experiment with.

---

## How Kafka Works in Simple Terms

Think of Kafka as a **newspaper printing press and delivery system**.

1. **Producers** are the journalists. They write articles (events) and hand them to the press.
2. **Kafka (the broker)** is the printing press and archive. It prints every article into a numbered, append-only ledger. It never throws old editions away (at least not until a configured retention period expires).
3. **Consumers** are the readers. Each reader keeps a personal bookmark (offset) so they know which article they read last. They can read at their own pace -- one reader can be on today's edition while another re-reads last Tuesday's. Reading an article does not remove it; other readers can still access it.

In technical terms, Kafka is a **distributed commit log**. Producers append records to the log. Consumers independently read from the log at positions they control. Records are retained based on time or size policies, not on whether someone has read them.

---

## Core Concepts Explained

### Topic

A **topic** is a named category or feed of events -- analogous to a database table, but for an append-only stream. For example, `payment-events`, `user-signups`, or `inventory-updates`. Producers write to a topic; consumers subscribe to a topic.

### Partition

A **partition** is an ordered, immutable sequence of records within a topic. Partitions are Kafka's unit of **parallelism** and **ordering**.

- Records within a single partition are strictly ordered.
- A topic can have many partitions spread across multiple brokers.
- When a producer sends a record with a **key**, Kafka hashes the key to deterministically route it to one partition.

### Consumer Group

A **consumer group** is a set of consumers that cooperatively read a topic. Kafka assigns each partition to **exactly one** consumer within the group. This means:

- Adding consumers (up to the partition count) increases throughput.
- Two different consumer groups each get their own independent view of the full topic.

### Offset

An **offset** is a consumer's position in a partition -- like a bookmark in a book. Kafka stores committed offsets so that when a consumer restarts, it can pick up right where it left off.

### How It All Fits Together

```mermaid
graph LR
    P1[Producer 1] -->|write| T[Topic: orders]
    P2[Producer 2] -->|write| T

    T --> Part0[Partition 0]
    T --> Part1[Partition 1]
    T --> Part2[Partition 2]

    subgraph "Consumer Group A (order-service)"
        CA1[Consumer A1] -.->|reads| Part0
        CA2[Consumer A2] -.->|reads| Part1
        CA2 -.->|reads| Part2
    end

    subgraph "Consumer Group B (analytics)"
        CB1[Consumer B1] -.->|reads| Part0
        CB1 -.->|reads| Part1
        CB1 -.->|reads| Part2
    end
```

> **Key takeaway:** Consumer Group A and Consumer Group B each independently consume the entire topic. Within Group A, the three partitions are split across two consumers. Within Group B, a single consumer handles all three partitions.

---

## Why Ordering is Only Guaranteed Within a Partition

This is the single most misunderstood Kafka concept in interviews.

Kafka guarantees that records **within the same partition** are delivered in the order they were written. There is **no ordering guarantee across partitions**.

**Example:** Imagine an e-commerce system producing order events keyed by `customer_id`.

| Event | Key (customer_id) | Partition (hash) | Offset |
|---|---|---|---|
| Order Created | `C-42` | Partition 1 | 0 |
| Order Paid | `C-42` | Partition 1 | 1 |
| Order Created | `C-99` | Partition 0 | 0 |
| Order Shipped | `C-42` | Partition 1 | 2 |

Because `C-42` always hashes to Partition 1, the consumer sees Created -> Paid -> Shipped **in order**. But there is no guarantee about the relative ordering of `C-42` events versus `C-99` events, because they live in different partitions.

**Interview-ready one-liner:** "Same key means same partition means ordered. Different keys may land in different partitions, so cross-key ordering is not guaranteed."

---

## Default At-Least-Once Semantics

By default, Kafka provides **at-least-once delivery**. Here is why:

```mermaid
sequenceDiagram
    participant Broker
    participant Consumer

    Broker->>Consumer: Deliver message (offset 5)
    Consumer->>Consumer: Process message
    Note over Consumer: Consumer crashes HERE
    Consumer->>Broker: Commit offset 5 (never happens)
    Note over Broker: On restart, re-delivers offset 5
```

The consumer processes the message but crashes before committing its offset. On restart, Kafka re-delivers the same message because the broker still thinks offset 5 is unread. The message is processed **twice**.

This means your consumer code **must handle duplicates**. The simplest approach is to make processing idempotent -- applying the same event twice produces the same result (see Example 06).

---

## When Idempotency is Enough vs When Transactions Are Needed

| Scenario | Solution | Why |
|---|---|---|
| Consumer writes to a database | **Idempotent consumer** (upsert / dedup by event ID) | If you process the same event twice, the upsert overwrites with the same data. No harm done. |
| Consumer reads from topic A, transforms, writes to topic B | **Kafka transactions** (consume-transform-produce) | You need the offset commit on topic A and the write to topic B to succeed or fail atomically. Otherwise you may produce duplicates on topic B. |
| End-to-end exactly-once from producer through consumer to external system (DB, API) | **Idempotent consumer + idempotent producer** | Kafka transactions only cover Kafka-to-Kafka. The moment you write to an external system, you need the consumer side to be idempotent regardless. |

**Rule of thumb:** Idempotent consumers handle the vast majority of real-world cases. Kafka transactions are specifically for the consume-transform-produce pattern staying entirely within Kafka.

---

## Common Interview Traps

| What they say | What is actually true |
|---|---|
| "Kafka guarantees message ordering" | Only within a **single partition**. Across partitions there is no ordering. |
| "Kafka is exactly-once" | Only in specific configurations (idempotent producer + transactions + consume-transform-produce). End-to-end exactly-once to external systems still requires an idempotent consumer. |
| "Add more consumers for more throughput" | Throughput is limited by the **number of partitions**. Extra consumers beyond the partition count sit idle. |
| "Kafka replaces all message queues" | For simple task queues with per-message acknowledgement, RabbitMQ or SQS can be simpler and more appropriate. Kafka excels at event streaming, not traditional work queues. |
| "Just use Kafka for everything" | Kafka adds operational complexity. For simple request-response, synchronous REST/gRPC is often the right choice. Use Kafka when you genuinely need event streaming, decoupling, or replay. |

---

## Examples Overview

| # | Example | Difficulty | Key Concepts |
|---|---|---|---|
| 01 | Basic Producer and Consumer | Beginner | Produce, consume, topics, serialization |
| 02 | Partitioning and Ordering | Beginner | Key-based partitioning, ordering guarantees |
| 03 | Consumer Groups and Parallelism | Beginner | Consumer groups, partition assignment, rebalancing |
| 04 | Replay and Offset Reset | Beginner | Offset management, `earliest`/`latest`, replay |
| 05 | Retry Topic and Dead-Letter Queue | Intermediate | Error handling, retry topics, DLQ pattern |
| 06 | Idempotent Consumer | Intermediate | Deduplication, idempotency, at-least-once handling |
| 07 | Transactional Outbox Pattern | Intermediate | Outbox table, CDC-style, DB + Kafka consistency |
| 08 | Async Notification Fan-Out | Intermediate | Fan-out, multiple consumer groups, event-driven |
| 09 | Clickstream Aggregation | Intermediate | Windowed aggregation, sessionization, counters |
| 10 | Inventory Updates by Key | Intermediate | Keyed updates, latest-value semantics, compaction |
| 11 | Multi-Stage Payment Pipeline | Advanced | Multi-consumer pipeline, saga-like coordination |
| 12 | Metrics and Log Ingestion | Intermediate | High-throughput ingestion, batching, compression |
| 13 | Cache Invalidation Events | Intermediate | Cache-aside pattern, invalidation via events |
| 14 | Work Queue Style Processing | Intermediate | Task distribution, competing consumers |
| 15 | Compacted Topic State Rebuild | Advanced | Log compaction, state rebuilding, materialized views |
| 16 | Request-Response Over Kafka | Advanced | Correlation IDs, reply topics, async request-response |
| 17 | Batching and Backpressure | Advanced | Batch consumers, `max.poll.records`, lag monitoring |
| 18 | Poison Message Handling | Intermediate | Deserialization errors, skip/quarantine strategies |
| 19 | Exactly-Once / Transactions | Advanced | Idempotent producer, transactional API, EOS |
| 20 | Stream Join / Enrichment | Advanced | Stream-table join, enrichment, multi-topic consumption |

---

## Quick Start

**Prerequisites:** Docker, Docker Compose, Python 3.9+

```bash
# 1. Start Kafka and Zookeeper
docker compose up -d

# 2. Install Python dependencies
pip install -r requirements.txt

# 3. Run your first example (two terminals)
# Terminal 1 -- start the consumer
python examples/01_basic_producer_consumer/consumer.py

# Terminal 2 -- start the producer
python examples/01_basic_producer_consumer/producer.py
```

Each example directory has its own `README.md` with detailed instructions and interview notes.

---

## Project Structure

```
kafka-palybook/
├── README.md                          # This file
├── CLAUDE.md                          # AI assistant context
├── plan.md                            # Project plan and roadmap
├── docker-compose.yml                 # Kafka + Zookeeper local setup
├── requirements.txt                   # Python dependencies
├── Makefile                           # Common commands
├── common/                            # Shared utilities
│   ├── __init__.py
│   ├── config.py                      # Kafka connection settings
│   ├── schemas.py                     # Shared Avro/JSON schemas
│   ├── utils.py                       # General helpers
│   ├── logging_utils.py               # Logging configuration
│   ├── kafka_admin.py                 # Topic admin helpers
│   ├── base_producer.py               # Base producer class
│   └── base_consumer.py               # Base consumer class
├── examples/
│   ├── 01_basic_producer_consumer/    # Each example is self-contained
│   │   ├── README.md                  # Explanation + interview notes
│   │   ├── producer.py
│   │   └── consumer.py
│   ├── 02_partitioning_and_ordering/
│   ├── ...
│   └── 20_stream_join_or_enrichment_demo/
└── tests/
    ├── __init__.py
    ├── test_config.py
    ├── test_schemas.py
    ├── test_utils.py
    ├── test_outbox.py
    ├── test_retry_and_dlq.py
    └── test_aggregation.py
```

---

## Running Tests

```bash
pytest tests/ -v
```

Tests validate the shared utilities and key patterns without requiring a running Kafka broker (they use mocks and in-memory substitutes where possible).

---

## Further Reading

- [**plan.md**](plan.md) -- Project roadmap, example descriptions, and design decisions
- Each example's `README.md` contains interview-ready explanations and discussion prompts
