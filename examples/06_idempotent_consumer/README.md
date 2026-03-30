# Example 06: Idempotent Consumer

## Problem

In an at-least-once delivery system, the same event can arrive more than once. Consumer rebalances, producer retries, network hiccups, and crash-recovery loops all produce duplicates. If the consumer blindly processes every message it receives, a single payment could be charged twice, an order shipped twice, or a notification sent twice. The consumer must detect and safely skip duplicates.

## Production Analogy

A payment processing service consumes order-payment events. During a consumer group rebalance, one event is delivered a second time. Without deduplication, the customer is charged twice. With an idempotent consumer, the duplicate is detected via its `event_id`, logged, and skipped -- the customer is charged exactly once even though Kafka delivered the message twice.

## Architecture

```mermaid
flowchart LR
    P[producer.py<br/>Payment Service] -->|payment events<br/>including deliberate duplicates| T[order-payments<br/>3 partitions]

    T --> C[consumer.py<br/>Idempotent Consumer<br/>InMemoryDeduplicator]
    T --> CDB[consumer_db.py<br/>Idempotent Consumer<br/>SQLite Dedup Store]

    C -->|is_duplicate?| CHECK_MEM{In-Memory<br/>Set Lookup}
    CHECK_MEM -->|No| PROCESS1((Process &<br/>mark_processed))
    CHECK_MEM -->|Yes| SKIP1((SKIP DUPLICATE<br/>& commit))

    CDB -->|is_duplicate?| CHECK_DB{SQLite<br/>processed_events}
    CHECK_DB -->|No| PROCESS2((Process &<br/>INSERT event_id))
    CHECK_DB -->|Yes| SKIP2((SKIP DUPLICATE<br/>& commit))

    subgraph Kafka Cluster
        T
    end
```

## Event Flow

1. **Producer** creates the `order-payments` topic with 3 partitions.
2. Producer sends 10 payment events, each with a unique `event_id`.
3. Producer then **deliberately resends 3 of those events** (same `event_id`) to simulate duplicates caused by retries or rebalances.
4. **Consumer (in-memory)** uses `InMemoryDeduplicator` from `common.utils`. For each message:
   - If `is_duplicate(event_id)` returns `True`, it logs `SKIPPED DUPLICATE` and commits the offset.
   - If the event is new, it processes the payment, calls `mark_processed(event_id)`, and commits.
5. **Consumer (SQLite)** uses a local SQLite database with a `processed_events` table. The dedup logic is the same but persists across restarts.

## Why Duplicates Happen

| Cause | Mechanism |
|-------|-----------|
| Consumer rebalance | Consumer crashes after processing but before committing. The rebalanced consumer replays from the last committed offset. |
| Producer retry | Producer gets a timeout but the broker actually wrote the message. Producer retries, creating a duplicate on the broker. |
| At-least-once delivery | Kafka's default guarantee. The broker ensures the message is delivered at least once, not exactly once. |
| Network partition | Consumer processes the message but the commit request is lost. On reconnection, the message is redelivered. |

## Deduplication Strategies

| Strategy | Pros | Cons |
|----------|------|------|
| In-memory event_id set | Fast, zero dependencies | Lost on restart, not shared across instances |
| Database lookup (SQLite/Postgres) | Survives restarts, shared across instances | Adds latency and a dependency |
| Database upsert (INSERT ON CONFLICT) | Atomically deduplicates and persists | Requires DB schema design; still adds latency |
| Idempotent operations | No tracking needed if the operation itself is safe to repeat | Not always possible (e.g., sending emails) |
| Kafka transactions (exactly-once) | Built-in, no application-level dedup | Complex setup, performance overhead, only works within Kafka |

## Partitioning Strategy

**Key-based on order_id.** All payment events for the same order land on the same partition, preserving order per entity and ensuring the dedup check sees events in sequence.

## Delivery Semantics

**At-least-once with application-level deduplication.** Kafka delivers each message at least once. The consumer checks `event_id` before processing, achieving effectively-once processing without Kafka transactions.

## Failure Modes

| Failure | What Happens | Mitigation |
|---------|-------------|------------|
| Duplicate from producer retry | Same event_id arrives twice | Dedup check skips the second copy |
| Consumer crash after processing, before commit | Message redelivered on rebalance | Dedup check recognizes the event_id and skips |
| In-memory dedup store lost on restart | Previously seen event_ids forgotten; duplicates may be reprocessed | Use persistent store (SQLite/Postgres) instead |
| SQLite write fails | event_id not recorded; duplicate may be processed next time | Wrap process + insert in a transaction; retry on failure |
| Dedup store grows unbounded | Memory or disk pressure | Implement TTL-based eviction for old event_ids |

## Tradeoffs

| Choice | Benefit | Cost |
|--------|---------|------|
| event_id-based dedup | Universal; works for any event type | Requires every event to carry a stable unique ID |
| In-memory set | Simplest implementation, no external dependencies | Lost on restart; single-process only |
| SQLite dedup store | Persistent, survives restarts | Adds disk I/O; not suitable for multi-node without shared DB |
| Check-then-process (not atomic) | Simple code path | Tiny race window if two instances process same event_id concurrently |
| Skipping duplicates silently | No side effects from replays | Must log skips for observability; silent skips can hide bugs |

## Interview Explanation

> "Duplicates are inevitable in any at-least-once system. A consumer can crash after processing a message but before committing the offset, so the message gets redelivered after a rebalance. Producers can also create duplicates when a retry succeeds after a timeout. We handle this with an idempotent consumer: every event carries a unique event_id, and before processing we check a dedup store -- either an in-memory set for demos or a database table in production. If we have already seen the event_id, we skip it and commit. If it is new, we process it, record the event_id, and commit. This gives us effectively-once processing on top of at-least-once delivery without the complexity of Kafka transactions."

## Extension Ideas

- **TTL-based eviction** for the dedup store to prevent unbounded growth.
- **Redis-backed dedup** for a shared, fast, distributed dedup store.
- **Kafka transactions** (exactly-once semantics) as an alternative to application-level dedup.
- **Idempotent DB operations** (upserts instead of inserts) to combine processing and dedup in one step.
- **Dedup metrics** -- track duplicate rate to detect upstream issues (high duplicate rate signals a problem).
- **Bloom filter** for memory-efficient probabilistic dedup with acceptable false positive rate.

## What This Teaches You About Kafka

- At-least-once is Kafka's default and most common delivery guarantee. Duplicates are a fact of life.
- Idempotent consumers are an application-level pattern, not a Kafka feature.
- The `event_id` field in every event schema is not optional -- it is essential infrastructure for deduplication.
- Exactly-once semantics in Kafka (via transactions) solve a narrower problem: ensuring that consume-transform-produce pipelines within Kafka do not duplicate. They do not help with external side effects.
- The dedup store is itself a stateful component that must be managed (persistence, eviction, scaling).

## What This Teaches You About System Design Interviews

- Always address duplicates when discussing event-driven systems. Interviewers expect it.
- Know the difference between exactly-once delivery (a Kafka transaction feature) and idempotent processing (an application pattern). They are complementary, not interchangeable.
- Mention concrete dedup strategies: event_id tracking, DB upserts, idempotent operations. Each has different tradeoffs.
- Discuss what happens when the dedup store itself fails or is unavailable.
- "How do you handle duplicates in a distributed system?" is a top-tier interview question. The answer is: make your consumers idempotent, use a persistent dedup store, and design operations to be naturally idempotent where possible.
