# Example 19: Exactly-Once Semantics and Transactions

## Problem

In distributed messaging, messages can be lost (at-most-once) or duplicated (at-least-once). For many use cases -- financial transfers, inventory adjustments, consume-transform-produce pipelines -- neither is acceptable. We need exactly-once processing: every message is processed once and only once, with no duplicates and no data loss. Kafka provides several mechanisms toward this goal, but "exactly-once" is more nuanced than a single config flag.

## Production Analogy

An order processing service consumes order events, computes totals, and produces invoice events to a downstream topic. If the service crashes between producing the invoice and committing the consumer offset, a restart causes the order to be re-consumed and a duplicate invoice to be produced. Kafka transactions solve this by making the produce-and-commit atomic: either both the invoice message and the offset commit happen, or neither does.

## Architecture

```mermaid
flowchart TB
    subgraph "Level 1: Idempotent Producer"
        P1[idempotent_producer.py<br/>enable.idempotence=True] -->|PID + sequence number<br/>per partition| B1[Broker deduplicates<br/>retried produces]
        B1 --> T1[eos-events<br/>3 partitions<br/>No duplicate writes<br/>from producer retries]
    end

    subgraph "Level 2: Kafka Transactions"
        direction LR
        TI[txn-input<br/>source topic] --> TXN[transactional_demo.py<br/>transactional.id set]
        TXN -->|begin_transaction| OP1[produce to txn-output]
        TXN -->|send_offsets_to_transaction| OP2[commit consumer offsets]
        TXN -->|commit_transaction| ATOMIC((Both happen<br/>atomically<br/>or neither))
        ATOMIC --> TO[txn-output<br/>output topic]
    end

    subgraph "Level 3: End-to-End EOS with External Systems"
        direction LR
        KT[Kafka Topic] --> C[consumer_with_dedup.py<br/>at-least-once + dedup]
        C -->|check event_id| DS[(Dedup Store<br/>in-memory or DB)]
        DS -->|new| EXT[External System<br/>DB / API / Email]
        DS -->|duplicate| SKIP((Skip & commit))
    end

    style P1 fill:#e1f5fe
    style TXN fill:#fff3e0
    style C fill:#e8f5e9
```

## Event Flow

### Idempotent Producer (idempotent_producer.py)
1. Creates the `eos-events` topic with 3 partitions.
2. Configures the producer with `enable.idempotence=True`. The broker assigns a Producer ID (PID) and tracks sequence numbers per partition.
3. Sends 10 events. If any produce request is retried (due to transient network error), the broker detects the duplicate sequence number and discards the retry, returning success without writing a second copy.

### Transactional Consume-Transform-Produce (transactional_demo.py)
1. Creates `txn-input` and `txn-output` topics.
2. Seeds `txn-input` with sample events using a non-transactional producer.
3. Configures a transactional producer with `transactional.id`.
4. Calls `init_transactions()` to register with the transaction coordinator.
5. For each consumed message: `begin_transaction()`, transforms the event, produces to `txn-output`, sends consumer offsets to the transaction, and calls `commit_transaction()`.
6. If any step fails, calls `abort_transaction()` -- no partial writes, no orphaned offsets.

### Consumer with Deduplication (consumer_with_dedup.py)
1. Consumes from `eos-events` using at-least-once delivery.
2. Before processing each event, checks `event_id` against an in-memory dedup store.
3. If the event_id has been seen, logs and skips (simulating idempotent behavior for an external system).
4. If new, "processes" the event (simulating a write to an external DB/API), records the event_id, and commits.

## How Exactly-Once Works in Kafka

### Level 1: Idempotent Producer

| Setting | Value | Effect |
|---------|-------|--------|
| `enable.idempotence` | `True` | Broker assigns PID, tracks sequence numbers |
| `acks` | `all` (forced) | All in-sync replicas must acknowledge |
| `max.in.flight.requests.per.connection` | `<= 5` (forced) | Limits in-flight to allow sequence tracking |

The broker maintains `<PID, partition, sequence>` tuples. If a retry carries the same sequence number, the broker returns success without writing a duplicate. This eliminates duplicates caused by **producer retries only**.

### Level 2: Kafka Transactions

Transactions extend idempotent producer to make **consume-transform-produce** atomic:

1. `init_transactions()` -- register the transactional.id with the coordinator.
2. `begin_transaction()` -- start a new transaction.
3. `produce()` -- write output messages (marked as part of the transaction).
4. `send_offsets_to_transaction()` -- include consumer offset commits in the transaction.
5. `commit_transaction()` -- atomically commit all produces and offset updates.
6. `abort_transaction()` -- roll back everything on failure.

Downstream consumers with `isolation.level=read_committed` only see messages from committed transactions.

### Level 3: End-to-End with External Systems

Kafka transactions only guarantee exactly-once **within Kafka**. Once you write to a database, call an API, or send an email, you are outside Kafka's transaction boundary. The practical solution is **at-least-once delivery + idempotent consumer**:

- Every event carries a unique `event_id`.
- Before processing, check if the `event_id` has been seen (dedup store, DB upsert, or naturally idempotent operation).
- If seen, skip. If new, process and record.

## Delivery Semantics

| Level | Guarantee | Scope | Mechanism |
|-------|-----------|-------|-----------|
| Idempotent producer | No duplicate writes from retries | Single producer to broker | PID + sequence numbers |
| Kafka transactions | Atomic consume-transform-produce | Within Kafka (topic to topic) | Transaction coordinator + two-phase commit |
| End-to-end EOS | Effectively-once processing | Kafka + external systems | At-least-once + idempotent consumer |

## Failure Modes

| Failure | What Happens | Mitigation |
|---------|-------------|------------|
| Producer retry with idempotent=True | Broker detects duplicate sequence, returns success | Built-in; no application code needed |
| Crash during transaction before commit | Transaction times out, coordinator aborts | All produces and offset commits rolled back |
| Crash after commit_transaction | Transaction already committed | Consumer resumes from committed offset; no duplication |
| Transaction coordinator failover | New coordinator reads transaction log | Pending transactions are completed or aborted |
| External system write succeeds, commit fails | Message redelivered, external write repeated | Idempotent consumer dedup prevents double processing |
| Dedup store lost (in-memory restart) | Previously seen event_ids forgotten | Use persistent dedup store (DB) in production |

## Tradeoffs

| Choice | Benefit | Cost |
|--------|---------|------|
| Idempotent producer | Eliminates retry duplicates transparently | Slight overhead for sequence tracking; does not prevent application-level duplicates |
| Kafka transactions | Atomic consume-transform-produce; true EOS within Kafka | Higher latency (~50-100ms per transaction), reduced throughput, more complex error handling |
| Idempotent consumer (dedup) | Works with any external system; simple to reason about | Requires dedup store management; adds lookup latency per message |
| `isolation.level=read_committed` | Consumers never see uncommitted messages | Increased read latency; must be set on every downstream consumer |
| `transactional.id` per instance | Fences zombie producers after restart | Must be stable and unique per consumer-producer instance |

## Performance Impact of Transactions

- **Latency:** Each `commit_transaction()` is a synchronous round-trip to the transaction coordinator. Expect 50-100ms overhead per transaction.
- **Throughput:** Transactions batch multiple messages into one atomic unit. Larger batches amortize the commit cost but increase end-to-end latency.
- **Broker load:** Transaction coordinator maintains state in `__transaction_state` internal topic. High transaction rates add load.
- **Recommendation:** Use transactions for consume-transform-produce pipelines where correctness matters more than raw throughput. For simple produce-only workloads, idempotent producer is sufficient.

## Partitioning Strategy

- **eos-events:** Keyed by `entity_id` to ensure per-entity ordering.
- **txn-input / txn-output:** Keyed by `order_id` to maintain order-level consistency across the transform pipeline.

## Interview Explanation

> "Exactly-once in Kafka has three levels. First, the idempotent producer eliminates duplicates from producer retries by tracking sequence numbers per partition -- this is cheap and should always be enabled. Second, Kafka transactions make consume-transform-produce pipelines atomic: the output messages and consumer offset commit either all succeed or all roll back, so a crash never produces duplicates or loses messages within Kafka. Third, for end-to-end exactly-once with external systems like databases or APIs, Kafka transactions are not enough -- we combine at-least-once delivery with an idempotent consumer that checks event_id before processing. The common misconception is that enabling Kafka transactions gives you exactly-once everywhere; in reality, it only covers the Kafka-to-Kafka path."

## Extension Ideas

- **Batched transactions** -- commit every N messages instead of per-message to amortize transaction overhead.
- **Saga pattern** -- use transactions for the Kafka leg and compensating actions for external systems.
- **Transaction timeout tuning** -- adjust `transaction.timeout.ms` based on processing time requirements.
- **Fencing demo** -- show how `transactional.id` fences zombie producers after a restart.
- **Performance benchmark** -- compare throughput with and without transactions enabled.
- **Read-committed consumer** -- demonstrate `isolation.level=read_committed` filtering uncommitted messages.

## What This Teaches You About Kafka

- Idempotent producer (`enable.idempotence=True`) should be the default for all producers. It is cheap and prevents a whole class of duplicate bugs.
- Kafka transactions solve a specific problem: making consume-transform-produce atomic within Kafka. They are not a general-purpose distributed transaction mechanism.
- Exactly-once semantics (EOS) in Kafka is real but scoped. It covers Kafka Streams and consume-transform-produce patterns. It does not magically extend to external systems.
- The `transactional.id` is critical for fencing zombie producers. If a producer restarts with the same `transactional.id`, the coordinator fences the old instance.
- End-to-end exactly-once always requires application-level idempotency when external systems are involved.

## What This Teaches You About System Design Interviews

- Know the three levels of exactly-once and when each applies. Interviewers often probe whether candidates understand the limits of Kafka's EOS guarantee.
- "Kafka supports exactly-once" is a true but incomplete answer. The complete answer explains scope: within Kafka (transactions) vs. with external systems (idempotent consumer).
- Be ready to discuss the performance cost of transactions and when they are worth it (consume-transform-produce pipelines with correctness requirements).
- Mention that idempotent consumer is the pragmatic solution for most real-world systems, and that Kafka transactions are the optimization for Kafka-internal pipelines.
- A strong answer connects all three levels: "We enable idempotent producer everywhere, use transactions for our Kafka Streams jobs, and build idempotent consumers for services that write to external databases."
