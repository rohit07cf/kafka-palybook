# Example 15: Compacted Topic State Rebuild

## Problem

Maintain the latest state per key (user profiles) in a Kafka topic using log compaction semantics, and rebuild a materialized view from scratch by replaying the entire topic.

## Production Analogy

Imagine a user profile service. Every time a user updates their name, email, or address, a `profile_updated` event is published to a compacted topic keyed by `user_id`. Downstream services -- dashboards, search indexers, recommendation engines -- each maintain their own materialized view of user profiles. When a new service instance starts (or recovers from failure), it reads the entire compacted topic from the beginning to rebuild its local state. Because log compaction retains only the latest value per key, the replay is fast and the resulting state is always current.

## Architecture

```mermaid
flowchart LR
    P[producer.py<br/>Profile Update Service] -->|profile_updated events<br/>key = user_id| T[user-profiles<br/>3 partitions<br/>cleanup.policy=compact]

    T --> C[consumer.py<br/>profile-materializer group]
    T --> R[state_rebuilder.py<br/>fresh group each run]

    subgraph Kafka Cluster
        T
        P0[Partition 0]
        P1[Partition 1]
        P2[Partition 2]
        T --- P0
        T --- P1
        T --- P2
    end

    subgraph State Store
        M["In-Memory Dict<br/>{user_id: latest_profile}"]
    end

    C --> M
    R --> M
```

## Event Flow

1. **Producer** creates the `user-profiles` topic with 3 partitions. In production you would set `cleanup.policy=compact`; here we simulate the concept by sending multiple updates per key.
2. Producer sends ~15 events for 5 users. Each user gets 3 updates: an initial profile, then a name change, then an email or address change. The message key is always the `user_id`, ensuring all updates for one user land on the same partition.
3. **Consumer** (`profile-materializer` group) reads from earliest. For each message, it overwrites the entry in an in-memory dict keyed by `user_id`. After consuming all events, it prints the final materialized state -- only the latest profile per user survives.
4. **State Rebuilder** creates a new consumer group on each run (simulating a fresh service instance). It reads the entire topic from the beginning, builds the state store from scratch, and prints both intermediate and final states to illustrate "latest wins" semantics.

## Partitioning Strategy

**Key-based (user_id).** All profile updates for the same user hash to the same partition. This guarantees ordering of updates per user and ensures that log compaction can correctly identify the latest value per key.

## Delivery Semantics

**At-least-once.** The consumer commits offsets manually after processing. Duplicate deliveries are safe because the handler simply overwrites the state store entry -- the operation is naturally idempotent (last writer wins).

## How Log Compaction Works

| Aspect | Time-Based Retention | Log Compaction |
|--------|---------------------|----------------|
| What is kept | All records newer than retention period | Latest record per key (forever) |
| What is removed | Records older than retention period | Older records with the same key |
| Use case | Event streams, logs, metrics | State snapshots, CDC, config |
| Topic config | `cleanup.policy=delete` (default) | `cleanup.policy=compact` |
| Key requirement | Keys optional | Keys required |

## Failure Modes

| Failure | What Happens | Mitigation |
|---------|-------------|------------|
| Consumer crashes mid-rebuild | Uncommitted offsets; restart reads from last commit | State rebuild is idempotent -- just restart from beginning |
| Producer sends duplicate update | State store gets overwritten twice with same value | Naturally idempotent (last writer wins) |
| Key is null | Record cannot be compacted; stays forever | Always set a key on compacted topics |
| Tombstone (null value) | Compaction deletes the key entirely | Handle null values as deletes in the consumer |
| Broker crash during compaction | Compaction resumes on recovery | Replicas ensure no data loss |

## Tradeoffs

| Choice | Benefit | Cost |
|--------|---------|------|
| Compacted topic | Bounded storage; always has latest state | Cannot replay full event history |
| In-memory state store | Fast reads, simple implementation | Lost on crash; must rebuild from topic |
| New consumer group per rebuild | Always reads from beginning | Slight overhead creating groups |
| Key = user_id | Ordering per user; correct compaction | All updates for hot users go to one partition |
| Overwrite semantics | Naturally idempotent | Cannot track change history without a separate log |

## Interview Explanation

> "This example demonstrates log compaction and state rebuilding. We publish multiple profile updates per user to a compacted topic, keyed by user_id. A consumer builds an in-memory materialized view by keeping only the latest value per key -- exactly what Kafka Streams calls a KTable. When a new service instance starts, it reads the entire compacted topic from the beginning to rebuild its local state. Because compaction retains only the latest record per key, the topic acts as a snapshot of current state rather than a full event history. This pattern is fundamental to CDC, configuration distribution, and any system that needs to reconstruct state from Kafka."

## Extension Ideas

- **Add tombstones** by producing a `null` value to delete a user and handle it in the consumer.
- **Use Kafka Streams KTable** to replace the manual state store with a changelog-backed state store.
- **Add a REST API** that serves the materialized state from the in-memory dict.
- **Compare with a separate event log** -- publish to both a compacted state topic and a regular event history topic.
- **Benchmark rebuild time** with increasing numbers of keys to understand compaction benefits.
- **Add Schema Registry** with Avro to enforce profile schema evolution.

## What This Teaches You About Kafka

- Log compaction is a fundamentally different retention strategy -- it keeps the latest value per key rather than a time window of events.
- Compacted topics act as materialized views or KTables that can be replayed to rebuild state.
- Message keys are essential for compaction; without a key, records cannot be compacted.
- Tombstones (null values) signal deletion during compaction.
- State rebuild from a compacted topic is inherently idempotent -- replaying the same data produces the same state.

## What This Teaches You About System Design Interviews

- Know the difference between event sourcing (full history) and state snapshots (compacted latest).
- Explain how CDC systems use compacted topics to distribute database state changes.
- Describe how Kafka Streams KTables are backed by compacted changelog topics.
- Mention that compacted topics enable stateful microservices without requiring a shared database.
- Discuss the tradeoff between bounded storage (compaction) and full audit trail (retention).
