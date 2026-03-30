# Example 20: Stream Join / Enrichment Demo

## Problem

Enrich a stream of raw orders with customer profile data from a separate topic. Each incoming order contains only a `customer_id` -- the enrichment service must join the order with the corresponding customer profile (name, email, tier) and publish the enriched result downstream.

## Production Analogy

An e-commerce platform has an Orders service that publishes raw order events and a Customer service that publishes profile updates. The Analytics pipeline, Fraud Detection engine, and Fulfillment service all need enriched orders that include both order details and customer context. Rather than each downstream service performing its own lookup, a single enrichment service performs the stream-table join and publishes the enriched result to a shared topic.

## Architecture

```mermaid
flowchart LR
    CP[customer_producer.py<br/>Customer Service] -->|customer_profile| CT[customer-profiles<br/>3 partitions]
    OP[order_producer.py<br/>Orders Service] -->|raw_order| OT[raw-orders<br/>3 partitions]

    CT --> ES[enrichment_service.py<br/>enrichment-service group]
    OT --> ES

    ES -->|enriched_order| ET[enriched-orders<br/>3 partitions]
    ET --> EC[enriched_consumer.py<br/>enriched-consumer-group]

    subgraph Kafka Cluster
        CT
        OT
        ET
    end

    subgraph State
        SS[(In-Memory<br/>State Store)]
    end

    ES --- SS
```

## Event Flow

1. **customer_producer.py** creates the `customer-profiles` topic (3 partitions) and publishes 5 customer profiles keyed by `customer_id`. Each profile includes name, email, and tier (gold/silver/bronze).
2. **order_producer.py** creates the `raw-orders` topic (3 partitions) and publishes 10 orders referencing the 5 customers. Orders are keyed by `customer_id` to enable co-partitioned joins.
3. **enrichment_service.py** starts by consuming all existing messages from `customer-profiles` to build an in-memory state store (a Python dict mapping `customer_id` to the profile). Once the profile topic is fully consumed (no new messages for a configurable timeout), it switches to consuming `raw-orders`.
4. For each raw order, the service looks up the customer profile from the state store, merges the order and profile data into an enriched event, and publishes it to `enriched-orders`.
5. **enriched_consumer.py** subscribes to `enriched-orders` and prints each enriched order, demonstrating the join result.

## Partitioning Strategy

**Keyed by `customer_id` on both input topics.** This ensures that orders for a given customer and that customer's profile land on the same partition number. Co-partitioning is essential for distributed stream-table joins in frameworks like Kafka Streams -- each instance only needs the state for the partitions it owns. In this demo, the single-process enrichment service reads all partitions, but the keying strategy would enable scaling to multiple instances.

## Delivery Semantics

**At-least-once.** The enrichment service commits offsets after processing each order and publishing the enriched result. If the service crashes after publishing but before committing, the order will be re-enriched and republished on restart. Downstream consumers must be idempotent (e.g., deduplicating by `event_id`).

## Failure Modes

| Failure | What Happens | Mitigation |
|---------|-------------|------------|
| Enrichment service crashes mid-join | Uncommitted orders are reprocessed on restart; state store is rebuilt from the profiles topic | Idempotent downstream consumers; state store rebuild is fast for small profile sets |
| Customer profile arrives after the order | Order cannot be enriched -- lookup returns None | Buffer unmatched orders with a retry delay, or publish to a "pending enrichment" topic |
| Customer profile topic grows very large | State store rebuild takes longer on restart | Use compacted topic so only latest profile per key is retained; or use RocksDB-backed state |
| Network partition during enrichment | Produce to enriched-orders may fail | Delivery callback logs errors; retry logic or DLQ for failed enrichments |
| Out-of-order events across topics | Order may arrive before the profile update it depends on | Accept eventual consistency or introduce a grace period / watermark |

## Tradeoffs

| Choice | Benefit | Cost |
|--------|---------|------|
| In-memory state store (dict) | Simple, fast lookups, no external dependency | Limited by process memory; lost on restart (must rebuild) |
| Consume profiles first, then orders | Guarantees profiles are loaded before joining | Adds startup latency; does not handle late profile updates |
| Keyed by customer_id | Enables co-partitioned joins if scaled out | Potential hot partitions if one customer has many orders |
| Separate enrichment service | Decouples join logic from producers and consumers | Extra service to deploy and monitor |
| At-least-once delivery | No data loss | Possible duplicate enriched orders; downstream must deduplicate |

## The Stream-Table Join Concept

A **stream-table join** combines a continuously flowing stream of events (orders) with a slowly changing reference dataset (customer profiles). The reference dataset is conceptually a **table** -- a materialized view of the latest value per key. In Kafka Streams, this is called a **KTable**, backed by a changelog topic and a local RocksDB state store.

The key insight: the stream has unbounded events that arrive continuously, while the table represents the current state of an entity. Every order event is joined with the *latest known* customer profile at the time of processing.

## Why This Is Complex at Scale

1. **State management:** Each enrichment instance needs access to the customer profiles for the partitions it owns. The state store must survive restarts (changelog topics, snapshots).
2. **Co-partitioning:** Both topics must have the same number of partitions and use the same partitioning key. Violating this breaks the join.
3. **Ordering across topics:** Kafka guarantees ordering within a partition of a single topic, but not across topics. A profile update and an order for the same customer may arrive in any order.
4. **Late-arriving data:** A customer may place an order before their profile is fully propagated. The enrichment service must handle missing profiles gracefully.
5. **Rebalancing:** When instances join or leave, partition assignments change. State stores must be migrated or rebuilt for the newly assigned partitions.

## Kafka Streams / Flink Comparison

| Aspect | This Python Demo | Kafka Streams | Apache Flink |
|--------|-----------------|---------------|--------------|
| State store | In-memory dict | RocksDB with changelog topic | RocksDB with checkpointing |
| Fault tolerance | Rebuild from topic on restart | Automatic state restoration from changelog | Periodic checkpoints to durable storage |
| Scaling | Single process | Scale by adding instances (up to partition count) | Scale with task parallelism |
| Join semantics | Manual lookup in dict | Native KStream-KTable join API | Native temporal join / lookup join |
| Exactly-once | Not supported | Supported via transactions | Supported via checkpointing |
| Complexity | Low (good for learning) | Medium (JVM, Kafka-native) | High (separate cluster, powerful) |

## Interview Explanation

> "This example demonstrates a stream-table join -- one of the most common patterns in stream processing. We have two topics: `customer-profiles` (the table side, representing the latest known state of each customer) and `raw-orders` (the stream side, with continuous order events). The enrichment service first materializes the customer profiles into an in-memory state store by consuming the profiles topic to completion. Then it consumes orders, looks up each order's customer profile from the state store, merges them, and publishes the enriched result. In production, Kafka Streams handles this natively with KStream-KTable joins, where the KTable is backed by a compacted changelog topic and a local RocksDB store. The critical requirement is co-partitioning -- both topics must use the same key and partition count so that each instance has all the state it needs for the partitions it owns."

## Extension Ideas

- **Handle late profile updates:** Run a second consumer thread on `customer-profiles` that continuously updates the state store while orders are being processed.
- **Add a compaction policy** to the customer-profiles topic so only the latest profile per customer is retained.
- **Implement a grace period:** Buffer orders for a few seconds before joining, to allow time for profile updates to arrive.
- **Add a "profile not found" DLQ** for orders that cannot be enriched, with a retry mechanism.
- **Scale out:** Run multiple enrichment instances and verify that co-partitioned joins produce correct results.
- **Compare with Kafka Streams** by implementing the same join using the Kafka Streams DSL (Java/Kotlin).

## What This Teaches You About Kafka

- Stream-table joins are a fundamental building block of real-time data pipelines.
- Co-partitioning (same key, same partition count) is required for distributed joins.
- Compacted topics are the natural representation of a "table" in Kafka -- each key retains only its latest value.
- State stores must be durable and recoverable; the changelog topic pattern solves this.
- Ordering guarantees only hold within a single partition of a single topic, not across topics.

## What This Teaches You About System Design Interviews

- When asked to "enrich" or "join" streams, immediately identify the stream side and the table side.
- Discuss co-partitioning as a prerequisite -- interviewers look for this.
- Mention the tradeoff between in-memory state (fast, volatile) and external state (durable, slower).
- Explain how late-arriving data and ordering challenges affect correctness.
- Know when to reach for Kafka Streams or Flink vs. a simple consumer-producer loop.
