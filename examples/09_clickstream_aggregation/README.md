# Example 09: Clickstream Aggregation

## Problem

Aggregate page view events in real time. Browsers generate high-volume clickstream data and the system must count page views per URL within fixed time windows, providing near-instant analytics dashboards without batch processing.

## Production Analogy

Consider a media site that serves millions of page views per hour. Every browser hit publishes a `page_viewed` event to Kafka. An aggregation consumer maintains in-memory counters per page URL within 10-second tumbling windows, printing a summary table at the end of each window. Product managers see which pages are trending right now, and the operations team monitors traffic spikes as they happen.

## Architecture

```mermaid
flowchart LR
    B1[Browser A] -->|page_viewed| P[producer.py<br/>Clickstream Emitter]
    B2[Browser B] -->|page_viewed| P
    B3[Browser C] -->|page_viewed| P

    P -->|key=page_url| T[page-views<br/>4 partitions]

    subgraph Kafka Cluster
        T
        P0[Partition 0]
        P1[Partition 1]
        P2[Partition 2]
        P3[Partition 3]
        T --- P0
        T --- P1
        T --- P2
        T --- P3
    end

    T --> C[consumer.py<br/>clickstream-aggregator]
    C --> R[Aggregated Results<br/>per page per window]
```

## Event Flow

1. **Producer** creates the `page-views` topic (4 partitions, replication factor 1).
2. Producer generates 50 `page_viewed` events rapidly, selecting a random page URL from a pool of 5 URLs. Each event is keyed by `page_url` so that all views for the same page land on the same partition.
3. Events carry `user_id`, `page_url`, and `timestamp` in the payload.
4. **Consumer** subscribes to `page-views` as part of `clickstream-aggregator`.
5. Consumer maintains an in-memory dictionary keyed by `(page_url, window_start)`. The `window_start` is the event timestamp floored to the nearest 10-second boundary (tumbling window).
6. Every 10 seconds the consumer prints a summary table showing page view counts for recently completed windows and clears expired window data.

## Partitioning Strategy

**Key = page_url.** Hashing by page URL ensures all views for the same page arrive at the same partition. This means a single consumer instance can aggregate counts for a given page without cross-partition coordination. With 4 partitions and 5 URLs, some partitions will handle multiple URLs while others may handle one.

## Delivery Semantics

**At-least-once.** The consumer commits offsets manually after processing each message. Duplicate deliveries could inflate counts; in production, deduplication by `event_id` or switching to exactly-once transactions would address this.

## Failure Modes

| Failure | What Happens | Mitigation |
|---------|-------------|------------|
| Consumer crashes mid-window | In-memory aggregation state is lost; uncommitted messages are redelivered | Persist partial window state to a store (RocksDB, Redis) or use Kafka Streams state stores |
| Late-arriving events | Events arrive after their window has been printed and evicted | Implement watermarks and allowed-lateness buffers |
| Skewed key distribution | One URL gets far more traffic, creating a hot partition | Sub-partition the key (e.g., `page_url + shard_id`) or use a dedicated stream processor |
| Consumer lag builds up | Windows become stale; aggregation reports delayed data | Scale consumers (up to 4 with 4 partitions) or increase processing throughput |
| Duplicate delivery after crash | Counts are inflated for replayed messages | Use exactly-once semantics (transactional consumer) or deduplicate by event_id |

## Tradeoffs

| Choice | Benefit | Cost |
|--------|---------|------|
| Tumbling windows (fixed, non-overlapping) | Simple to implement; each event belongs to exactly one window | Cannot detect trends that straddle window boundaries |
| In-memory aggregation | Fast, no external dependency | State lost on crash; limited by consumer memory |
| Key by page_url | Co-locates all views for a page on one partition | Potential hot partitions if one page dominates traffic |
| 10-second window size | Near-real-time visibility | Too small for low-traffic pages; too large for instant alerting |
| 4 partitions | Good parallelism for 5 URLs | More partitions than necessary for a demo |
| At-least-once delivery | No data loss | Possible count inflation from duplicates |

## Interview Explanation

> "This example demonstrates real-time clickstream aggregation using Kafka. The producer simulates browsers generating page view events at high throughput, keyed by page URL so all views for the same page land on the same partition. The consumer implements tumbling windows -- it floors each event's timestamp to a 10-second boundary and increments an in-memory counter for that (page, window) pair. Every 10 seconds it prints a summary of completed windows. This is the fundamental pattern behind real-time analytics dashboards. In production you would use Kafka Streams or Flink for fault-tolerant state management, watermarks for late events, and exactly-once semantics to prevent count inflation."

## Extension Ideas

- **Sliding windows:** Overlap windows (e.g., 10-second window every 5 seconds) to smooth out trends.
- **Persist aggregation state:** Write window counts to Redis or a Kafka state store so they survive restarts.
- **Late event handling:** Add a grace period that keeps windows open for an extra N seconds after they close.
- **Exactly-once semantics:** Use Kafka transactions to atomically commit offsets and output aggregated counts.
- **Output to a compacted topic:** Write per-window aggregates to a compacted topic for downstream dashboards.
- **Replace with Kafka Streams or Flink:** Compare the manual windowing logic with a dedicated stream processing framework.

## What This Teaches You About Kafka

- Keying by aggregation dimension (page URL) co-locates related events on the same partition, enabling single-consumer aggregation.
- Tumbling windows are the simplest windowing strategy: floor the timestamp to a fixed boundary.
- In-memory state is fast but fragile; production systems need durable state stores.
- High-throughput ingestion benefits from multiple partitions and batched writes.
- Consumer-side aggregation is a building block for stream processing; frameworks like Kafka Streams formalize this pattern.

## What This Teaches You About System Design Interviews

- When asked about real-time analytics, start with "key by the dimension you want to aggregate, use time-based windows, maintain in-memory state."
- Always discuss window semantics: tumbling vs. sliding vs. session windows, and when each applies.
- Mention late events and watermarks unprompted -- it signals depth.
- Compare consumer-side aggregation with dedicated stream processing (Kafka Streams, Flink, Spark Structured Streaming) and explain when you would graduate to one.
- Discuss the tradeoff between window granularity and noise: smaller windows give faster results but noisier data.
