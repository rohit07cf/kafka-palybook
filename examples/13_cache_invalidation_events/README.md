# Example 13: Cache Invalidation Events

## Problem

When a database is updated, caches holding stale copies of the data must be invalidated or refreshed. Doing this directly (e.g., the write service calling the cache service) creates tight coupling and fragile failure modes -- if the cache service is down at the moment of the write, the cache stays stale indefinitely. This example uses Kafka as a reliable, ordered channel for cache invalidation events, achieving eventual consistency between the database and cache without direct service-to-service coupling.

## Production Analogy

An e-commerce platform has a product catalog stored in a relational database and a Redis cache layer serving the product API. When a product's price changes or a user updates their profile, the write service emits a cache invalidation event to Kafka. A dedicated cache service consumes these events and updates or removes the affected cache entries. Even if the cache service restarts or falls behind, it catches up from where it left off -- no invalidation is lost.

## Architecture

```mermaid
flowchart LR
    WS[producer.py<br/>DB Write Service] -->|invalidation events| TOPIC[cache-invalidation<br/>3 partitions]

    TOPIC --> CS[consumer.py<br/>Cache Service]
    CS -->|update/delete| CACHE[(In-Memory Cache)]

    subgraph Kafka Cluster
        TOPIC
    end

    subgraph Cache Layer
        CACHE
    end
```

## Event Flow

1. **Producer** creates the `cache-invalidation` topic with 3 partitions.
2. Producer simulates DB updates: product price changes and user profile updates. Each event is keyed by `entity_id` so that all changes for the same entity are ordered within the same partition.
3. Each event includes `entity_type`, `entity_id`, `action` (update or delete), and `new_value` in the payload.
4. **Consumer** (group `cache-service`) reads events and maintains an in-memory dict representing the cache.
   - On an `update` action: the cache entry is set to the new value.
   - On a `delete` action: the cache entry is removed.
5. The consumer prints the full cache state after processing each event, demonstrating how the cache converges toward the current DB state.

## Partitioning Strategy

**Key-based on entity_id.** All events for the same entity land on the same partition, guaranteeing that updates and deletes for a given product or user are processed in order. This prevents a stale update from overwriting a newer one.

## Delivery Semantics

**At-least-once.** The consumer commits after processing each event. If the consumer crashes before committing, the event is redelivered. Since cache writes are idempotent (setting a key to a value or deleting it), reprocessing is safe.

## Failure Modes

| Failure | What Happens | Mitigation |
|---------|-------------|------------|
| Cache service is down | Events accumulate in Kafka | On restart, the consumer resumes from its last committed offset and replays missed invalidations |
| Consumer processes event but crashes before commit | Event is redelivered and cache write is repeated | Cache writes are idempotent -- setting the same value twice is harmless |
| Producer fails to emit invalidation event | Cache retains stale data | Add TTL-based expiry as a safety net; monitor producer delivery failures |
| Out-of-order events across entities | Not an issue -- ordering is only needed per entity | Keying by entity_id ensures per-entity ordering within a partition |
| Kafka is unavailable | DB writes succeed but invalidation events are not emitted | Buffer events locally or add TTL-based cache expiry as a fallback |

## Tradeoffs

| Choice | Benefit | Cost |
|--------|---------|------|
| Kafka-based invalidation vs direct cache purge | Decoupled, reliable, ordered delivery; works when cache service is temporarily down | Eventual consistency -- brief staleness window between DB write and cache update |
| Keying by entity_id | Per-entity ordering guaranteed | Uneven partition load if some entities are updated far more than others |
| CDC-lite approach (application emits events) | No extra infrastructure (no Debezium/CDC connector needed) | Developer must remember to emit events on every write path; easy to miss one |
| In-memory cache vs distributed cache (Redis) | Simple for demonstration; same pattern applies to Redis or Memcached | Not durable -- cache is lost on restart (rebuild from Kafka replay) |
| At-least-once delivery | No invalidation events are lost | Duplicate processing possible; idempotent writes make this safe |
| No TTL fallback | Simpler system | If an invalidation is missed, stale data persists until the next update |

## Interview Explanation

> "When the database is updated, the write service publishes a cache invalidation event to Kafka, keyed by the entity ID. A cache service consumer picks up these events and updates or removes the corresponding cache entries. This gives us decoupled, reliable invalidation -- if the cache service is down, events queue up in Kafka and are processed when it recovers. Keying by entity ID guarantees ordering per entity, so we never apply a stale update over a fresh one. The cache is eventually consistent with the database, with the staleness window bounded by consumer lag."

## Extension Ideas

- **TTL-based safety net** -- combine event-driven invalidation with short TTLs so stale data self-expires even if an event is missed.
- **CDC integration** -- replace the application-level event emission with Debezium or Kafka Connect to capture every DB change automatically.
- **Batch invalidation** -- group multiple invalidation events into micro-batches for bulk cache operations, reducing round trips to Redis.
- **Cache warming on startup** -- replay the compacted topic from the beginning to rebuild the cache after a cold start.
- **Monitoring staleness** -- track the time delta between the event timestamp and when the cache is actually updated; alert if lag exceeds SLA.
- **Multi-region cache sync** -- use Kafka MirrorMaker to replicate invalidation events across regions for geo-distributed cache coherence.

## What This Teaches You About Kafka

- Kafka acts as a reliable, ordered buffer between the source of truth (DB) and derived state (cache).
- Keying messages by entity ID turns a topic into an ordered stream per entity, which is exactly what cache invalidation needs.
- Consumer group semantics (resume from last offset) make the system self-healing -- missed invalidations are automatically processed on recovery.
- The pattern is a lightweight form of CDC (Change Data Capture) without requiring a dedicated CDC tool.
- Compacted topics can serve as a full cache rebuild source, keeping only the latest state per key.

## What This Teaches You About System Design Interviews

- Cache invalidation is famously one of the hardest problems in computing. Showing a Kafka-based approach demonstrates depth.
- Always discuss the consistency model -- this is eventual consistency, and you should be able to quantify the staleness window.
- Distinguish between invalidation (remove from cache, let next read repopulate) and update (push new value into cache). This example supports both.
- Know why direct invalidation is fragile: tight coupling, no retry on failure, no ordering guarantee.
- Mention that keying by entity prevents the "lost update" problem where an older write overwrites a newer one.
