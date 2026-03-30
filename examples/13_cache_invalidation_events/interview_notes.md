# Interview Notes: Cache Invalidation Events

## Core Concept

Cache invalidation is famously one of the two hard problems in computer science
(along with naming things and off-by-one errors). The fundamental challenge is
keeping a cache -- which exists for performance -- consistent with the source of
truth (the database). Kafka provides a reliable, ordered event stream that turns
cache invalidation from a fragile point-to-point operation into a durable,
decoupled pipeline.

---

## Key Points to Articulate

### 1. Eventual Consistency and the Staleness Window

"When the DB is updated, there is a brief period before the cache reflects the
change. This is eventual consistency. The staleness window is bounded by Kafka
consumer lag -- typically milliseconds to low seconds under normal load. For most
applications (product catalogs, user profiles, settings), this is perfectly
acceptable. For the rare cases where it is not (e.g., account balance after a
debit), you bypass the cache and read from the DB directly."

Key nuance: eventual consistency is not *broken* consistency. The system
converges to the correct state. The question is whether your use case tolerates
the convergence delay.

### 2. Why Not Invalidate Directly?

"The simplest approach is to have the write service call the cache service
directly -- delete the key, or push the new value. This works until it doesn't:

- **Coupling:** The write service must know about every cache instance and cache
  key format. Adding a new cache layer means changing the write service.
- **Reliability:** If the cache service is down, restarting, or unreachable at
  the moment of the write, the invalidation is lost. The cache stays stale
  indefinitely (or until TTL expires).
- **Ordering:** Under load, concurrent direct invalidations can arrive
  out of order, causing an older value to overwrite a newer one.
- **Fan-out:** If multiple services cache the same data, the write service must
  call all of them -- and handle partial failures.

Kafka solves all four: the write service emits one event, consumers are
decoupled, delivery is reliable (events persist until consumed), and ordering
is guaranteed per partition key."

### 3. CDC-Lite: Application-Level Change Events

"This pattern is a lightweight form of Change Data Capture (CDC). Instead of
using a full CDC tool like Debezium that tails the database's transaction log,
the application itself emits an event after each write. The tradeoff:

- **Pro:** No additional infrastructure. No connector to configure and monitor.
  The application controls exactly what events are emitted.
- **Con:** Every code path that writes to the DB must also emit an event. If a
  developer adds a new write path and forgets the event, the cache goes stale
  with no signal. Full CDC captures everything by design.

In practice, many teams start with application-level events and graduate to
Debezium when the number of write paths becomes hard to track."

### 4. Ordering by Entity Key

"We key messages by entity_id (e.g., `product-42`). Kafka guarantees ordering
within a partition, and the default partitioner maps the same key to the same
partition. This means all updates for product-42 are processed in the exact
order they were written to the DB. Without this, a price change from $29.99 to
$24.99 followed by $24.99 to $19.99 could be applied in reverse, leaving the
cache with the wrong price."

This is the critical insight interviewers look for: ordering matters *per
entity*, and Kafka's key-based partitioning gives you exactly that.

### 5. Kafka's Advantages for Cache Invalidation

| Advantage | How It Helps |
|-----------|-------------|
| **Reliable delivery** | Events persist on disk and survive broker restarts. No invalidation is silently lost. |
| **Ordering per key** | Prevents stale writes from overwriting fresh ones for the same entity. |
| **Decoupling** | Write service does not know or care about cache topology. New cache consumers can be added without changing the producer. |
| **Replay for cache rebuild** | After a cache wipe or cold start, the consumer can replay from the beginning (or from a compacted topic) to rebuild the full cache. |
| **Consumer group semantics** | Multiple cache service instances can share the load, with Kafka managing partition assignment. |
| **Backpressure** | If the cache service is slow, events queue in Kafka rather than being dropped. |

### 6. Kafka-Based Invalidation vs TTL-Based Expiry

| Aspect | Event-Driven (Kafka) | TTL-Based |
|--------|---------------------|-----------|
| **Staleness** | Bounded by consumer lag (ms to seconds) | Bounded by TTL duration (often minutes to hours) |
| **Consistency** | Near-real-time | Periodic -- cache may serve stale data for the full TTL window |
| **Complexity** | Requires Kafka infrastructure and consumer | Simple -- just set TTL on cache entries |
| **Missed updates** | Caught by consumer replay | Automatically resolved when TTL expires |
| **DB load** | Low -- cache is only repopulated on actual changes | Higher -- every TTL expiry triggers a DB read regardless of whether data changed |
| **Best for** | High-traffic entities with frequent updates | Infrequently changing data where staleness is tolerable |

"In practice, use both: event-driven invalidation for timely updates, plus a
longer TTL as a safety net in case an event is missed."

---

## Common Interview Questions

**Q: How do you handle cache invalidation in a distributed system?**
A: "The write service publishes a cache invalidation event to Kafka, keyed by
entity ID. Cache services consume these events and update or remove their local
entries. This decouples the write path from the cache layer, provides reliable
delivery, and guarantees per-entity ordering. The cache is eventually consistent
with the DB, with staleness bounded by consumer lag."

**Q: Why use Kafka instead of just calling the cache directly?**
A: "Direct invalidation creates tight coupling and is not resilient to failures.
If the cache service is down when the write happens, the invalidation is lost.
Kafka buffers the event and delivers it when the consumer is ready. It also
handles fan-out (multiple cache consumers), ordering (per partition key), and
replay (for cache rebuilds)."

**Q: How do you rebuild the cache after a cold start?**
A: "If the invalidation topic uses log compaction, it retains the latest value
for each key. The cache service can consume from the beginning of the compacted
topic to rebuild its full state. Alternatively, seed the cache from the DB on
startup and then switch to consuming from the latest offset."

**Q: What if the producer fails to emit an invalidation event?**
A: "This is the dual-write problem. The DB is updated but the event is not
emitted. Mitigations include: (1) the transactional outbox pattern -- write the
event to a DB outbox table in the same transaction, then a separate process
polls or tails the outbox and publishes to Kafka; (2) full CDC with Debezium
that captures every DB change from the WAL; (3) TTL-based cache expiry as a
safety net."

**Q: How do you prevent a stale event from overwriting a fresh cache entry?**
A: "Key all events by entity ID. Kafka guarantees ordering within a partition,
and the same key always maps to the same partition. So updates for entity X are
always processed in order. If you need stronger protection, include a version
number or timestamp in the event and reject updates with an older version."

**Q: What consistency guarantee does this provide?**
A: "Eventual consistency. After a DB write, there is a brief window where the
cache holds the old value. The window length equals the time for the event to
flow through Kafka and be processed by the consumer -- typically milliseconds
under normal conditions. For use cases requiring strong consistency, read from
the DB directly or use a read-through cache."

---

## Red Flags in Interviews

- Claiming the cache is always consistent with the DB (it is eventually
  consistent -- acknowledge the staleness window).
- Not mentioning the dual-write problem (DB updated but event not emitted).
- Ignoring per-entity ordering -- saying "it does not matter what order events
  arrive" when it clearly does for the same entity.
- Using only TTL-based invalidation for high-frequency updates without
  acknowledging the staleness cost.
- Not considering cache rebuild strategy after a cold start or cache wipe.
- Treating cache invalidation as a simple problem -- interviewers want to see
  you appreciate the subtleties (ordering, reliability, consistency model).
