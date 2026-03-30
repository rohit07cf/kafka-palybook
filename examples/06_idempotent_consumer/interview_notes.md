# Interview Notes: Idempotent Consumer

## Core Concept

An **idempotent consumer** produces the same result whether it processes a
message once or multiple times. Since Kafka's default delivery guarantee is
at-least-once, duplicates are inevitable, and the consumer must handle them
safely.

---

## Key Points to Articulate

### 1. Why Duplicates Are Inevitable

"In any at-least-once delivery system, duplicates happen for several reasons.
A consumer can crash after processing a message but before committing its
offset -- when the partition is reassigned during a rebalance, the new owner
replays from the last committed offset. Producers create duplicates when a
retry succeeds after a timeout that the producer misinterpreted as a failure.
Network partitions can cause committed offsets to be lost. These are not bugs
-- they are inherent properties of distributed systems that prioritise
durability over exactly-once delivery."

### 2. Dedup Strategies

"There are several approaches to handling duplicates, each with different
tradeoffs:

- **Event ID tracking (in-memory set):** Fastest option. Keep a set of seen
  event_ids. Check before processing. Works for single-process demos but lost
  on restart and not shared across instances.

- **Event ID tracking (database table):** Same logic but backed by SQLite,
  PostgreSQL, or Redis. Survives restarts and can be shared across consumer
  instances. Adds latency proportional to the DB round-trip.

- **Database upsert (INSERT ON CONFLICT / UPSERT):** The most common
  production pattern. Instead of a separate dedup check, the business write
  itself is an upsert keyed on a natural identifier (e.g., order_id). This
  atomically combines processing and deduplication.

- **Idempotent operations:** If the operation is naturally idempotent -- like
  setting a value rather than incrementing it -- no dedup tracking is needed.
  `SET balance = 100` is idempotent; `INCREMENT balance BY 100` is not.

- **Kafka transactions (exactly-once semantics / EOS):** Kafka can guarantee
  that a consume-transform-produce pipeline writes each output exactly once.
  But this only works within Kafka. It does not help with external side effects
  like sending an email or calling an API."

### 3. Exactly-Once vs. Idempotent Consumer

"These are complementary, not interchangeable. Kafka's exactly-once semantics
(EOS) use transactions to ensure that offsets and output messages are committed
atomically. This solves duplication within Kafka pipelines. But the moment you
have an external side effect -- writing to a database, calling an HTTP API,
sending a notification -- EOS cannot help. That is where the idempotent consumer
pattern takes over: the application itself checks whether the work has already
been done."

### 4. Designing for Idempotency

"The best approach is to design the entire system for idempotency from day one:

1. Every event carries a globally unique, stable `event_id` (usually a UUID
   assigned at creation time).
2. Business operations use natural keys (order_id, payment_id) with upsert
   semantics.
3. Side effects (emails, notifications, webhooks) are gated behind a dedup
   check on event_id.
4. The dedup store has a TTL to prevent unbounded growth -- you only need to
   remember event_ids for the window in which duplicates can realistically
   arrive (typically minutes to hours, not days)."

---

## Common Interview Questions

**Q: How do you handle duplicates in a distributed system?**
A: I make consumers idempotent. Every event has a unique event_id. Before
processing, the consumer checks a dedup store (Redis, PostgreSQL, or an
in-memory set for simple cases). If the event_id has been seen, we skip it.
For database writes, I prefer upserts keyed on a natural business identifier
so the write itself is idempotent. For non-idempotent side effects like sending
emails, I gate them behind an explicit dedup check.

**Q: What is the difference between exactly-once and idempotent processing?**
A: Exactly-once is a delivery guarantee provided by the messaging system (Kafka
transactions). It ensures a consume-transform-produce pipeline commits output
and offsets atomically. Idempotent processing is an application-level pattern
where the consumer detects and skips duplicates. EOS works within Kafka;
idempotent processing works with any external system. In practice, you often
need both.

**Q: Why not just use Kafka's exactly-once semantics for everything?**
A: EOS only covers the Kafka-to-Kafka path. If your consumer writes to a
database or calls an external API, EOS cannot guarantee that the external
system sees each event exactly once. You still need application-level
idempotency for those side effects. EOS also has a performance cost
(transaction overhead, reduced throughput) and operational complexity
(transactional producer, isolation levels, fencing).

**Q: How do you prevent the dedup store from growing forever?**
A: Use a TTL. Duplicates in Kafka typically arrive within seconds to minutes of
the original (rebalance replay, producer retry). A dedup window of 1-24 hours
is usually sufficient. In Redis, set a TTL on each key. In a database, run a
periodic cleanup job that deletes entries older than the window. Bloom filters
are another option for memory-efficient probabilistic dedup.

**Q: Can you make a non-idempotent operation idempotent?**
A: Yes, by wrapping it in a check-and-execute pattern. For example, sending an
email is not idempotent, but you can make it so: before sending, check a
`sent_notifications` table for the event_id. If found, skip. If not, send the
email and insert the event_id in a single transaction. The operation itself is
not idempotent, but the overall handler is.

---

## Red Flags in Interviews

- Assuming Kafka delivers each message exactly once by default.
- Confusing Kafka's exactly-once semantics (a transaction feature) with
  application-level idempotency (a design pattern).
- Not mentioning a dedup store or assuming in-memory state is sufficient for
  production.
- Forgetting that the dedup store itself needs lifecycle management (TTL,
  eviction, monitoring).
- Saying "we just use idempotent operations" without acknowledging that not
  all operations are naturally idempotent (e.g., sending notifications,
  incrementing counters).
- Not knowing that duplicates come from both the producer side (retries) and
  the consumer side (rebalances).
