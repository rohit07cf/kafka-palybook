# Interview Notes: Replay and Offset Reset

## Core Concept

Kafka is a **durable, replayable log**, not a transient message queue. Messages
are retained for a configurable period (or indefinitely with compaction),
meaning consumers can re-read historical events at any time within the
retention window. This replay capability is one of Kafka's most significant
architectural advantages over traditional message brokers.

---

## Key Points to Articulate

### 1. Replay as Kafka's Superpower vs Traditional Queues

"In a traditional message queue like RabbitMQ or SQS, a message is deleted once
a consumer acknowledges it. If you need to reprocess, the data is gone. Kafka
fundamentally differs: messages live in the log regardless of consumption.
Multiple consumer groups can each read the same data independently, and any
consumer can rewind to an earlier offset to re-read events. This makes Kafka a
system of record, not just a transport layer."

**Why this matters:** Event sourcing, CQRS, building new read models, auditing,
debugging production issues -- all depend on being able to go back and replay
the stream.

### 2. Offset Management

"Every consumer group maintains a **committed offset** per partition -- this is
the position up to which the group has successfully processed messages. Kafka
stores these offsets in an internal topic (`__consumer_offsets`). The consumer
controls when and how offsets advance, which is the foundation for replay."

Key offset concepts:
- **Committed offset:** The last offset the consumer has confirmed processing.
- **Current position:** Where the consumer is actually reading (may be ahead
  of the committed offset).
- **Log-end offset (LEO):** The offset of the next message that will be written
  to the partition.
- **Consumer lag:** The difference between LEO and the committed offset.

### 3. Auto-commit vs Manual Commit

"Auto-commit (`enable.auto.commit=true`) stores offsets periodically in the
background, typically every 5 seconds. Manual commit stores offsets only when
your code explicitly calls `commit()`. The choice has direct implications for
data safety."

| Aspect | Auto-commit | Manual commit |
|--------|-------------|---------------|
| **Simplicity** | Easier -- no commit calls needed | Requires explicit `commit()` calls |
| **Data loss risk** | Messages can be skipped if the consumer crashes after auto-commit but before processing | No data loss -- uncommitted messages are re-delivered |
| **Duplicate risk** | Lower (but hides silent data loss) | Higher -- crash before commit means reprocessing |
| **Guarantee** | At-most-once (effectively) | At-least-once |
| **When to use** | Non-critical, loss-tolerant workloads | Production workloads where every message matters |

"In practice, I always use manual commit for anything beyond prototyping. The
at-least-once guarantee combined with idempotent processing gives you
effectively exactly-once semantics at the application level."

### 4. Reprocessing Scenarios

**Bug fix replay:** "A consumer had a bug that wrote incorrect data to a
downstream database. After deploying the fix, we replay the source events
to rebuild the correct state. We can either reset the existing consumer group's
offsets or spin up a new consumer group that reads from the beginning."

**Backfill for new services:** "When a new microservice comes online and needs
historical data, it joins with a fresh consumer group. With
`auto.offset.reset=earliest`, it reads the entire retained history to build
its materialised view before catching up to real-time."

**Schema evolution:** "After changing how events are interpreted (e.g., a new
field mapping), replay allows us to recompute derived data under the new
schema without any special migration tooling."

**A/B testing pipelines:** "Replay the same stream through two different
processing pipelines to compare outputs -- impossible with destructive queues."

### 5. Retention Policies

"Replay is bounded by retention. Kafka offers two retention dimensions:

- **Time-based** (`retention.ms`): Messages older than this are deleted.
  Default is 7 days.
- **Size-based** (`retention.bytes`): Per-partition cap. Oldest segments are
  deleted when the partition exceeds this size.
- **Compaction** (`cleanup.policy=compact`): Keeps only the latest value per
  key. Useful for state rebuild but not full event replay.

The retention window is your replay window. If you need indefinite replay, use
compacted topics for state or archive events to object storage (e.g., S3) via
Kafka Connect."

---

## Common Interview Questions

**Q: How would you replay events after finding a bug in a consumer?**
A: Three approaches depending on context:
1. **New consumer group** -- Create a consumer with a different `group.id` and
   `auto.offset.reset=earliest`. Simplest approach, does not disturb the
   original group's offsets.
2. **Reset offsets on existing group** -- Stop the consumer, use
   `kafka-consumer-groups.sh --reset-offsets --to-earliest`, then restart. This
   replays within the same group.
3. **Manual assign + seek** -- Use `assign()` to take specific partitions and
   `seek()` to a precise offset or timestamp. Best for surgical replay of a
   specific partition or time range.

**Q: What is `auto.offset.reset` and when does it apply?**
A: It determines where a consumer starts reading when there is **no committed
offset** for its group on a partition. `earliest` starts from the beginning of
retained data; `latest` starts from the current end (only new messages). It
does NOT apply when a committed offset already exists -- in that case, the
consumer resumes from the committed offset.

**Q: Can you replay only a subset of events?**
A: Yes. With `assign()` + `seek()`, you can target specific partitions and
offsets. You can also use `offsetsForTimes()` to find the offset corresponding
to a timestamp, then seek to that position. This is useful for replaying events
from "last Tuesday at 3 PM" rather than from the very beginning.

**Q: What is the difference between `subscribe()` and `assign()`?**
A: `subscribe()` uses consumer-group coordination -- Kafka automatically assigns
partitions and handles rebalancing. `assign()` is manual -- you explicitly take
ownership of specific partitions, bypassing group coordination. Use `subscribe()`
for normal consumption and `assign()` for controlled replay or testing.

**Q: How do you prevent a replay from affecting production consumers?**
A: Use a different consumer group ID. Consumer groups are independent -- each
maintains its own offsets. A replay consumer in group B does not move group A's
offsets. The producer and the topic are unaffected; only the replay consumer's
group state changes.

**Q: What happens if retention expires before you can replay?**
A: The data is gone. This is why retention policy design is critical. For
important event streams, consider: longer retention (weeks or months), tiered
storage (Kafka 3.6+), or archiving to S3/GCS via Kafka Connect. Compacted
topics preserve the latest state per key indefinitely but lose intermediate
events.

---

## Red Flags in Interviews

- Saying Kafka "deletes messages after consumption" (confusing it with queues).
- Not knowing the difference between `earliest` and `latest` for
  `auto.offset.reset`.
- Using auto-commit in production without acknowledging the data-loss risk.
- Not mentioning consumer group isolation when discussing replay strategy.
- Treating replay as a rare edge case rather than a core architectural feature.
- Forgetting that `auto.offset.reset` only applies when there is no committed
  offset (not on every restart).
