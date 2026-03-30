# Interview Notes -- Partitioning and Ordering

## Core Concept

Kafka ordering is **per-partition**, not per-topic.  If you need events for
the same entity processed in order, you must ensure they land on the same
partition by using a consistent message key.

## Key Questions and Answers

### "How does Kafka guarantee message ordering?"

Kafka appends messages to a partition log in the order they arrive.  A
consumer reads that log sequentially, so it sees messages in exactly the
write order.  This guarantee holds **only within a single partition**.
Across partitions there is no ordering.

### "How do you choose a message key?"

Pick the identifier of the entity whose events must be ordered:

| Use case | Good key | Why |
|---|---|---|
| Order lifecycle | `order_id` | All events for one order stay together |
| User activity stream | `user_id` | Per-user ordering for session reconstruction |
| IoT sensor readings | `sensor_id` | Per-sensor time-series stays ordered |
| Bank transactions | `account_id` | Per-account ordering for balance correctness |
| Chat messages | `conversation_id` | Messages in a thread stay in order |

The pattern: **"What entity must never have its events reordered?"** -- use
that entity's ID as the key.

### "What happens if you don't set a key?"

The producer uses sticky round-robin partitioning.  Messages spread evenly
across partitions, maximising throughput, but there are zero ordering
guarantees for any entity.

### "What is a hot partition and how do you handle it?"

A hot partition occurs when one key receives disproportionate traffic.  All
messages for that key go to one partition, so one broker and one consumer
bear the entire load.

Mitigations:
- **Compound key** -- append a sub-shard suffix (e.g., `customer-123-shard-0`)
  to spread load across multiple partitions.  You lose strict ordering but
  gain parallelism.
- **Separate topic** -- route high-volume entities to a dedicated topic with
  its own consumer pool.
- **Accept it** -- if ordering is non-negotiable and the hot key is
  temporary (e.g., a flash sale), just let it be and scale the consumer
  vertically.

### "What happens if you change the partition count?"

The default partitioner computes `hash(key) % num_partitions`.  Changing
`num_partitions` changes the modulus, so the same key may now map to a
different partition.  Old events stay on the old partition; new events go to
the new one.  You lose ordering continuity for that key.

**Rule of thumb:** decide your partition count up front for topics that rely
on key-based ordering.  If you must scale, create a new topic and migrate.

### "What if the producer retries and messages arrive out of order?"

With `enable.idempotence=false` and `max.in.flight.requests.per.connection > 1`,
a retry of batch N could arrive after batch N+1, breaking partition-level
ordering.  Setting `enable.idempotence=true` (the default since Kafka 3.0)
solves this by assigning sequence numbers and having the broker reject
out-of-order writes.

### "Can you have global ordering across all keys?"

Yes -- use a single partition.  But then you are limited to one consumer per
group, which caps throughput.  This is acceptable for low-volume topics
(e.g., a config-change log) but not for high-throughput data.

## Quick Mental Model

```
1 topic  =  N partitions
1 partition  =  ordered, immutable, append-only log
same key  =>  same partition  =>  ordered consumption
different keys  =>  maybe different partitions  =>  no ordering guarantee
```

## Common Follow-ups

- "How many partitions should I create?" -- Enough for your target throughput
  (rule of thumb: 1 partition handles ~10 MB/s).  More partitions mean more
  parallelism but more overhead (file handles, rebalance time, end-to-end
  latency).
- "Can I reorder messages after consuming?" -- Yes, buffer and sort in the
  consumer, but this adds complexity and latency.  It is usually better to
  fix the partitioning strategy upstream.
- "What about Kafka Streams or ksqlDB?" -- They build on the same partition-
  level ordering guarantee.  A KTable re-keyed by a different field will
  trigger a repartition (internal topic), which is essentially Kafka solving
  the key-change problem for you.
