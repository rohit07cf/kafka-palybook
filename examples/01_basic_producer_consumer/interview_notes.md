# Interview Notes: Basic Producer / Consumer

## 60-Second Explanation

> "Kafka is a distributed commit log. A **producer** appends messages to a **topic**, which is split into **partitions** for parallelism. A **consumer** reads messages from those partitions and tracks its position with an **offset**. Consumers belong to a **consumer group** -- Kafka assigns each partition to exactly one consumer in the group, so you can scale reads by adding consumers up to the partition count. Offsets can be committed automatically or manually; manual commit after processing gives **at-least-once** delivery, meaning a crash before commit causes redelivery but never data loss."

## 3-Minute Deep Dive

1. **Producer side.** The producer serializes the event (here as JSON), picks a partition (round-robin when no key is set, hash-based when a key is provided), and sends the record to the partition leader broker. The broker appends it to the commit log and returns an acknowledgement. Our delivery callback fires on ack, logging the partition and offset.

2. **Broker storage.** The topic `basic-events` has 3 partitions. Each partition is an ordered, immutable sequence of records. Records are identified by their offset within the partition. Retention is time- or size-based (default 7 days). Partitions are the unit of replication and parallelism.

3. **Consumer side.** The consumer subscribes by group ID. Kafka's group coordinator assigns partitions to consumers in the group (one partition per consumer max). The consumer polls in a loop, deserializes the message, runs the handler, then commits the offset. If the consumer crashes after processing but before committing, the message will be redelivered on restart -- this is at-least-once semantics.

4. **Scaling.** To increase throughput, add more partitions and more consumers to the group. With 3 partitions, up to 3 consumers can work in parallel. Beyond that, extra consumers sit idle. If a consumer leaves the group, Kafka triggers a **rebalance** and reassigns its partitions to remaining members.

## Common Follow-Up Questions

### "What if the consumer crashes?"

If the consumer crashes **before** committing the offset, Kafka still has the old committed offset. When the consumer (or a replacement) restarts, it resumes from the last committed offset, reprocessing the uncommitted message. This is safe as long as the handler is **idempotent** -- processing the same message twice produces the same result (e.g., upsert instead of insert, or deduplication by event_id).

### "How do you handle duplicates?"

At-least-once delivery means duplicates are possible. Common strategies:

- **Idempotent handlers:** Use the `event_id` as a natural deduplication key. Before processing, check if the event_id has already been handled (e.g., in a database unique constraint or a Redis set).
- **Idempotent producer:** Enable `enable.idempotence=true` on the producer to prevent broker-side duplicates from retries.
- **Exactly-once semantics (EOS):** Use Kafka transactions (`transactional.id`) for consume-transform-produce pipelines where both the output write and offset commit happen atomically.

### "How would you monitor this?"

- **Consumer lag:** The difference between the latest offset in each partition and the consumer's committed offset. Tools: Kafka's `consumer_groups` CLI, Burrow, Prometheus + JMX exporters, or Confluent Control Center. Rising lag means the consumer cannot keep up.
- **Throughput metrics:** Messages produced/consumed per second via JMX (`records-per-second-avg`).
- **Error rates:** Track delivery failures in the producer callback and consumer exceptions.
- **End-to-end latency:** Measure the time between `occurred_at` in the event and the wall clock at consumption time.
- **Alerting:** Alert on sustained consumer lag growth, consumer group state changes (e.g., frequent rebalances), and under-replicated partitions.

### "What ordering guarantees does this have?"

Messages are ordered **within a partition** but not across partitions. Since this example uses round-robin (no key), two events for the same user could land on different partitions and be consumed out of order. To guarantee per-user ordering, set the message key to `user_id` -- all events with the same key go to the same partition.

### "How does this scale in production?"

| Dimension | How to Scale |
|-----------|-------------|
| Write throughput | Add partitions; each partition can be written to independently |
| Read throughput | Add consumers to the group (max = partition count) |
| Storage | Increase retention or add brokers; partitions spread across brokers |
| Availability | Increase replication factor (typically 3); use `min.insync.replicas=2` |
| Cross-region | Use MirrorMaker 2 or Confluent Cluster Linking |

## What the Interviewer Is Testing

1. **Fundamentals:** Do you understand topics, partitions, offsets, and consumer groups?
2. **Delivery semantics:** Can you explain at-most-once, at-least-once, and exactly-once and when each applies?
3. **Failure reasoning:** What happens on crash? Do you think about idempotency automatically?
4. **Scaling intuition:** Do you know that partitions are the unit of parallelism and that consumers in a group cannot exceed the partition count?
5. **Production awareness:** Do you mention monitoring (consumer lag), replication, and operational concerns without being prompted?
