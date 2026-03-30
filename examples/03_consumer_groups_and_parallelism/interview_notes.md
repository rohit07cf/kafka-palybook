# Interview Notes: Consumer Groups and Parallelism

## Core Concept

A **consumer group** is Kafka's primary mechanism for parallel consumption.
Multiple consumers that share the same `group.id` split the partitions of a
topic among themselves, so each message is delivered to exactly one consumer in
the group.

---

## Key Points to Articulate

### 1. Consumer Groups as the Parallelism Mechanism

"Kafka achieves parallel consumption through consumer groups. Each consumer in a
group is assigned a distinct subset of partitions. This means the same message
is never delivered to two consumers in the same group -- it is the partition
assignment that provides the parallelism, not message-level routing."

### 2. Partition Assignment Strategy

"When a consumer joins a group, the group coordinator triggers a rebalance. The
default partition assignor (RangeAssignor) distributes partitions roughly evenly.
For example, 4 partitions and 2 consumers means each gets 2. With 3 consumers,
the split is 2-1-1. You can also use StickyAssignor or CooperativeStickyAssignor
to minimize partition movement during rebalances."

### 3. More Consumers Than Partitions

"If you have more consumers than partitions, the excess consumers sit idle. They
receive no partition assignments and process no messages. This is a hard ceiling:
the maximum parallelism within a single consumer group equals the number of
partitions on the topic. Idle consumers are not wasted though -- they act as hot
standbys that automatically pick up partitions if an active consumer fails."

**Follow-up trap:** "Can you increase parallelism beyond the partition count?"
Answer: Not within a single consumer group. You would need to either increase the
partition count (operational cost, cannot decrease later) or use multiple consumer
groups (but then each group gets all messages, which changes semantics).

### 4. Rebalancing Cost

"Rebalancing is the process where Kafka redistributes partitions among group
members. It happens when a consumer joins, leaves, or is considered dead
(missed heartbeats). During a rebalance:

- **Stop-the-world (eager):** All consumers stop fetching, release their
  partitions, and get new assignments. This causes a processing pause.
- **Cooperative/incremental:** Only the partitions being moved are paused. Other
  partitions continue processing. This is the preferred strategy for production.

Frequent rebalances are a performance killer. Common causes: consumers crashing,
long GC pauses, processing taking longer than `max.poll.interval.ms`, or
deploying by restarting all consumers at once."

### 5. Scaling Strategy

"The right scaling approach:

1. **Start with enough partitions.** Choose a partition count based on your
   expected peak parallelism. Partitions can be added later but never removed.
2. **Scale consumers up to the partition count.** Each new consumer takes over
   some partitions from existing consumers.
3. **Monitor consumer lag.** If lag grows despite having consumers equal to
   partitions, the bottleneck is processing speed -- optimize the handler or
   increase partitions.
4. **Use cooperative rebalancing** (`partition.assignment.strategy=
   CooperativeStickyAssignor`) to minimize disruption when scaling.
5. **Consider static group membership** (`group.instance.id`) for
   predictable deployments where consumers restart frequently (e.g., rolling
   deploys). This avoids unnecessary rebalances during restarts."

---

## Common Interview Questions

**Q: How does Kafka distribute messages to consumers?**
A: Kafka does not distribute individual messages. It assigns entire partitions to
consumers within a group. All messages in a given partition go to one consumer.
The producer determines which partition a message lands in (via key hashing or
round-robin).

**Q: What happens if a consumer in a group dies?**
A: The group coordinator detects the missing heartbeat after `session.timeout.ms`
and triggers a rebalance. The dead consumer's partitions are redistributed among
the surviving members. Messages are re-consumed from the last committed offset,
so uncommitted work may be reprocessed (at-least-once semantics).

**Q: How do you decide on the number of partitions?**
A: Partitions set the upper bound on parallelism. I consider peak throughput
requirements, divide by per-consumer throughput, and add headroom. For example,
if I need 100 MB/s and each consumer handles 25 MB/s, I need at least 4
partitions. I typically overshoot slightly because partitions cannot be decreased.

**Q: What is the difference between multiple consumers in one group vs. multiple groups?**
A: Within one group, partitions are split -- each message goes to one consumer
(work distribution). With multiple groups, each group independently gets all
messages (fan-out / broadcast). These are fundamentally different patterns.

**Q: How do you avoid rebalance storms?**
A: Use cooperative sticky assignor, set appropriate `session.timeout.ms` and
`max.poll.interval.ms`, use static group membership for rolling deploys, and
ensure consumers process messages faster than the poll interval.

---

## Red Flags in Interviews

- Saying consumers "share" messages without mentioning partitions.
- Not knowing that idle consumers exist when count exceeds partitions.
- Treating Kafka like a traditional message queue with per-message routing.
- Ignoring rebalance cost when discussing scaling.
- Not mentioning that partition count is the parallelism ceiling.
