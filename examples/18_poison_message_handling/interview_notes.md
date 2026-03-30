# Interview Notes: Poison Message Handling

## Core Concept

A poison message is any message that a consumer cannot successfully process --
garbled bytes, invalid JSON, missing required fields, or data that triggers an
unrecoverable exception. The danger is not the single bad message itself, but that
it blocks every message behind it on the same partition. Without proper handling,
one poison message can cascade into a system-wide outage.

---

## Key Points to Articulate

### 1. Why Poison Messages Are Dangerous

"A Kafka partition is a strictly ordered log. A consumer processes messages in
order and commits offsets sequentially. If a consumer cannot process message at
offset N, it cannot advance to offset N+1. That means every message behind the
poison message on that partition is stuck. If the consumer crashes and restarts,
it reads the same poison message again, crashes again, and enters an infinite
restart loop. Meanwhile, consumer group rebalancing kicks in every time the
consumer dies, adding instability across all partitions in the group."

### 2. Blocking a Partition Means Cascading Failure

"It does not stop at one partition. When a consumer in a group crashes repeatedly,
Kafka triggers rebalances that temporarily halt processing on all partitions
assigned to that consumer. If multiple partitions contain poison messages, you can
reach a state where the entire consumer group is stuck in a rebalance-crash loop.
Downstream services see message lag spike, SLAs are breached, and the backlog
grows until the poison messages are manually removed or skipped."

**Concrete example:** "Imagine a 12-partition topic with 3 consumers. One
consumer gets a poison message on partition 4 and crashes. Kafka reassigns
partition 4 to another consumer, which also crashes. Now two consumers are down
and only one is left to handle all 12 partitions -- and it will eventually receive
the poison partition too."

### 3. Defense Strategies

"The core defense is: never let a single message crash the consumer. Wrap message
processing in a try/except (or try/catch), and if the message is un-processable,
route it to a dead-letter queue and commit the offset. The consumer moves on.
Specific strategies include:

1. **JSON parse validation** -- catch deserialization failures before any
   business logic runs.
2. **Schema validation** -- check that required fields are present and types are
   correct before processing.
3. **Catch-all exception handler** -- even if validation passes, unexpected
   errors in business logic should not crash the consumer.
4. **DLQ routing** -- any message that fails any stage is sent to a DLQ with
   full context for later diagnosis."

### 4. DLQ with Context for Debugging

"A DLQ is only useful if you can diagnose the failure from the DLQ entry alone.
Every dead letter should include: the original raw payload (not re-serialised, so
you see exactly what caused the failure), the error reason, the source topic,
partition, and offset, and a timestamp. We store this context in both the message
body (a JSON envelope) and in Kafka headers for easy filtering. An engineer
should be able to look at a DLQ message and immediately understand what went wrong
and where the poison message came from."

**Follow-up trap:** "Why both headers and body?"
Answer: Headers are lightweight and queryable without deserializing the message,
which is useful for tooling and dashboards. The body contains the full detail
for deep debugging. Some Kafka tooling (ksqlDB, Kafka Streams) can filter on
headers, making it easy to find all DLQ entries from a specific partition or
with a specific error type.

### 5. Monitoring Poison Rate

"Monitoring DLQ depth tells you how many poison messages exist, but the poison
rate tells you how fast they are arriving. A steady low rate might indicate
occasional bad data from one producer -- annoying but not urgent. A sudden spike
means something systemic changed: a producer deployed a breaking schema change,
a serialization library was upgraded incompatibly, or a data pipeline is
corrupting messages in transit. We track poison rate as a percentage of total
messages processed and alert when it exceeds a threshold (e.g., 5%)."

### 6. Schema Validation as Prevention

"The best poison message is one that never enters the topic. Schema validation
at the producer side -- using a schema registry with Avro, Protobuf, or JSON
Schema -- ensures that only well-formed messages are produced. The consumer
still needs defensive handling (because schemas can evolve, producers can
bypass validation, or network issues can corrupt data), but the vast majority
of poison messages are eliminated at the source."

---

## Common Interview Questions

**Q: What is a poison message and why is it dangerous?**
A: A poison message is one that deterministically fails consumer processing. It
is dangerous because it blocks the partition: the consumer cannot advance past it,
every message behind it is stuck, and consumer restarts just re-encounter the same
message. This can cascade into full consumer group failure through repeated
rebalances.

**Q: How do you handle a poison message without blocking the partition?**
A: Catch the processing error, route the message to a dead-letter queue with full
error context, commit the offset, and move on. The consumer never pauses. The DLQ
preserves the message for later diagnosis and replay.

**Q: What information should a DLQ entry contain?**
A: The original raw payload, the error reason, the source topic, partition, and
offset, and a timestamp. This gives an engineer everything needed to diagnose and
reproduce the failure without accessing the original topic.

**Q: How do you prevent poison messages from entering the topic in the first place?**
A: Use schema validation at the producer side via a schema registry. Define
schemas for your events and enforce them at serialization time. This catches
malformed messages before they reach Kafka. However, always pair this with
defensive consumer handling -- schema validation is not foolproof.

**Q: What is the difference between a poison message and a transient failure?**
A: A poison message fails deterministically -- no amount of retrying will fix it
because the message itself is broken. A transient failure is caused by temporary
external conditions (network timeout, service unavailability) -- the same message
will likely succeed if retried later. Poison messages should go straight to the
DLQ. Transient failures should go to a retry topic with backoff.

**Q: How would you handle a situation where 50% of messages are suddenly poison?**
A: This indicates a systemic upstream issue, not isolated bad data. First, alert
immediately. Second, consider pausing consumption (circuit breaker) rather than
flooding the DLQ. Third, investigate the root cause -- likely a producer deployed
a breaking change. Fourth, once fixed, replay the DLQ messages. The key is that
monitoring the poison rate catches this fast.

---

## Red Flags in Interviews

- Processing messages without any error handling -- assuming all messages are valid.
- Retrying poison messages infinitely instead of routing to a DLQ.
- Not committing the offset after routing to the DLQ, causing re-processing.
- DLQ entries that lack context (just the raw bytes with no error reason or source
  information).
- No mention of monitoring poison rate or DLQ depth.
- Treating schema validation as the only defense without defensive consumer logic.
- Not understanding that partition blocking affects all messages behind the poison
  message, not just the current one.
- Ignoring the cascading effect of consumer crashes on the entire consumer group.
