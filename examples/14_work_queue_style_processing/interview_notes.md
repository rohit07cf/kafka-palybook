# Interview Notes: Work Queue Style Processing

## Core Concept

Kafka can act as a **work queue** to distribute background tasks across a pool
of worker consumers, but it operates on fundamentally different principles than
dedicated message queues like RabbitMQ or SQS.  Understanding when Kafka fits
this role -- and when it does not -- is a common interview topic that tests
architectural judgement.

---

## Key Points to Articulate

### 1. When Kafka Works as a Work Queue vs When RabbitMQ/SQS Is Better

"Kafka works well as a work queue when you already have it in your stack and the
workload maps naturally to partitions.  If tasks are keyed by an entity -- say a
user ID or file ID -- Kafka gives you per-key ordering for free and lets you
replay failed batches.  But if you need per-message acknowledgement, priority
queues, or the ability to scale consumers beyond the partition count without
repartitioning, a dedicated queue like RabbitMQ or SQS is the simpler tool."

When Kafka fits:
- You need **ordering guarantees per key** (all tasks for the same entity
  processed in order).
- You want **replay** capability -- reprocess tasks after a bug fix.
- The partition count provides **sufficient parallelism** for your workload.
- You already operate Kafka and want to **avoid adding another system**.

When RabbitMQ/SQS is better:
- You need **per-message ack/nack** with individual redelivery.
- You need **priority queues** or complex routing (exchanges, headers).
- You want to **scale consumers elastically** beyond a fixed partition count.
- Tasks have **highly variable processing times** and you want fine-grained
  load balancing (competing consumers, not partition assignment).
- You need **visibility timeout** semantics (message hidden from others while
  one consumer processes it).

### 2. Partition-Based vs Message-Based Distribution

"The fundamental difference is the unit of parallelism.  In RabbitMQ or SQS,
each message is independently routable to any idle consumer -- this is
*message-based* distribution.  In Kafka, the unit is the *partition*.  A
partition is exclusively owned by one consumer within a group.  This means
if you have 4 partitions, you can have at most 4 concurrent workers.  Adding
a 5th worker leaves it idle."

Implications:
- **Kafka:** Parallelism is planned at topic creation time (partition count).
  Changing it later requires repartitioning, which can break key-based ordering.
- **RabbitMQ/SQS:** Parallelism is elastic -- just start more consumers.  No
  planning needed.
- **Kafka:** A slow task blocks the entire partition.  Other tasks in that
  partition wait even if other workers are idle.
- **RabbitMQ/SQS:** A slow task only blocks one consumer.  Others continue
  grabbing messages from the shared queue.

### 3. No Per-Message Ack -- Partition-Level Commits

"Kafka does not have per-message acknowledgement.  Instead, consumers commit an
*offset* per partition -- a marker saying 'I have processed everything up to
this point.'  This means if you process messages at offsets 0, 1, 2 and then
crash before committing, all three will be redelivered on restart.  You cannot
selectively reject offset 1 and acknowledge offsets 0 and 2."

What this means in practice:
- **At-least-once delivery:** Messages may be processed more than once after a
  crash.  Workers must be **idempotent**.
- **No selective retry:** You cannot nack a single failed message and have it
  redelivered while continuing with the rest.  The typical workaround is to
  publish failed tasks to a retry topic or DLQ.
- **Head-of-line blocking:** If a task at offset N fails and you cannot skip
  it, processing of the entire partition stalls.  RabbitMQ lets you nack and
  requeue the single message.
- **Commit frequency trade-off:** Committing after every message maximises
  safety but adds latency.  Committing in batches improves throughput but
  increases the reprocessing window after a crash.

### 4. Redelivery Semantics Differences

"In SQS, a message becomes invisible for a configurable timeout.  If the
consumer does not delete it within that window, it reappears for another
consumer.  This is great for handling slow or crashed workers -- the message
automatically retries.  Kafka has no such mechanism.  If a consumer crashes,
the partition is reassigned to another consumer in the group during
rebalancing, and that consumer resumes from the last committed offset.  Any
messages processed but not committed are redelivered, but there is no
per-message timeout or automatic retry."

| Aspect | Kafka | SQS / RabbitMQ |
|--------|-------|----------------|
| **Failure recovery** | Partition reassignment via rebalance | Visibility timeout expiry or nack |
| **Granularity** | All uncommitted messages in partition | Individual message |
| **Time to recover** | Rebalance delay (seconds to minutes) | Visibility timeout (configurable) |
| **Poison message handling** | Must implement DLQ / skip logic manually | Dead-letter queue built in (SQS) or via nack + DLQ (RabbitMQ) |

---

## Common Interview Questions

**Q: Your team uses Kafka and needs to process background jobs.  Should you use
Kafka as the work queue or introduce RabbitMQ?**
A: It depends on the workload.  If tasks are keyed (e.g., per-user or per-file),
you need ordering, and the partition count gives enough parallelism, Kafka avoids
adding operational complexity.  If tasks are independent, processing times vary
widely, and you need elastic scaling or per-message retry, RabbitMQ is the
better fit.  The cost of operating a second system is real, but so is the cost
of fighting Kafka's semantics for a workload it was not designed for.

**Q: What happens if one task takes 10 minutes while others take 1 second?**
A: In Kafka, that slow task blocks its partition.  Other tasks assigned to the
same partition wait.  Workers handling other partitions are unaffected but cannot
help with the backlog on the slow partition.  In RabbitMQ, only one consumer is
blocked -- others continue grabbing messages.  For Kafka, mitigations include:
using more partitions to reduce head-of-line blocking impact, setting processing
timeouts, or offloading long-running work asynchronously.

**Q: How do you handle a poison message (a task that always fails)?**
A: Kafka does not natively skip messages.  Common patterns: (1) track retry
count in headers or payload and publish to a DLQ topic after N failures,
(2) commit the offset and log the failure to proceed past it, (3) use a
circuit breaker that detects repeated failures on the same offset.  SQS
handles this natively with its maxReceiveCount and dead-letter queue
configuration.

**Q: Can you have more workers than partitions?**
A: No, within a single consumer group.  Extra consumers sit idle.  To scale
beyond the partition count, you must either increase partitions (which may
break key ordering) or use a secondary dispatch mechanism.  This is a key
limitation of using Kafka as a work queue.

**Q: How do you ensure a task is not processed twice?**
A: You cannot prevent redelivery in Kafka (at-least-once semantics).  Instead,
make processing idempotent: use the event_id or a task-specific idempotency
key to detect duplicates in the worker.  Store processed task IDs in a
database or cache and skip duplicates.

---

## Red Flags in Interviews

- Treating Kafka as a drop-in replacement for RabbitMQ/SQS without
  acknowledging the semantic differences.
- Not knowing that partition count limits consumer parallelism.
- Assuming Kafka has per-message ack/nack like traditional queues.
- Not mentioning idempotency when discussing at-least-once delivery in a
  work queue context.
- Ignoring head-of-line blocking as a real issue when tasks have variable
  processing times.
- Saying "just add more consumers" without understanding the partition cap.
