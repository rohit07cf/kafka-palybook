# Example 14 -- Work Queue Style Processing

## Goal

Demonstrate how Kafka can be used as a **work queue** to distribute background
processing tasks (image resizing, thumbnail generation, format conversion)
across a pool of worker consumers.  While Kafka is fundamentally a distributed
log -- not a traditional task queue -- it can effectively serve as a task
distributor when the workload characteristics align with partition-based
parallelism.

This example covers:

* **Kafka as a task distributor** -- producing work items and consuming them
  across multiple worker instances.
* **Partition-based parallelism** -- how partitions determine the degree of
  concurrent processing.
* **Comparison with dedicated queues** -- when Kafka works well vs when
  RabbitMQ or SQS is a simpler, better fit.
* **Consumer group semantics for work distribution** -- each task is processed
  by exactly one worker in the group.

---

## Architecture

```mermaid
flowchart LR
    API[producer.py\nAPI / Task Submitter] -->|15 tasks| T[[image-processing-tasks\n4 partitions]]

    subgraph "Worker Pool (consumer group: image-workers)"
        T --> W1[worker.py --worker-id 1]
        T --> W2[worker.py --worker-id 2]
        T --> W3[worker.py --worker-id 3]
    end

    style T fill:#f5f5f5,stroke:#333
```

### How partitions distribute work

```mermaid
graph TB
    subgraph "Topic: image-processing-tasks"
        P0[Partition 0]
        P1[Partition 1]
        P2[Partition 2]
        P3[Partition 3]
    end

    subgraph "Consumer Group: image-workers"
        W1[Worker 1]
        W2[Worker 2]
        W3[Worker 3]
    end

    P0 --> W1
    P1 --> W1
    P2 --> W2
    P3 --> W3
```

With 4 partitions and 3 workers, Kafka assigns partitions to workers via its
consumer group protocol.  One worker will handle 2 partitions while the others
handle 1 each.  Adding a 4th worker rebalances to an even 1:1 mapping.  A 5th
worker would sit idle -- **the number of partitions is the upper bound on
parallelism** within a single consumer group.

---

## Kafka as a Work Queue vs Dedicated Queues

| Aspect | Kafka | RabbitMQ / SQS |
|--------|-------|----------------|
| **Parallelism model** | Partition-based -- each partition consumed by one worker | Message-based -- any idle consumer grabs the next message |
| **Acknowledgement** | Partition-level offset commits (not per-message ack) | Per-message ack / nack / reject |
| **Redelivery** | Uncommitted messages redelivered from last committed offset (may include already-processed messages) | Individual message redelivery after visibility timeout |
| **Ordering** | Guaranteed within a partition | No ordering guarantees (or limited with FIFO queues) |
| **Message retention** | Retained after consumption (replay possible) | Deleted after acknowledgement |
| **Scaling consumers** | Capped by partition count | Unlimited consumers can compete for messages |
| **Selective routing** | Key-based partitioning only | Rich routing, priority queues, headers exchange |

### When Kafka works well as a work queue

- You already have Kafka in your infrastructure.
- You need ordering guarantees per key (e.g., all tasks for the same file
  processed sequentially).
- You want replay capability for failed or reprocessed tasks.
- The partition count provides sufficient parallelism for your workload.

### When dedicated queues are simpler

- You need per-message acknowledgement and selective retry/requeue.
- You need to scale consumers beyond the partition count without repartitioning.
- You want priority queues or complex routing logic.
- You need visibility timeout semantics (message invisible to other consumers
  while being processed).
- Your workload has highly variable processing times and you want fine-grained
  load balancing across consumers.

---

## Files

| File | Purpose |
|------|---------|
| `producer.py` | Creates the `image-processing-tasks` topic (4 partitions) and produces 15 image processing task events |
| `worker.py` | Worker consumer (group `image-workers`) that simulates task processing with random delays |
| `interview_notes.md` | Key talking points for interviews |

---

## Running

```bash
# 1. Produce 15 image processing tasks
python examples/14_work_queue_style_processing/producer.py

# 2. Start worker 1 in one terminal
python examples/14_work_queue_style_processing/worker.py --worker-id 1

# 3. Start worker 2 in another terminal
python examples/14_work_queue_style_processing/worker.py --worker-id 2

# 4. Optionally start worker 3 in a third terminal
python examples/14_work_queue_style_processing/worker.py --worker-id 3
```

Press **Ctrl+C** to stop any worker.  Observe how partitions are distributed
across workers and how each task is processed by exactly one worker.

---

## Key Takeaways

* Kafka can serve as a work queue when partition-based parallelism fits your
  workload, but it is not a drop-in replacement for RabbitMQ or SQS.
* The **number of partitions caps the maximum number of concurrent workers**
  within a consumer group.
* Offset commits are **partition-level**, not per-message -- a crash before
  commit may cause tasks after the last committed offset to be reprocessed
  (at-least-once semantics).
* Keying tasks by a meaningful identifier (e.g., `file_id`) ensures all
  operations for the same file land on the same partition, preserving order.
* For true per-message ack, selective retry, priority queues, or unbounded
  consumer scaling, a dedicated work queue system is the better tool.
