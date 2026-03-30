# Example 01: Basic Producer and Consumer

## Problem

Send and receive a simple event through Kafka. A producer publishes messages to a topic and a consumer reads them back -- the "hello world" of event streaming.

## Production Analogy

Imagine a user signup service. When a new user registers, the signup service publishes a `user_registered` event to Kafka. Downstream services -- email welcome, analytics, fraud detection -- each run their own consumer group to independently process the event. The producer does not need to know who is listening or how many consumers exist.

## Architecture

```mermaid
flowchart LR
    P[producer.py<br/>UserSignup Service] -->|user_registered event| T[basic-events<br/>3 partitions]
    T --> C[consumer.py<br/>basic-consumer-group]

    subgraph Kafka Cluster
        T
        P0[Partition 0]
        P1[Partition 1]
        P2[Partition 2]
        T --- P0
        T --- P1
        T --- P2
    end

    P0 --> C
    P1 --> C
    P2 --> C
```

## Event Flow

1. **Producer** creates the `basic-events` topic (3 partitions, replication factor 1).
2. Producer constructs 10 `user_registered` events using `BaseEvent` with realistic payloads (username, email, signup source).
3. Each event is serialized to JSON bytes and sent to `basic-events`. No key is specified, so Kafka distributes messages across partitions using **round-robin**.
4. The delivery callback logs the topic, partition, offset, and key for every successfully produced message.
5. **Consumer** subscribes to `basic-events` as part of `basic-consumer-group`.
6. Consumer polls messages, deserializes JSON, prints metadata (topic, partition, offset, key, event_id), and manually commits the offset.

## Partitioning Strategy

**None (round-robin default).** Because no message key is provided, the Kafka producer's default partitioner cycles through available partitions. This gives even load distribution but provides no ordering guarantees across messages.

## Delivery Semantics

**At-least-once.** The consumer commits offsets manually *after* processing each message (`enable.auto.commit=false`). If the consumer crashes after processing but before committing, the message will be redelivered on restart.

## Failure Modes

| Failure | What Happens | Mitigation |
|---------|-------------|------------|
| Consumer crashes before commit | Uncommitted messages are redelivered to the same (or another) consumer in the group | Make handlers idempotent so reprocessing is safe |
| Producer fails to send | Delivery callback reports the error; message is lost unless retried | Use `acks=all` and increase `retries` in production |
| Broker goes down | Single-replica topic loses data | Use `replication.factor >= 3` in production |
| Slow consumer | Consumer lag grows; messages pile up in the topic | Add more consumers to the group (up to partition count) |

## Tradeoffs

| Choice | Benefit | Cost |
|--------|---------|------|
| No message key (round-robin) | Even partition distribution | No ordering guarantee for related events |
| Manual commit after each message | Minimizes data loss window | Lower throughput vs. batched commits |
| Single consumer in group | Simple setup | Cannot parallelize consumption beyond one instance |
| 3 partitions | Room to scale to 3 parallel consumers | Slight overhead for a demo; ordering only within partition |
| At-least-once delivery | No message loss | Possible duplicate processing; consumer must be idempotent |

## Interview Explanation

> "This example shows the most fundamental Kafka pattern: a producer writes events to a topic, and a consumer reads them. The producer serializes each event as JSON and sends it without a key, so Kafka round-robins across partitions. The consumer subscribes by group ID, polls messages in a loop, processes each one, then manually commits the offset. If the consumer crashes before committing, the message is redelivered -- that is at-least-once semantics, which means the consumer handler must be idempotent."

## Extension Ideas

- **Add a message key** (e.g., `user_id`) to guarantee ordering per user across partitions.
- **Run multiple consumers** in the same group to demonstrate partition assignment and rebalancing.
- **Simulate a crash** by killing the consumer mid-batch and observing redelivery.
- **Switch to auto-commit** and compare the behavior when the consumer crashes.
- **Add Avro/Protobuf serialization** using Schema Registry instead of plain JSON.
- **Add headers** with correlation IDs for distributed tracing.

## What This Teaches You About Kafka

- Topics are the unit of organization; partitions are the unit of parallelism.
- Consumer groups enable independent, parallel consumption of the same topic.
- Offset management is the foundation of delivery guarantees -- auto-commit gives at-most-once, manual commit gives at-least-once.
- The delivery callback is the only reliable way to confirm a message reached the broker.
- Round-robin partitioning spreads load but sacrifices per-key ordering.

## What This Teaches You About System Design Interviews

- Start simple: "producer writes, consumer reads" is the baseline pattern every interviewer expects you to know.
- Always state your delivery semantics and explain why (at-least-once here because manual commit after processing).
- Mention idempotency as the natural follow-up to at-least-once delivery.
- Know the scaling story: more partitions and more consumers in the group, up to one consumer per partition.
- Discuss failure modes unprompted -- it signals production experience.
