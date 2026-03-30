# Example 02 -- Partitioning and Ordering

## Problem

An e-commerce platform processes order lifecycle events (created, updated,
shipped).  Events for a **single order** must be processed in the exact
sequence they were produced -- otherwise you might ship an order before
recording payment, or apply an update to an order that doesn't exist yet.

Kafka guarantees ordering **within a partition**, but not across partitions.
How do you make sure all events for the same order land on the same partition?

## Production Analogy

Think of a post office with four sorting bins (partitions).  Each package is
labelled with a customer address (the message key).  A deterministic rule
says "addresses A-F go to bin 1, G-M to bin 2, ..." so that every package
for the same address always ends up in the same bin.  A single worker
processes each bin in FIFO order, which guarantees that packages for one
address are always handled in sequence.

## Architecture Diagram

```mermaid
flowchart LR
    P[Producer] -->|key=order-001| T["order-events topic"]
    P -->|key=order-002| T
    P -->|key=order-003| T
    P -->|key=order-004| T
    P -->|key=order-005| T

    subgraph Partitions
        P0["Partition 0<br/>order-002: created, updated, payment_confirmed, shipped"]
        P1["Partition 1<br/>order-005: created, updated, payment_confirmed, shipped"]
        P2["Partition 2<br/>order-001: created, updated, payment_confirmed, shipped<br/>order-004: created, updated, payment_confirmed, shipped"]
        P3["Partition 3<br/>order-003: created, updated, payment_confirmed, shipped"]
    end

    T --> P0
    T --> P1
    T --> P2
    T --> P3
```

> The exact partition assignment depends on the murmur2 hash of the key.  The
> important thing is that **all events with the same key always go to the same
> partition**, so they are consumed in order.

## What This Example Demonstrates

| Concept | Detail |
|---|---|
| **Ordering within a partition** | Events for `order-001` are always consumed in the order produced (created -> updated -> payment_confirmed -> shipped). |
| **No global ordering** | Events across different orders may interleave freely. |
| **Key selection strategy** | We key by `order_id` because ordering matters per order, not globally. |
| **Deterministic partitioning** | Same key always hashes to the same partition (assuming partition count is unchanged). |

## How to Run

```bash
# 1. Start the producer (creates topic, publishes ~20 events)
python examples/02_partitioning_and_ordering/producer.py

# 2. Start the consumer
python examples/02_partitioning_and_ordering/consumer.py
```

## Failure Modes and Edge Cases

1. **Hot partitions** -- If one order_id receives vastly more traffic than
   others, its partition becomes a bottleneck.  In practice, hot keys are
   rare when keys are well-distributed (e.g., UUIDs).  If you key by
   `customer_id` and one customer places 90% of all orders, you have a hot
   partition.

2. **Partition count change** -- Adding partitions changes the key-to-partition
   mapping.  Events for the same key may now land on a different partition.
   Existing events are not re-routed, so you get a split in ordering history.
   Avoid changing partition counts on topics where key-based ordering matters.

3. **Producer retries with `enable.idempotence=false`** -- A retry after a
   transient broker error could produce a duplicate or even re-order messages
   within the same partition.  Use `enable.idempotence=true` (the default in
   modern clients) to prevent this.

4. **Consumer processing failure** -- If the consumer crashes after processing
   but before committing, it will re-process the message on restart.  This is
   an at-least-once concern, not an ordering concern, but it matters.

## Tradeoffs

| Approach | Pros | Cons |
|---|---|---|
| Key by `order_id` | Perfect per-order ordering; good key distribution | No ordering across orders |
| Key by `customer_id` | All events for a customer are ordered | Hot partitions if one customer is very active |
| No key (round-robin) | Maximum throughput and even distribution | Zero ordering guarantees |
| Single partition | Total global ordering | No parallelism; throughput ceiling |

## Interview Explanation

> "Kafka guarantees message ordering only within a single partition, not
> across the whole topic.  To ensure all events for the same entity are
> ordered, you set the message key to the entity identifier -- for example,
> the order ID.  Kafka hashes the key to choose a partition, so the same key
> always goes to the same partition.  The consumer for that partition then
> sees events in exactly the order they were produced.  The tradeoff is that
> you lose global ordering across different keys, and you risk hot partitions
> if one key has disproportionate traffic."

## Extension Ideas

- Add a sixth order that generates hundreds of events to simulate a hot
  partition, then observe the partition lag imbalance.
- Experiment with a custom partitioner that routes VIP customers to a
  dedicated partition.
- Change the partition count from 4 to 6 and observe how key-to-partition
  mapping shifts for new events.
- Add `enable.idempotence=true` and compare delivery reports with and without
  it.
- Implement a consumer that reconstructs the full order state machine
  (created -> updated -> shipped) and rejects out-of-order transitions.
