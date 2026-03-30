# Example 10 -- Inventory Stock Updates Keyed by Product ID

## Problem

A warehouse management system tracks inventory levels for thousands of
products.  Stock changes arrive from multiple sources -- goods received at the
dock, items reserved by customer orders, shipments leaving the building.  If
events for the **same product** are processed out of order, the computed stock
level will be wrong: you might oversell an item or show phantom inventory.

Kafka guarantees ordering **within a partition**.  By keying every inventory
event by `product_id`, all mutations for a single product land on the same
partition and are consumed in the exact sequence they were produced.

## Production Analogy

Imagine a ledger book for each product sitting on a specific desk.  No matter
which warehouse clerk writes an entry -- receiving, picking, or shipping --
they always walk to the correct desk for that product.  Because each desk has
exactly one ledger processed top-to-bottom, the running total is always
correct.  If two clerks accidentally wrote to *different* ledgers for the same
product, the totals would diverge.

## Architecture Diagram

```mermaid
flowchart LR
    WH1["Warehouse<br/>Receiving"] -->|key=product_id| K["inventory-updates topic<br/>(4 partitions)"]
    WH2["Order<br/>Service"] -->|key=product_id| K
    WH3["Shipping<br/>Service"] -->|key=product_id| K

    subgraph Partitions
        P0["Partition 0<br/>product-002, product-003"]
        P1["Partition 1<br/>product-005"]
        P2["Partition 2<br/>product-001"]
        P3["Partition 3<br/>product-004"]
    end

    K --> P0
    K --> P1
    K --> P2
    K --> P3

    P0 --> INV["Inventory Service<br/>(consumer group)"]
    P1 --> INV
    P2 --> INV
    P3 --> INV
```

> The exact partition mapping depends on the murmur2 hash of the key.  The
> critical invariant is that **every event for `product-001` always lands on
> the same partition**, so the consumer applies stock changes in the correct
> sequence.

## What This Example Demonstrates

| Concept | Detail |
|---|---|
| **Per-product ordering via key** | All stock mutations for one product are produced with `key=product_id`, guaranteeing they arrive on the same partition in order. |
| **Race conditions with wrong key** | If events were keyed by `warehouse_id` instead, two stock changes for the same product could land on different partitions and be applied out of order, producing an incorrect balance. |
| **Stock consistency** | The consumer maintains an in-memory running total per product, applying each delta in sequence.  Correct ordering means the total is always accurate. |
| **Compaction potential** | With `cleanup.policy=compact`, Kafka can retain only the latest event per key, giving consumers a snapshot of the most recent stock level on replay. |

## How to Run

```bash
# 1. Start the producer (creates topic, publishes 20 inventory events)
python examples/10_inventory_updates_by_key/producer.py

# 2. Start the consumer
python examples/10_inventory_updates_by_key/consumer.py
```

## Failure Modes and Edge Cases

1. **Wrong key breaks ordering** -- Keying by `warehouse_id` or using no key
   means two concurrent stock changes for the same product may be consumed out
   of order.  A reserve of -5 applied before a receive of +100 would drive the
   balance negative, triggering a false stock-out.

2. **Hot products cause hot partitions** -- A viral product with thousands of
   reservations per second funnels all its events to one partition.  That
   partition's broker and consumer bear the full load.  Mitigation: accept the
   skew (ordering is non-negotiable) or split the product into sub-SKUs with
   separate keys if the domain allows it.

3. **Partition count change** -- Changing from 4 to 6 partitions alters the
   hash mapping.  New events for `product-001` may go to a different partition
   than historical events.  The consumer could miss ordering context.  Avoid
   partition count changes on keyed topics.

4. **Consumer crash before commit** -- The consumer processes a stock_received
   event (+100) but crashes before committing.  On restart it re-processes the
   event, double-counting the receipt.  Solve with idempotent writes
   (deduplicate by `event_id`) or exactly-once semantics.

## Tradeoffs

| Approach | Pros | Cons |
|---|---|---|
| Key by `product_id` | Perfect per-product ordering; correct stock totals | Hot partition if one product dominates traffic |
| Key by `warehouse_id` | Even distribution if warehouses are balanced | Two events for the same product on different partitions; broken ordering |
| No key (round-robin) | Maximum throughput and even partition load | Zero ordering guarantees; stock levels will be wrong |
| Single partition | Total global ordering across all products | No parallelism; throughput bottleneck |

## Interview Explanation

> "We key inventory events by `product_id` so that every stock mutation for a
> given product -- receiving, reserving, shipping -- lands on the same Kafka
> partition.  Kafka preserves order within a partition, so the consumer applies
> deltas in the exact sequence they occurred, keeping the running stock total
> correct.  If we used the wrong key -- say `warehouse_id` -- two updates for
> the same product could end up on different partitions, be consumed out of
> order, and produce an incorrect balance.  The tradeoff is that a very popular
> product concentrates traffic on one partition, but that is acceptable because
> correctness outweighs perfect load balance."

## Extension Ideas

- Enable `cleanup.policy=compact` on the topic and observe that only the
  latest event per product survives compaction, giving new consumers a
  snapshot.
- Introduce a second consumer group that materialises stock levels into a
  database, demonstrating independent consumption.
- Simulate a hot product by sending 500 rapid events for `product-001` and
  measure partition lag imbalance.
- Add idempotency by deduplicating on `event_id` in the consumer to handle
  at-least-once redelivery safely.
