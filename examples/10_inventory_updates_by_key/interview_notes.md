# Interview Notes -- Inventory Updates by Key

## Core Concept

Key selection is an **architectural decision**, not a configuration detail.
The message key determines which partition an event lands on, and partition
assignment determines ordering guarantees.  Choosing the wrong key can silently
corrupt your data -- stock levels, account balances, anything that depends on
ordered mutations.

## Key Questions and Answers

### "Why is key selection an architectural decision?"

The key defines your **unit of ordering**.  For inventory, that unit is the
individual product.  Every downstream guarantee -- correct stock totals,
idempotent deduplication windows, compaction semantics -- flows from this
choice.  Changing the key later requires a data migration (new topic, backfill,
cutover), so it is effectively a schema-level decision made at design time.

### "What happens if you pick the wrong key?"

If you key by `warehouse_id` instead of `product_id`, two stock changes for
the same product from different warehouses land on different partitions.  The
consumer may process a `-5 reserve` before a `+100 receive`, computing a
negative balance and triggering a false stock-out.  The ordering violation is
silent -- no error, no exception, just wrong numbers.

Example of broken ordering:

```
Partition 0 (warehouse-east):  product-001 stock_reserved  -5   (consumed first)
Partition 1 (warehouse-west):  product-001 stock_received +100  (consumed second)

Consumer computes: 0 - 5 = -5  (WRONG! triggers false stock-out)
Then:              -5 + 100 = 95  (recovers, but damage is done)

Correct order:     0 + 100 = 100, then 100 - 5 = 95
```

### "How do hot products cause hot partitions?"

All events for a product hash to the same partition.  If `product-001` is a
viral item with 10x the reservation rate of other products, its partition
receives 10x the traffic.  The broker hosting that partition and the consumer
assigned to it become bottlenecks.

Mitigations:

- **Accept the skew** -- ordering is non-negotiable for correctness, and the
  hot period is usually temporary (flash sale, product launch).
- **Sub-SKU sharding** -- if the product has independent variants (size,
  colour), key by `product_id + variant_id` to spread load while preserving
  per-variant ordering.
- **Dedicated topic** -- route known high-traffic products to a separate topic
  with more partitions and its own consumer group.
- **Vertical scaling** -- increase resources for the consumer handling the hot
  partition; it is a single-threaded bottleneck by design.

### "How does log compaction help with inventory?"

With `cleanup.policy=compact`, Kafka retains only the **latest message per
key**.  For inventory events keyed by `product_id`, compaction preserves the
most recent stock snapshot.  A new consumer joining the group can read the
compacted log to get current stock levels without replaying the full history.

Caveats:

- Compaction is **eventual** -- the active segment is never compacted, so
  recent duplicates may exist.
- Your event schema must be designed so the latest message is self-contained
  (i.e., includes the absolute stock level, not just a delta) if you rely on
  compaction for state recovery.
- Alternatively, use compaction with a separate "snapshot" event type that
  carries the full state.

### "How do you scale with more products?"

More products naturally distribute across partitions because the key space
grows.  With thousands of products and 4 partitions, each partition handles
roughly 25% of the products.  If you need more consumer parallelism, increase
the partition count **before** the topic receives data (or create a new topic
and migrate).

Scaling checklist:

| Products | Partitions | Notes |
|---|---|---|
| 5 | 4 | Demo scale; some partitions handle 2 products |
| 1,000 | 12 | Good distribution; 3 consumer instances |
| 100,000 | 32-64 | High throughput; watch for hot keys |
| 1,000,000+ | 64-128 | Consider tiered storage for retention |

## Quick Mental Model

```
key = product_id
  => same partition for all events of that product
  => consumer sees: received(+100), reserved(-5), reserved(-3), shipped(-5)
  => stock = 100 - 5 - 3 - 5 = 87  (always correct)

key = warehouse_id  (WRONG)
  => product events scattered across partitions
  => consumer may see: reserved(-5) before received(+100)
  => stock = -5  (incorrect, triggers false stock-out)
```

## Common Follow-ups

- **"How do you handle stock across multiple warehouses?"** -- Each warehouse
  emits events keyed by `product_id`, not `warehouse_id`.  The consumer
  aggregates across warehouses.  If you need per-warehouse visibility, include
  `warehouse_id` in the payload (not the key) and maintain a nested state
  `{product_id: {warehouse_id: qty}}`.

- **"What about exactly-once stock updates?"** -- Use Kafka transactions
  (`enable.idempotence=true` + transactional producer) combined with consumer
  idempotency (deduplicate by `event_id`).  This prevents double-counting on
  producer retries or consumer reprocessing.

- **"Can you query current stock without consuming?"** -- Not directly from
  Kafka.  Materialise stock levels into a database or cache from the consumer.
  With compaction, a new consumer can rebuild state quickly, but Kafka is not
  a query engine.

- **"What if two services need to reserve stock simultaneously?"** -- This is
  a concurrency problem, not an ordering problem.  Use optimistic locking in
  the downstream database, or funnel all reservations through Kafka (keyed by
  `product_id`) so they are serialised by partition ordering.
