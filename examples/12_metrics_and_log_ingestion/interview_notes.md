# Interview Notes: Metrics and Log Ingestion

## Core Concept

Kafka serves as a **high-throughput buffer** between metric-emitting applications
and slower storage backends (Elasticsearch, InfluxDB, data warehouses). This
decoupling is one of Kafka's most common and compelling production use cases.
Producers fire-and-forget at full speed, and consumers process at whatever rate
the downstream system can handle -- with Kafka absorbing the difference.

---

## Key Points to Articulate

### 1. Kafka as a Buffer Between Fast Producers and Slow Consumers

"In a metrics pipeline, producers can emit thousands of data points per second
across hundreds of services. The storage backend -- whether that is Elasticsearch,
InfluxDB, or a data warehouse -- often cannot absorb writes at the same rate,
especially during traffic spikes. Kafka sits in between and absorbs bursts.
Producers are never blocked by a slow indexer, and the indexer processes at its
own pace. If the indexer falls behind, consumer lag grows but no data is lost."

**Why this matters:** Without a buffer, a slow or temporarily unavailable storage
backend creates back-pressure that propagates all the way to application services,
causing dropped metrics or degraded application performance.

### 2. When Kafka Is Useful vs Direct Writes

"Kafka is not always the right choice. For a single service emitting a handful
of metrics per second, writing directly to Prometheus or InfluxDB is simpler and
sufficient. Kafka earns its place when you have:

- **Multiple producers** emitting at different rates
- **Multiple consumers** that each need the same data (alerting, dashboards,
  long-term archival)
- **Burst traffic** that exceeds what the storage layer can absorb in real time
- **Replay requirements** -- you need to reprocess historical metrics through a
  new pipeline

If none of these apply, Kafka adds operational complexity without proportional
benefit."

### 3. Retention as a Replay Window

"Kafka retention is not just a cleanup policy -- it is your replay window. If we
deploy a new aggregation pipeline or discover a bug in how we compute p99
latency, we can spin up a new consumer group with `auto.offset.reset=earliest`
and reprocess the last N days of metrics without touching the original
producers. This is impossible with direct-write architectures where data goes
straight to the database."

Key retention considerations:
- **Time-based retention** should cover your worst-case indexer downtime plus
  a margin for replay (e.g., 7 days).
- **Size-based retention** is useful when metric volume varies -- cap per-partition
  storage to prevent runaway disk usage.
- For "current state" use cases (latest CPU usage per service), a **compacted
  topic** keyed by `service:metric` retains only the most recent value.

### 4. Batch vs Real-Time Consumers

"Not all consumers need to process every message individually. Our metrics indexer
collects events into batches of 10 (or 100, or 1000 in production) and performs
a single bulk-index operation. This amortises the overhead of network round-trips
and database commits. The trade-off is latency: a batch of 100 means up to 100
messages of delay before they appear in the index."

| Approach | Throughput | Latency | Use Case |
|----------|-----------|---------|----------|
| Per-message processing | Lower | Lowest | Real-time alerting, anomaly detection |
| Small batches (10-100) | Medium | Low | Dashboard refresh, near-real-time search |
| Large batches (1000+) | Highest | Higher | Data warehouse loads, historical analysis |

"In practice, many systems run two consumer groups on the same topic: one for
real-time alerts (per-message) and one for bulk indexing (large batches). Kafka
makes this trivial because consumer groups are independent."

### 5. Monitoring Ingestion Lag

"Consumer lag -- the difference between the log-end offset and the consumer's
committed offset -- is the single most important metric for an ingestion
pipeline. Rising lag means the consumer is falling behind, which could indicate:

- The indexer is overloaded or degraded
- A rebalance just happened and consumers are catching up
- A downstream dependency is slow (database, network)

We alert on sustained lag above a threshold and autoscale indexer instances in
the consumer group. With 4 partitions, we can run up to 4 parallel indexers.
If we need more parallelism, we increase partition count (but this is a one-way
operation in Kafka)."

---

## Common Interview Questions

**Q: Why not write metrics directly to the time-series database?**
A: Direct writes couple producers to the storage backend. If the database is slow
or down, producers either block (increasing application latency) or drop data.
Kafka decouples them: producers write to Kafka at full speed, and the indexer
processes at whatever rate the database can handle. Kafka also enables multiple
consumers (alerting, archival, dashboards) from a single stream.

**Q: How do you handle a consumer that falls behind?**
A: First, monitor consumer lag. If lag is growing, investigate the root cause
(slow downstream, under-provisioned consumer, expensive processing logic). To
catch up faster: (1) add more consumer instances to the group (up to the number
of partitions), (2) increase batch size to amortise per-message overhead, (3)
temporarily reduce processing (e.g., skip non-critical enrichment). Kafka's
retention ensures data is not lost while the consumer catches up.

**Q: What is the difference between using Kafka vs a message queue like RabbitMQ for metrics?**
A: Kafka retains messages after consumption, enabling replay and multiple
independent consumer groups. RabbitMQ deletes messages once acknowledged. Kafka
also handles much higher throughput due to its append-only log design and
sequential disk I/O. RabbitMQ is better for task queues with complex routing,
but for high-volume metrics ingestion, Kafka is the standard choice.

**Q: How do you size partitions for a metrics topic?**
A: Partition count determines your maximum consumer parallelism. Start with the
number of indexer instances you expect to run, then add headroom for growth.
Four partitions is common for moderate workloads; high-volume production systems
may use 12, 24, or more. Over-partitioning wastes broker resources; under-
partitioning limits throughput. Partitions cannot be reduced after creation.

**Q: How does batching at the consumer affect delivery guarantees?**
A: Batching does not change the delivery guarantee -- it is still at-least-once.
The key question is when you commit offsets: before or after indexing the batch.
Committing after the batch is indexed means a crash mid-batch causes redelivery
of the entire batch (duplicates but no loss). Committing per-message within the
batch is safer but reduces the throughput benefit. The storage layer should
handle duplicates idempotently (e.g., upsert on event_id).

**Q: When would you NOT use Kafka for metrics ingestion?**
A: When the system is simple enough that Kafka adds unnecessary complexity. A
single application writing to Prometheus via its pull model, or a small fleet
using StatsD with direct UDP writes to Graphite, does not need Kafka. Kafka
shines when you have many producers, multiple consumers, bursty traffic, or
replay requirements. Do not introduce Kafka just because it is trendy.

---

## Red Flags in Interviews

- Proposing Kafka for a simple single-service metrics setup (over-engineering).
- Not mentioning consumer lag as the key operational metric for ingestion.
- Ignoring the batch vs real-time trade-off and treating all consumers the same.
- Forgetting that retention is a feature, not just a cost -- it enables replay.
- Saying "Kafka guarantees no data loss" without discussing retention expiry,
  replication, and consumer lag monitoring.
- Not considering what happens when the storage backend is down or slow.
