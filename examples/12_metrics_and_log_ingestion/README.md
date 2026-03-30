# Example 12: Metrics and Log Ingestion

## Problem

Modern distributed systems generate enormous volumes of metrics and application logs from dozens or hundreds of services. Writing every data point directly to a metrics store or search index creates back-pressure on producers when the storage layer is slow, overloaded, or temporarily unavailable. We need a high-throughput buffer that decouples metric-emitting applications from the slower indexing and aggregation backends.

## Production Analogy

A fleet of microservices emits CPU usage, memory usage, request latency, and error counts every few seconds. Instead of each service writing directly to Elasticsearch or a time-series database, events flow into a Kafka topic. A metrics-indexer consumer group reads messages in batches and bulk-indexes them. If the indexer falls behind or goes down for maintenance, Kafka retains the data and the indexer catches up when it returns -- no metrics are lost and no producer is blocked.

## Architecture

```mermaid
flowchart LR
    A1[App Service A<br/>producer.py] -->|metrics| T[app-metrics<br/>4 partitions]
    A2[App Service B<br/>producer.py] -->|metrics| T
    A3[App Service C<br/>producer.py] -->|metrics| T

    T --> C[consumer.py<br/>Metrics Indexer<br/>group: metrics-indexer]

    C -->|batch of 10| IDX[(Search Index /<br/>Time-Series DB)]
    C -->|throughput logs| MON[Monitoring Dashboard]

    subgraph Kafka Cluster
        T
    end
```

## Event Flow

1. **Producer** creates the `app-metrics` topic with 4 partitions.
2. Producer rapidly generates 30 metric events covering four metric types (`cpu_usage`, `memory_usage`, `request_latency`, `error_count`) from randomly selected services.
3. Each event is keyed by `service_name` so that all metrics for a given service land on the same partition, preserving per-service ordering.
4. **Consumer** joins the `metrics-indexer` consumer group and reads events one at a time, collecting them into an internal batch buffer.
5. When the batch reaches 10 messages, the consumer "indexes" the batch -- printing a summary with per-metric-type counts and average values -- then clears the buffer and continues.
6. On shutdown, any partial batch (fewer than 10 messages) is flushed and indexed.
7. The consumer logs throughput (messages per second) after finishing.

## Partitioning Strategy

**Key-based on service_name.** Using the service name as the message key ensures that all metrics from a single service are routed to the same partition. This preserves per-service ordering and allows downstream consumers to reason about a service's metric timeline without cross-partition coordination.

## Delivery Semantics

**At-least-once.** The consumer commits offsets after each individual message is appended to the batch. If the consumer crashes mid-batch, uncommitted messages will be redelivered. The indexing backend should handle duplicate inserts gracefully (e.g., upsert on event_id or idempotent bulk writes).

## Failure Modes

| Failure | What Happens | Mitigation |
|---------|-------------|------------|
| Indexer is slow or overloaded | Kafka buffers messages; consumer lag grows | Monitor consumer lag; scale indexer instances in the consumer group |
| Indexer crashes mid-batch | Uncommitted messages are redelivered on restart | At-least-once delivery; idempotent writes at the storage layer |
| Producer burst exceeds Kafka throughput | Producer blocks or drops metrics | Increase partitions; tune producer batch.size and linger.ms |
| Kafka broker goes down | Replication protects against single-broker failure | Use replication factor >= 3 in production |
| Retention expires before indexer catches up | Oldest metrics are lost | Set retention to cover worst-case indexer downtime; alert on lag |
| One service floods the topic | Other services' metrics are delayed | Rate-limit per producer or use separate topics for high-volume services |

## Tradeoffs

| Choice | Benefit | Cost |
|--------|---------|------|
| Kafka as buffer vs direct writes | Producers are never blocked by slow indexers | Additional infrastructure (Kafka cluster) to operate |
| Batch indexing (10 messages) | Amortises indexing overhead; higher throughput | Adds latency -- up to 10 messages of delay before indexing |
| Service name as partition key | Per-service ordering; efficient batch processing | Hot partitions if one service emits far more metrics |
| 4 partitions | Parallelism for up to 4 indexer instances | Rebalancing overhead if indexers join/leave frequently |
| Single topic for all metric types | Simple topology; easy to manage | Mixed metric types in one topic; filtering needed downstream |
| At-least-once delivery | No metrics lost | Duplicates possible; storage layer must handle them |

## Interview Explanation

> "We use Kafka as a high-throughput buffer between metric-emitting applications and our indexing backend. Each service produces metric events -- CPU, memory, latency, error counts -- keyed by service name so per-service ordering is preserved. A consumer group called 'metrics-indexer' reads these events in batches and bulk-indexes them into our time-series store. The key insight is decoupling: if the indexer is slow or down for maintenance, Kafka retains the data and the indexer catches up when it returns. No producer is ever blocked by a slow consumer. We monitor consumer lag to detect when the indexer falls behind, and we can scale the consumer group horizontally up to the number of partitions."

## Extension Ideas

- **Multiple consumer groups** -- one for real-time alerting (processes every message immediately) and one for batch aggregation (indexes in large batches).
- **Retention as replay window** -- replay metrics through a new aggregation pipeline when business requirements change.
- **Tiered consumers** -- a fast consumer for the last 15 minutes (dashboards) and a slow consumer for historical backfill (data warehouse).
- **Schema Registry** -- enforce a metric event schema with Avro or Protobuf to prevent malformed data from entering the pipeline.
- **Compaction for latest state** -- a compacted topic keyed by `service_name:metric_name` for "current value" dashboards.
- **Back-pressure signaling** -- if consumer lag exceeds a threshold, notify producers to reduce emission frequency.

## What This Teaches You About Kafka

- Kafka excels as a buffer between high-throughput producers and slower consumers -- this is one of its most common production use cases.
- Retention is not just for fault tolerance; it is a replay window that lets you reprocess metrics through new pipelines.
- Batch consumption amortises the cost of expensive downstream operations (network calls, bulk indexing, database writes).
- Consumer lag is the primary operational metric for ingestion pipelines -- it tells you whether your consumers are keeping up.
- Partitioning by service name enables parallel indexing while preserving per-service ordering.

## What This Teaches You About System Design Interviews

- When designing a metrics or logging pipeline, always discuss the buffer layer -- interviewers want to hear why you do not write directly to the storage backend.
- Explain the decoupling benefit: producers and consumers operate at different speeds without blocking each other.
- Mention batch vs real-time trade-offs -- batching increases throughput but adds latency.
- Discuss retention as a feature, not just a configuration -- it enables replay, backfill, and disaster recovery.
- Know when Kafka is overkill: if you have a single service writing a few metrics per second, a direct write to InfluxDB or Prometheus is simpler and sufficient.
