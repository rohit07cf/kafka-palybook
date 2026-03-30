# Interview Notes: Batching and Backpressure

## Core Concept

**Consumer lag** is the difference between the log-end offset (the latest
message written to a partition) and the committed offset (the last message a
consumer group has confirmed processing). It is the single most important
operational metric in any Kafka deployment. When a producer writes faster than
consumers can read, lag grows -- this is Kafka's form of **backpressure**.

---

## Key Points to Articulate

### 1. Lag as the #1 Operational Concern

"Consumer lag is the first metric I set up monitoring for in any Kafka
deployment. It tells you whether your consumers are keeping pace with
producers. A stable lag of zero means everything is healthy. A growing lag
means the system is under pressure and intervention is needed. I treat lag
alerts the same way I treat error-rate alerts -- they require immediate
investigation."

Why it matters:
- **Freshness** -- growing lag means downstream systems are seeing stale data.
- **Data loss risk** -- if lag exceeds the topic's retention period, messages
  are deleted before the consumer reads them. This is silent data loss.
- **Cascading failures** -- a lagging consumer may trigger timeouts, duplicate
  processing, or back-up in upstream systems.

### 2. Detecting Lag

"There are several ways to monitor lag, from in-application checks to
external tooling:"

| Method | How | Best for |
|--------|-----|----------|
| `kafka-consumer-groups.sh --describe` | CLI tool showing per-partition lag | Quick manual checks |
| AdminClient API / `committed()` + `get_watermark_offsets()` | Programmatic query from any Kafka client | Custom monitoring tools |
| Burrow (LinkedIn) | Dedicated consumer lag monitoring daemon | Production alerting with trend analysis |
| Prometheus + JMX exporter | Scrape broker and consumer JMX metrics | Integration with existing monitoring stack |
| Cloud-native (Confluent Cloud, AWS MSK) | Built-in lag dashboards | Managed Kafka deployments |

### 3. Resolving Lag

"When lag is growing, I work through a checklist from least to most invasive:"

1. **Is the consumer healthy?** Check for errors, restarts, or rebalancing
   storms. A consumer that keeps crashing and restarting will never catch up.

2. **Can the handler be faster?** Profile the message processing code. Common
   wins: batch database writes instead of one-at-a-time, use async I/O for
   network calls, reduce unnecessary serialisation/deserialisation.

3. **Increase consumer parallelism.** Add more partitions to the topic and
   more consumer instances to the group. Each partition can only be consumed by
   one consumer in a group, so the number of partitions is the upper bound on
   parallelism.

4. **Batch consumption.** Instead of processing one message at a time, consume
   a batch and process them together (e.g., bulk INSERT instead of individual
   INSERTs). This amortises I/O overhead.

5. **Tune consumer configuration.** Increase `max.poll.records` to fetch more
   records per poll. Increase `fetch.min.bytes` and `fetch.max.wait.ms` to
   let the broker batch responses.

6. **Producer-side batching.** Configure `linger.ms` and `batch.size` on the
   producer to send fewer, larger requests. This reduces broker load and
   improves overall cluster throughput.

7. **Rate-limit the producer (backpressure).** If none of the above is
   sufficient, slow the producer down. This is a last resort -- it means the
   system's sustainable throughput has been reached.

### 4. What Happens When Lag Grows Unbounded

"If consumers fall behind and never catch up, three bad things happen:

1. **Stale data** -- downstream systems make decisions on increasingly old
   information. For real-time use cases (fraud detection, alerting), this
   defeats the purpose of streaming.

2. **Retention-driven data loss** -- Kafka retains messages for a configured
   period (default 7 days). If the consumer's lag exceeds that window,
   messages are deleted before being read. The consumer jumps forward to the
   earliest available offset, silently skipping events. There is no error,
   no exception -- the data is simply gone.

3. **Resource pressure** -- large lag means the broker must serve data from
   older log segments, potentially from disk rather than the page cache. This
   degrades performance for all consumers on the cluster."

### 5. Retention + Lag = Data Loss Risk

"This is a critical relationship that catches teams off guard. If your
retention is 7 days and your consumer falls 8 days behind, you lose data.
The fix is:

- **Monitor lag relative to retention**, not just in absolute terms. An alert
  at 50% of retention gives you time to react.
- **Increase retention** if your consumers legitimately need more buffer.
- **Archive to object storage** (S3, GCS) via Kafka Connect or a dedicated
  consumer if you need indefinite retention without paying for broker storage.
- **Use tiered storage** (Kafka 3.6+) to keep old data on cheap storage while
  keeping recent data on fast storage."

### 6. Alerting Thresholds

"I typically set up three tiers of lag alerts:

| Tier | Condition | Action |
|------|-----------|--------|
| **Info** | Lag > 1000 for 5 minutes | Log and dashboard. May be a temporary spike. |
| **Warning** | Lag > 10,000 for 15 minutes | Page the on-call. Investigate consumer health and scaling. |
| **Critical** | Lag > 50% of retention capacity | Wake people up. Data loss is imminent. |

The exact thresholds depend on the topic's throughput and SLA. A topic doing
10 msgs/sec has different thresholds than one doing 100K msgs/sec."

---

## Common Interview Questions

**Q: What is consumer lag and why does it matter?**
A: Consumer lag is the difference between the log-end offset and the committed
offset for a consumer group, per partition. It tells you how far behind the
consumer is. It matters because growing lag means stale data for downstream
systems, and if lag exceeds retention, it means silent data loss.

**Q: How would you handle a consumer that cannot keep up with the producer?**
A: First, check if the consumer is healthy (no crash loops, no rebalancing
storms). Then look at the processing code for optimisation opportunities
(batch writes, async I/O). If the code is already optimised, scale horizontally
by adding partitions and consumer instances. The partition count is the ceiling
for consumer parallelism within a group.

**Q: What is the relationship between consumer lag and data retention?**
A: Retention defines how long Kafka keeps messages. If a consumer's lag (in
time) exceeds the retention period, messages are deleted before the consumer
reads them. This causes silent data loss -- the consumer simply skips ahead
with no error. Monitoring should alert when lag approaches a significant
fraction of the retention window.

**Q: How does batching help with throughput?**
A: Batching amortises overhead. On the producer side, `linger.ms` and
`batch.size` let the client group multiple messages into fewer network
requests. On the consumer side, processing records in bulk (e.g., a single
batch INSERT instead of 100 individual INSERTs) reduces round-trips to
downstream systems. Both dramatically improve throughput at the cost of
slightly higher per-message latency.

**Q: What is backpressure in the context of Kafka?**
A: Backpressure is the condition where a downstream component (consumer)
cannot process data as fast as the upstream component (producer) sends it.
In Kafka, this manifests as growing consumer lag. Unlike systems with explicit
backpressure protocols (e.g., TCP flow control, reactive streams), Kafka's
backpressure is implicit -- the topic buffers messages, and lag is the signal.
The fix is either to speed up the consumer or slow down the producer.

**Q: How do you monitor lag in production?**
A: Multiple layers: (1) In-application metrics emitted by the consumer itself,
(2) External monitoring tools like Burrow that query committed offsets vs
log-end offsets via the Kafka protocol, (3) JMX metrics exported to Prometheus
and visualised in Grafana, (4) Cloud-native dashboards if using managed Kafka.
I set up alerting at multiple thresholds -- informational, warning, and
critical -- with the critical threshold tied to a percentage of the retention
window.

---

## Red Flags in Interviews

- Not knowing what consumer lag is or how to measure it.
- Suggesting "just increase retention" without addressing the root cause of
  lag growth.
- Not understanding that partition count limits consumer parallelism.
- Overlooking the retention + lag = data loss relationship.
- Treating backpressure as a Kafka-specific concept rather than a general
  distributed systems concern.
- Not mentioning monitoring and alerting when discussing operational concerns.
- Suggesting auto-commit as a fix for lag (it hides the problem, does not
  solve it).
