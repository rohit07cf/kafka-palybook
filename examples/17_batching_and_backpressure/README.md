# Example 17 -- Batching and Backpressure

## Goal

Demonstrate what happens when a Kafka producer outpaces its consumers, how
**consumer lag** emerges as the primary operational metric, and how to address
it through **batching**, **scaling**, and **backpressure** techniques.

This example covers:

* **Consumer lag** -- what it is, why it matters, and how to measure it.
* **Fast production vs slow consumption** -- observing lag growth in real time.
* **Batching for throughput** -- producing efficiently in large bursts.
* **Backpressure signals** -- detecting when consumers cannot keep up.
* **Mitigation strategies** -- more partitions, more consumers, faster processing.

---

## Architecture

```mermaid
flowchart LR
    FP[fast_producer.py\n100 events\nas fast as possible] -->|high throughput| T[[high-throughput-events\n4 partitions]]

    T -->|lag builds| SC[slow_consumer.py\ngroup: slow-workers\nsleep 0.5s per msg]

    LM[lag_monitor.py] -.->|reads offsets| T

    style T fill:#f5f5f5,stroke:#333
    style LM stroke-dasharray: 5 5
```

### Lag visualisation

```mermaid
graph LR
    subgraph "Partition 0 timeline"
        direction LR
        O0["0"] --> O1["1"] --> O2["2"] --> O3["3"] --> O4["4"] --> O5["..."] --> O24["24"]
    end

    CO["committed\noffset"]
    CO -.-> O2

    LEO["log-end\noffset"]
    LEO -.-> O24

    LAG["LAG = 22"]
    LAG -.-> O2
    LAG -.-> O24
```

**Lag = log-end offset - committed offset.** When the producer writes faster
than the consumer reads, lag grows. When lag grows faster than the consumer can
recover, the system is under **backpressure**.

---

## Consumer Lag: The #1 Operational Metric

Consumer lag tells you how far behind a consumer group is from the latest
data in a topic. It is measured **per partition** and is the single most
important metric for Kafka operations.

| Signal | Meaning |
|--------|---------|
| Lag = 0 | Consumer is fully caught up |
| Lag is stable and small | Consumer keeps pace with the producer |
| Lag is growing | Consumer is falling behind -- intervention needed |
| Lag exceeds retention | **Data loss risk** -- messages may be deleted before consumption |

### How to detect lag

1. **In-consumer tracking** -- compare the consumed offset against the
   high-water mark (as `slow_consumer.py` demonstrates).
2. **External monitoring** -- query committed offsets vs log-end offsets using
   the AdminClient API (as `lag_monitor.py` demonstrates).
3. **Kafka tooling** -- `kafka-consumer-groups.sh --describe --group <group>`.
4. **Metrics exporters** -- Burrow, Prometheus JMX exporter, or cloud-native
   monitoring (Confluent Cloud, AWS MSK metrics).

### How to fix growing lag

| Strategy | How | Trade-off |
|----------|-----|-----------|
| **Add partitions + consumers** | Increase parallelism so more consumers share the load | Requires key-based ordering review; rebalancing disruption |
| **Faster processing** | Optimise the handler (batch DB writes, reduce I/O) | Code complexity |
| **Batching** | Consume in batches and process as a group (bulk inserts) | Increased latency per individual message |
| **Increase `max.poll.records`** | Let the consumer fetch more records per poll | Higher memory usage |
| **Backpressure / rate limiting on producer** | Slow the producer when lag exceeds a threshold | Requires feedback loop; may not be possible with external sources |

---

## Files

| File | Purpose |
|------|---------|
| `fast_producer.py` | Creates `high-throughput-events` (4 partitions) and produces 100 events as fast as possible |
| `slow_consumer.py` | Consumes with group `slow-workers`, sleeps 0.5s per message, tracks and warns about growing lag |
| `lag_monitor.py` | Monitoring tool that prints per-partition lag by comparing committed offsets to log-end offsets |
| `interview_notes.md` | Key talking points for interviews |

---

## Running

```bash
# 1. Produce 100 events at full speed
python examples/17_batching_and_backpressure/fast_producer.py

# 2. Start the slow consumer (in another terminal) -- watch lag warnings
python examples/17_batching_and_backpressure/slow_consumer.py

# 3. While the consumer is running, check lag from a third terminal
python examples/17_batching_and_backpressure/lag_monitor.py
```

Press **Ctrl+C** to stop the consumer or lag monitor.

---

## Key Takeaways

* **Consumer lag is the #1 operational metric** for any Kafka deployment.
  Monitor it, alert on it, and have a runbook for when it spikes.
* A fast producer paired with a slow consumer will cause lag to grow
  unboundedly -- this is the definition of backpressure in Kafka.
* The primary fix is **horizontal scaling**: more partitions and more consumer
  instances in the same group.
* **Batching** on both the producer side (linger.ms, batch.size) and consumer
  side (processing records in bulk) dramatically improves throughput.
* If lag exceeds the topic's retention period, **messages are deleted before
  the consumer reads them** -- this is silent data loss.
