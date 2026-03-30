# Interview Notes: Clickstream Aggregation

## 60-Second Explanation

> "This example demonstrates real-time clickstream aggregation using Kafka. A producer simulates high-throughput page view events keyed by page URL. The consumer implements **tumbling windows** -- fixed, non-overlapping 10-second intervals. For each event, it floors the timestamp to the nearest 10-second boundary and increments an in-memory counter keyed by `(page_url, window_start)`. When a window closes, the consumer prints aggregated counts per page. This is the foundational pattern behind real-time analytics dashboards. In production, you would use a stream processing framework like Kafka Streams or Flink for fault-tolerant state and watermark-based late event handling."

## 3-Minute Deep Dive

1. **Streaming analytics mindset.** Batch analytics runs periodically over accumulated data. Streaming analytics processes each event as it arrives, maintaining running aggregates. The tradeoff is immediacy vs. simplicity: streaming gives sub-second results but requires managing state, windows, and late arrivals. This example sits in the middle -- it uses wall-clock windows in a plain Kafka consumer rather than a full stream processing framework.

2. **Tumbling vs. sliding windows.** A **tumbling window** divides time into fixed, non-overlapping intervals (e.g., `[00:00-00:10)`, `[00:10-00:20)`). Each event belongs to exactly one window. A **sliding window** (e.g., 10-second window, 5-second slide) overlaps -- an event at `00:07` appears in both `[00:00-00:10)` and `[00:05-00:15)`. Tumbling windows are simpler and cheaper (one counter per event). Sliding windows smooth out transitions and catch trends that straddle boundaries. A third option is **session windows**, which group events by activity gaps -- useful for user session tracking.

3. **Key selection for aggregation.** We key messages by `page_url` so all views for the same page land on the same partition. This means a single consumer can aggregate counts for that page without cross-partition coordination. The alternative -- random partitioning -- would require a second merge step to combine partial counts from different partitions. Key selection is the most critical design decision in stream aggregation.

4. **Exactly-once for counts.** At-least-once delivery means a crash-and-restart can replay messages, inflating counts. For exact counts you need **exactly-once semantics (EOS)**: enable `transactional.id` on the producer, use `read_committed` isolation on the consumer, and wrap offset commits + output writes in a Kafka transaction. Alternatively, deduplicate by storing processed `event_id` values in the aggregation state.

5. **Kafka vs. dedicated stream processing.** This example uses a plain Kafka consumer with manual windowing logic. It works for simple cases but lacks: (a) fault-tolerant state (in-memory state dies with the process), (b) watermarks for late events, (c) exactly-once guarantees, (d) built-in windowing operators. **Kafka Streams** adds all of this with a library-only deployment model (no separate cluster). **Apache Flink** and **Spark Structured Streaming** add even richer windowing, joins, and complex event processing but require a separate cluster.

6. **Late events.** An event with timestamp `00:08` arriving at `00:22` belongs to the `[00:00-00:10)` window, which has already been closed and evicted. Options: (a) drop it (simplest, some data loss), (b) keep windows open for a grace period (allowed lateness), (c) emit updated/corrected aggregates when late data arrives (retraction model). Flink supports all three. Kafka Streams supports allowed lateness via `grace()` on window definitions.

## Common Follow-Up Questions

### "Why not just use a database for real-time counts?"

A database can do `SELECT page_url, COUNT(*) GROUP BY page_url`, but it requires inserting every event first. At millions of events per second, the insert throughput becomes the bottleneck. Kafka decouples ingestion from aggregation: the topic absorbs writes at high throughput (sequential appends), and the consumer maintains lightweight in-memory counters. You get sub-second analytics without database write amplification. In production, the aggregated results (not raw events) are written to a database or cache for dashboards.

### "How do you handle a hot partition?"

If `/home` gets 90% of traffic, its partition becomes a bottleneck. Strategies: (a) add a random suffix to the key (`/home#0`, `/home#1`, ...) to spread load, then merge partial counts downstream; (b) use a separate "pre-aggregation" layer that batches counts before writing to Kafka; (c) increase partition count so the hash function distributes keys more evenly (though this does not help if one key dominates).

### "What happens to in-memory state when the consumer crashes?"

It is lost entirely. On restart, the consumer resumes from the last committed offset and rebuilds state from replayed messages. This works if retention covers the window duration, but during replay the consumer is behind real-time. Production solutions: (a) Kafka Streams persistent state stores (backed by RocksDB + changelog topics), (b) external state in Redis or a database, (c) periodic checkpointing of window state to a durable store.

### "How would you choose window size?"

Window size depends on the use case. Smaller windows (1-5s) give faster visibility but produce noisier data and more output. Larger windows (minutes) smooth out noise but delay insights. For alerting on traffic spikes, small windows. For dashboard charts, 1-minute or 5-minute windows are typical. Some systems use multi-resolution windows: 10-second windows for real-time alerts, 1-minute rollups for dashboards, 1-hour rollups for reports.

### "Tumbling windows vs. session windows?"

Tumbling windows are time-based and independent of user activity. Session windows group events by user activity with a configurable inactivity gap (e.g., 30 minutes). If a user browses for 20 minutes, all their events belong to one session window. Session windows are ideal for user engagement metrics (session duration, pages per session). Tumbling windows are ideal for throughput metrics (views per second, requests per minute).

### "How does this compare to Kafka Streams windowed aggregation?"

Kafka Streams provides `TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(10))` or `.ofSizeAndGrace(...)` which handles window assignment, state management (RocksDB-backed), changelog topics for fault tolerance, and exactly-once processing. The code shrinks from ~50 lines of manual state management to a few lines of DSL. The tradeoff is the Kafka Streams dependency and the learning curve of its state store model.

## What the Interviewer Is Testing

1. **Stream processing concepts:** Do you know the difference between tumbling, sliding, and session windows? Can you pick the right one for a given use case?
2. **Key design:** Do you understand that key selection determines partition assignment, and that aggregation keys should match partition keys to avoid cross-partition coordination?
3. **State management awareness:** Do you recognize that in-memory state is fragile and know how to make it durable (state stores, external databases, checkpointing)?
4. **Late event handling:** Do you bring up watermarks and allowed lateness without being prompted?
5. **Tool selection:** Can you articulate when a plain Kafka consumer suffices vs. when you need Kafka Streams, Flink, or Spark Structured Streaming?
6. **Exactly-once reasoning:** Can you explain why at-least-once inflates counts and how EOS or deduplication fixes it?
