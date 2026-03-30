# Example 18: Poison Message Handling

## Problem

A single malformed or un-processable message -- a "poison message" -- can block an entire Kafka partition if the consumer crashes or retries infinitely. Every message behind the poison message in that partition is stuck, causing cascading delays across the system. This example demonstrates how to detect poison messages, route them to a dead-letter queue (DLQ) with full error context, and keep the consumer moving forward.

## Production Analogy

An event ingestion pipeline receives JSON events from hundreds of upstream services. Most events are well-formed, but occasionally a misconfigured producer sends garbled bytes, or a schema change introduces events with missing required fields. Without poison message handling, a single bad event from one producer blocks processing for every other producer sharing that partition. With proper handling, the bad event is captured in a DLQ with enough context (original payload, error reason, source partition and offset) for an engineer to diagnose and fix the upstream issue.

## Architecture

```mermaid
flowchart LR
    P[producer.py<br/>Mixed Events] -->|valid + poison messages| T[incoming-events<br/>3 partitions]

    T --> C[consumer.py<br/>Event Processor]

    C -->|valid JSON +<br/>required fields| OK((Process &<br/>Commit))
    C -->|invalid JSON /<br/>missing fields| DLQ[incoming-events.dlq<br/>3 partitions]

    DLQ --> I[dlq_inspector.py<br/>Operational Debugging]

    subgraph Kafka Cluster
        T
        DLQ
    end
```

## Event Flow

1. **Producer** creates two topics: `incoming-events` and `incoming-events.dlq` (each with 3 partitions).
2. Producer sends 15 events: 10 valid JSON events, 3 with invalid JSON (garbled bytes), and 2 with missing required fields. Poison messages are interleaved with valid ones so they share partitions.
3. **Consumer** (group `event-processor`) processes each message:
   - Attempts to parse the raw bytes as JSON.
   - If JSON parsing fails: routes to DLQ with error reason "invalid JSON".
   - If JSON is valid: validates that required fields (`event_type`, `payload`) are present.
   - If validation fails: routes to DLQ with error reason listing missing fields.
   - If valid: processes normally, logs success, and commits.
4. **DLQ messages** include the original raw payload plus headers containing the error reason, source partition, and source offset.
5. **DLQ Inspector** reads from the DLQ topic and prints each dead letter with full context for operational debugging.

## Partitioning Strategy

**Round-robin with optional keys.** Valid events use an `event_id` key; poison messages may or may not have keys. This means poison messages are spread across partitions, demonstrating that the consumer handles them regardless of which partition they land on.

## Delivery Semantics

**At-least-once.** The consumer commits after successfully processing or routing to the DLQ. If the consumer crashes between producing to the DLQ and committing, the poison message will be redelivered and re-routed -- a safe outcome since the DLQ entry is idempotent (same content, same error).

## Failure Modes

| Failure | What Happens | Mitigation |
|---------|-------------|------------|
| Invalid JSON (garbled bytes) | Consumer catches JSONDecodeError, routes to DLQ | Original raw bytes preserved in DLQ payload |
| Missing required fields | Consumer catches validation error, routes to DLQ | Error reason lists exactly which fields are missing |
| DLQ producer fails | Consumer logs error but still commits the poison offset | Monitor for DLQ production failures; add retry logic if needed |
| Consumer crash before commit | Poison message redelivered on restart | DLQ routing is idempotent; duplicate DLQ entries are harmless |
| DLQ topic fills up | Messages accumulate until retention expires | Monitor DLQ depth; alert on growth |
| Upstream sends new poison pattern | Consumer detects and routes automatically | Monitor poison rate to catch systemic issues early |

## Tradeoffs

| Choice | Benefit | Cost |
|--------|---------|------|
| Catch-all error handling in consumer | No poison message can crash the consumer | May mask unexpected error types |
| DLQ with full context (headers + payload) | Engineers can diagnose without guessing | Increases DLQ message size |
| Always commit after DLQ routing | Partition never blocks | Poison message is "gone" from the main topic |
| Raw bytes in DLQ (not re-serialised) | Preserves the exact broken payload | DLQ consumer must handle arbitrary bytes |
| Separate DLQ inspector tool | Decouples debugging from processing | Extra component to maintain |
| Monitor poison rate, not just DLQ depth | Catches gradual degradation, not just spikes | Requires rate calculation logic |

## Interview Explanation

> "Poison messages are messages that a consumer cannot process -- they cause crashes, infinite retries, or exceptions that block the partition. The danger is that one bad message blocks every message behind it on that partition, which can cascade across the system. Our defense is simple: wrap processing in a try/except, and if the message is unparseable or fails validation, produce it to a DLQ with the original payload, the error reason, and the source partition and offset as headers. Then commit the offset and move on. The consumer never blocks. On the operations side, we monitor the poison rate -- a sudden spike means an upstream producer is misconfigured or a schema changed incompatibly. The DLQ gives us everything we need to diagnose: the exact broken payload and why it failed. Schema validation at the producer side is the best prevention, but defensive consumers are the safety net."

## Extension Ideas

- **Schema registry validation** to reject malformed messages at the producer level before they enter the topic.
- **Poison rate alerting** -- trigger an alert when the ratio of poison messages exceeds a threshold (e.g., 5% of traffic).
- **DLQ replay tool** that re-publishes DLQ messages to the main topic after a fix is deployed.
- **Poison message fingerprinting** -- hash the error signature to group similar failures in dashboards.
- **Circuit breaker** -- if the poison rate exceeds a threshold, pause consumption and alert rather than filling the DLQ.
- **Per-partition poison tracking** to identify if a specific partition (and therefore a specific key range) is the source.

## What This Teaches You About Kafka

- A single un-processable message can block an entire partition indefinitely if not handled.
- The consumer is responsible for its own resilience -- Kafka does not filter or validate messages.
- DLQ topics are regular Kafka topics; the "dead-letter" behavior is a consumer-side pattern, not a broker feature.
- Message headers are ideal for attaching error context without modifying the original payload.
- Committing after DLQ routing is critical -- if you do not commit, the poison message will be redelivered.

## What This Teaches You About System Design Interviews

- Always discuss what happens when a consumer receives data it cannot process.
- Distinguish between "the message is broken" (poison) and "my system is broken" (transient error) -- they require different strategies.
- Mention DLQ with context as the standard pattern for handling poison messages.
- Explain that monitoring the poison rate is as important as monitoring the DLQ depth.
- Note that schema validation at the producer is prevention; DLQ handling at the consumer is the safety net.
