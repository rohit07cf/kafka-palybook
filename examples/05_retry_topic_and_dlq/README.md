# Example 05: Retry Topic and Dead-Letter Queue (DLQ)

## Problem

Not every message can be processed successfully on the first attempt. Transient errors (network blips, temporary service outages) should be retried, while permanent errors (invalid data, business rule violations) should be routed somewhere safe so they do not block the pipeline. This example implements a retry topic and dead-letter queue (DLQ) pattern to handle both failure modes gracefully.

## Production Analogy

A payment processing service consumes payment request events. If a downstream payment gateway times out (transient), the request is routed to a retry topic for another attempt. If the payment amount is negative (permanent/invalid), it is sent straight to the DLQ for manual review by an operations team. Meanwhile, the main consumer keeps moving -- no partition is blocked by a single bad message.

## Architecture

```mermaid
flowchart LR
    P[producer.py<br/>Payment Service] -->|payment events| MAIN[payment-requests<br/>3 partitions]

    MAIN --> MC[consumer.py<br/>Main Consumer]

    MC -->|success| OK((Commit))
    MC -->|transient error| RETRY[payment-requests.retry<br/>3 partitions]
    MC -->|permanent error| DLQ[payment-requests.dlq<br/>3 partitions]

    RETRY --> RC[retry_consumer.py<br/>Retry Consumer]
    RC -->|retry_count < 3| MAIN
    RC -->|retry_count >= 3| DLQ

    DLQ --> DC[dlq_consumer.py<br/>DLQ Consumer<br/>Manual Review]

    subgraph Kafka Cluster
        MAIN
        RETRY
        DLQ
    end
```

## Event Flow

1. **Producer** creates three topics: `payment-requests`, `payment-requests.retry`, and `payment-requests.dlq` (each with 3 partitions).
2. Producer sends 10 payment events. Some have valid amounts (success path), some have amounts between 999 and 1000 (simulate transient failure), and some have negative amounts (permanent failure).
3. **Main consumer** processes each event:
   - **Success**: logs the result and commits the offset.
   - **Transient failure**: publishes the event to `payment-requests.retry` with a `retry_count` header, then commits.
   - **Permanent failure**: publishes the event to `payment-requests.dlq` with an `error_reason` header, then commits.
4. **Retry consumer** reads from `payment-requests.retry`. It extracts `retry_count` from headers:
   - If `retry_count < 3`, it waits briefly (exponential backoff) and re-publishes to the main topic with an incremented `retry_count`.
   - If `retry_count >= 3`, the message has exhausted retries and is sent to the DLQ.
5. **DLQ consumer** reads from `payment-requests.dlq` and logs each dead letter for manual review.

## Partitioning Strategy

**Key-based on payment_id.** All topics use the payment ID as the message key, ensuring that retries and DLQ entries for the same payment land on the same partition and maintain ordering per payment.

## Delivery Semantics

**At-least-once.** The main consumer commits after successfully routing the message (to success, retry, or DLQ). If the consumer crashes between producing to the retry/DLQ topic and committing, the original message will be redelivered and re-routed.

## Failure Modes

| Failure | What Happens | Mitigation |
|---------|-------------|------------|
| Transient error (timeout, connection reset) | Message routed to retry topic with retry_count header | Retry consumer re-publishes to main topic with backoff |
| Permanent error (negative amount, invalid data) | Message routed to DLQ immediately | Operations team reviews DLQ messages manually |
| Retry exhaustion (3 failed attempts) | Retry consumer sends message to DLQ | Prevents infinite retry loops |
| Consumer crash before commit | Message redelivered; may be re-routed to retry/DLQ | Idempotent handlers or deduplication on event_id |
| DLQ consumer is down | Messages accumulate in DLQ topic | DLQ is durable; messages are not lost; monitor DLQ depth |
| Retry consumer backoff too aggressive | Retry latency increases | Tune max backoff and retry count for your SLAs |

## Tradeoffs

| Choice | Benefit | Cost |
|--------|---------|------|
| Separate retry topic | Main consumer is not blocked by retries | Additional topic and consumer to manage |
| Retry count in headers | Lightweight; no schema change needed | Headers are opaque bytes; easy to lose if not forwarded |
| Exponential backoff in retry consumer | Reduces load on recovering services | Increases end-to-end latency for retried messages |
| DLQ for permanent failures | Poison messages never block the pipeline | Requires manual intervention and monitoring |
| Max 3 retries | Caps resource waste on truly broken messages | Legitimate transient issues lasting > 3 cycles are lost to DLQ |
| Re-publish to main topic (not direct processing) | Retry goes through the same processing path | Extra hop adds latency; message appears as new to main consumer |

## Interview Explanation

> "When a consumer encounters an error, we classify it as transient or permanent. Transient errors -- like a downstream timeout -- get routed to a retry topic with a retry_count header. A separate retry consumer picks them up, waits with exponential backoff, and re-publishes to the main topic. If the retry count hits our max (3), the message goes to the DLQ instead. Permanent errors -- like a negative payment amount -- go straight to the DLQ. This keeps the main consumer moving and ensures no single bad message blocks an entire partition. The DLQ is monitored by the operations team and can be replayed once the root cause is fixed."

## Extension Ideas

- **Exponential backoff with jitter** to avoid thundering herd on retry waves.
- **DLQ replay tool** that re-publishes DLQ messages to the main topic after a fix is deployed.
- **Alerting on DLQ depth** -- trigger a PagerDuty alert when the DLQ exceeds a threshold.
- **Per-error-type routing** -- different retry policies for different error categories.
- **Poison message fingerprinting** -- hash the message body to detect repeated identical failures.
- **Schema validation** before processing to catch malformed messages early.

## What This Teaches You About Kafka

- Retry topics and DLQs are a pattern, not a Kafka feature -- you build them with regular topics and consumer logic.
- Message headers are ideal for metadata like retry counts, error reasons, and trace IDs without changing the event schema.
- Separating retry processing from main consumption prevents one bad message from blocking an entire partition.
- Exponential backoff in the retry consumer avoids overwhelming a recovering downstream service.
- DLQ depth is a critical operational metric -- a growing DLQ signals a systemic issue.

## What This Teaches You About System Design Interviews

- Always discuss what happens when processing fails -- interviewers expect you to handle the unhappy path.
- Distinguish between transient and permanent failures; they require fundamentally different strategies.
- Know the tradeoff between retrying in-place (simpler but blocks the partition) versus a retry topic (more complex but non-blocking).
- Mention DLQ monitoring and replay as part of your operational story.
- Explain retry count limits to prevent infinite loops and resource exhaustion.
