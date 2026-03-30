# Example 11: Multi-Stage Payment Events Pipeline

## Problem

A payment system generates events as payments move through their lifecycle -- created, authorized, and failed. Multiple downstream services need to react to these events independently: a ledger service records financial transactions, a notification service alerts customers, and a fraud detection service watches for suspicious patterns. Each service has different processing requirements, failure modes, and consistency needs.

## Production Analogy

An e-commerce platform processes thousands of payments per minute. When a payment is created, the ledger must record the pending transaction, the notification service must send a confirmation email, and the fraud system must evaluate the transaction for risk. Each of these services operates at its own pace, may fail independently, and must not block the others. A single `payment-events` topic with multiple consumer groups provides this decoupled, parallel processing.

## Architecture

```mermaid
flowchart LR
    P[producer.py<br/>Payment Service] -->|payment events| T[payment-events<br/>4 partitions]

    T --> LC[ledger_consumer.py<br/>Consumer Group: ledger-service]
    T --> NC[notification_consumer.py<br/>Consumer Group: notification-service]
    T --> FC[fraud_consumer.py<br/>Consumer Group: fraud-detection]

    LC --> LEDGER[(Ledger DB<br/>Financial Records)]
    NC --> NOTIFY[Email / SMS<br/>Push Notifications]
    FC --> ALERT[Fraud Alerts<br/>Risk Dashboard]

    subgraph Kafka Cluster
        T
    end

    subgraph Downstream Services
        LEDGER
        NOTIFY
        ALERT
    end
```

## Event Flow

1. **Producer** creates the `payment-events` topic with 4 partitions and publishes 12 payment events. Events are a mix of three types: `payment_created`, `payment_authorized`, and `payment_failed`. Each event is keyed by `payment_id` to ensure all events for a given payment land on the same partition.
2. **Ledger consumer** (group `ledger-service`) processes every event type. It records debits, credits, and reversals in a simulated ledger. Idempotency is critical here -- processing the same event twice must not double-credit an account.
3. **Notification consumer** (group `notification-service`) reacts to `payment_authorized` and `payment_failed` events. It sends customer-facing notifications (email, SMS, push) based on the outcome.
4. **Fraud consumer** (group `fraud-detection`) evaluates every event for suspicious patterns. Transactions above a configurable threshold (e.g., 10,000) trigger fraud alerts for manual review.

## Event Types

| Event Type | Meaning | Ledger Action | Notification | Fraud Check |
|---|---|---|---|---|
| `payment_created` | Payment initiated | Record pending transaction | None | Evaluate amount |
| `payment_authorized` | Payment approved | Record credit | Send success notification | Evaluate amount |
| `payment_failed` | Payment declined | Record reversal | Send failure notification | Evaluate amount |

## Partitioning Strategy

**Key-based on payment_id.** All events for a given payment hash to the same partition, guaranteeing that the lifecycle of a single payment (created, then authorized or failed) is processed in order within each consumer. With 4 partitions, each consumer group can scale up to 4 instances for parallel processing.

## Delivery Semantics

**At-least-once with idempotent handling.** All three consumers use manual commit (`enable.auto.commit=false`). If a consumer crashes after processing but before committing, the message will be redelivered. Each consumer must handle duplicates:

- **Ledger**: Tracks processed `event_id` values to prevent double-crediting. This is the most critical -- a duplicate credit in a financial system is a real-money bug.
- **Notifications**: Sending a duplicate email is annoying but not catastrophic. At-least-once is acceptable here.
- **Fraud**: Duplicate fraud checks are harmless -- the same alert fires twice at worst.

### Exactly-Once vs At-Least-Once

True exactly-once in Kafka requires transactional producers and consumers reading with `isolation.level=read_committed`. This adds latency and complexity. For most payment pipelines, at-least-once delivery combined with idempotent consumers is the pragmatic choice:

- The **ledger** uses event_id deduplication to achieve effectively-exactly-once semantics.
- **Notifications** and **fraud** tolerate duplicates, so at-least-once is sufficient.

## Failure Modes

| Failure | What Happens | Mitigation |
|---------|-------------|------------|
| Ledger consumer crashes mid-processing | Uncommitted message is redelivered | Idempotent writes keyed on event_id prevent double-crediting |
| Notification service is down | Messages accumulate in the partition | Consumer resumes from last committed offset when service recovers |
| Fraud consumer is slow | Consumer lag increases on its group | Scale fraud-detection group to more instances (up to 4) |
| Duplicate event produced | All consumers receive the duplicate | Ledger deduplicates on event_id; notifications and fraud tolerate duplicates |
| Out-of-order across partitions | Events for different payments may interleave | Ordering is guaranteed per partition (per payment_id), which is sufficient |
| Consumer group rebalance | Partitions reassigned, brief processing pause | Cooperative rebalancing minimizes disruption |

## Tradeoffs

| Choice | Benefit | Cost |
|--------|---------|------|
| Single topic, multiple consumer groups | Each service reads independently at its own pace | All event types share one topic; consumers must filter |
| Key by payment_id | Per-payment ordering guaranteed | Uneven partition load if some payment_ids are hot |
| 4 partitions | Up to 4 parallel consumers per group | More partitions than needed wastes broker resources |
| At-least-once + idempotent consumers | Simple, reliable, no transactional overhead | Requires deduplication logic in the ledger |
| Idempotent ledger on event_id | Prevents double-credit financial errors | Must store processed event_ids (memory or database) |
| Fraud threshold in consumer logic | Simple to implement and tune | Not a real ML model; production systems use feature stores |

## Interview Explanation

> "We model payment lifecycle events -- created, authorized, failed -- as messages on a single `payment-events` topic, keyed by payment_id for per-payment ordering. Three independent consumer groups subscribe to the same topic: a ledger service that records financial transactions with idempotent writes to prevent double-crediting, a notification service that alerts customers on authorization or failure, and a fraud detection service that flags high-value transactions. Each group processes at its own pace, can scale independently up to the partition count, and failures in one group do not affect the others. The ledger uses event_id deduplication to achieve effectively-exactly-once semantics without the complexity of Kafka transactions."

## Extension Ideas

- **Compensating transactions**: When a `payment_failed` arrives after `payment_authorized`, the ledger issues a reversal entry rather than deleting the original.
- **Kafka Streams fraud scoring**: Replace the threshold-based fraud consumer with a Kafka Streams application that maintains rolling windows of transaction amounts per customer.
- **Transactional outbox**: Produce payment events from the payment service's database transaction using the outbox pattern to guarantee consistency.
- **Schema Registry**: Register Avro or Protobuf schemas for payment events to enforce compatibility as the schema evolves.
- **DLQ per consumer group**: Each consumer group routes its own failures to a dedicated dead-letter topic.
- **Event enrichment**: Add a stream processor between the topic and consumers that enriches events with customer profile data.

## What This Teaches You About Kafka

- Multiple consumer groups on the same topic enable independent, parallel processing of the same event stream.
- Message key determines partition assignment -- keying by entity ID (payment_id) guarantees per-entity ordering.
- At-least-once delivery is the default with manual commits; exactly-once requires transactions or idempotent consumers.
- Consumer groups provide natural scaling: add instances up to the partition count for parallelism.
- Kafka decouples producers from consumers -- the payment service does not know or care how many downstream services exist.

## What This Teaches You About System Design Interviews

- Payment pipelines are a classic interview scenario -- be ready to discuss event types, ordering, and consistency.
- Always address idempotency for financial data. "What happens if you process the same event twice?" is a guaranteed follow-up.
- Distinguish between services that need exactly-once (ledger) and those that tolerate at-least-once (notifications).
- Explain how consumer groups enable independent scaling and failure isolation.
- Mention compensating transactions as the standard approach for handling reversals in event-driven financial systems.
