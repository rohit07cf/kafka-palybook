# Example 07: Transactional Outbox Pattern

## Problem

When a service needs to update its database **and** publish a Kafka event, doing both independently creates a **dual-write problem**. If the database write succeeds but the Kafka publish fails (or vice versa), the system ends up in an inconsistent state -- the database says one thing, downstream consumers see another. There is no atomic transaction that spans both a relational database and Kafka, so we need a pattern that guarantees consistency without a distributed transaction.

## Production Analogy

An order service creates a new order. It must persist the order to a database and notify downstream services (inventory, shipping, billing) via Kafka. If the service writes the order to the database and then crashes before publishing the event, downstream services never learn about the order. If it publishes the event first and then crashes before writing to the database, consumers process an order that does not exist. The transactional outbox pattern solves this by writing the event to an **outbox table** in the same database transaction as the business data, then a separate **relay process** reads the outbox and publishes to Kafka.

## Architecture

```mermaid
flowchart LR
    APP[app.py<br/>Order Service] -->|single DB transaction| DB[(SQLite<br/>orders + outbox tables)]

    RELAY[relay.py<br/>Outbox Relay] -->|poll unpublished rows| DB
    RELAY -->|publish events| KAFKA[order-events-outbox<br/>Kafka Topic]

    KAFKA --> C[consumer.py<br/>Order Events Consumer]

    subgraph Database Transaction
        APP
        DB
    end

    subgraph Relay Process
        RELAY
    end

    subgraph Kafka Cluster
        KAFKA
    end
```

## Why Not Just Write to Both?

The naive approach -- write to DB then publish to Kafka -- fails in several ways:

1. **DB succeeds, Kafka fails:** The order exists in the database but no event is published. Downstream services are never notified.
2. **Kafka succeeds, DB fails:** An event is published for an order that was never persisted. Downstream services act on phantom data.
3. **DB succeeds, app crashes before Kafka publish:** Same as case 1. The event is silently lost.

You cannot wrap a relational database commit and a Kafka publish in a single ACID transaction. They are separate systems with separate failure modes. The outbox pattern sidesteps this by only writing to the database (one system, one transaction) and letting a separate process handle Kafka publishing.

## Event Flow

1. **db_setup.py** creates the SQLite database with `orders` and `outbox` tables.
2. **app.py** creates 10 orders. For each order, in a **single database transaction**, it inserts a row into `orders` and a corresponding row into `outbox` (with `published=0`). If either insert fails, both are rolled back.
3. **relay.py** polls the `outbox` table for rows where `published=0`. For each unpublished row, it publishes the event to the `order-events-outbox` Kafka topic, then marks the row as `published=1` in the database. It runs in a continuous loop with a 1-second polling interval.
4. **consumer.py** reads from `order-events-outbox` and logs each received event.

## Partitioning Strategy

**Key-based on order_id.** Each outbox event is published with the order ID as the message key, ensuring all events for the same order land on the same partition and maintain ordering.

## Delivery Semantics

**At-least-once.** The relay publishes to Kafka and then marks the outbox row as published. If the relay crashes after publishing but before updating the database, the same event will be published again on the next poll cycle. Consumers must be idempotent (deduplicate on `event_id`).

## Failure Modes

| Failure | What Happens | Mitigation |
|---------|-------------|------------|
| App crashes mid-transaction | DB transaction rolls back; no order row, no outbox row | Atomic -- no inconsistency |
| Relay crashes after Kafka publish, before DB update | Event published twice on next cycle | Consumer deduplicates on event_id |
| Relay crashes before Kafka publish | Outbox row remains unpublished; picked up on restart | Relay is stateless and restartable |
| Kafka is temporarily down | Relay publish fails; row stays unpublished | Relay retries on next poll cycle |
| Database is down | Relay poll fails; no events to publish | Relay retries on next poll cycle |
| Consumer crashes before commit | Message redelivered by Kafka | Idempotent consumer handles duplicates |

## Tradeoffs

| Choice | Benefit | Cost |
|--------|---------|------|
| Outbox table in same DB | Atomic with business data; no 2PC needed | Extra table and disk writes per event |
| Polling-based relay | Simple to implement; no infrastructure beyond the DB | Latency proportional to poll interval; DB load from polling |
| Separate relay process | Decouples event publishing from business logic | Additional process to deploy and monitor |
| event_id in outbox | Enables consumer-side deduplication | Requires idempotent consumers |
| SQLite for demo | Zero dependencies; easy to run locally | Not representative of production (use PostgreSQL, MySQL) |

## Interview Explanation

> "To avoid the dual-write problem -- where writing to a database and Kafka independently can leave the system in an inconsistent state -- we use the transactional outbox pattern. The application writes business data and an outbox event in a single database transaction. A separate relay process polls the outbox table, publishes unpublished events to Kafka, and marks them as published. Because the business write and the outbox write are in the same transaction, they either both succeed or both fail. The relay provides at-least-once delivery, so consumers need to be idempotent. In production, you could replace polling with CDC (change data capture) using a tool like Debezium to stream outbox changes directly to Kafka with lower latency."

## Extension Ideas

- **CDC-based relay** using Debezium to tail the database WAL instead of polling, eliminating poll latency.
- **Outbox cleanup job** that deletes published rows older than N days to prevent unbounded table growth.
- **Batch publishing** in the relay to improve throughput by publishing multiple events per poll cycle.
- **Ordering guarantees** by adding a monotonic sequence number to the outbox and publishing in order.
- **Multiple event types** in the outbox table, with a `topic` column that routes events to different Kafka topics.
- **Relay health check endpoint** to monitor whether the relay is running and the unpublished backlog depth.

## What This Teaches You About Kafka

- Kafka does not participate in database transactions -- you must design around this constraint.
- The outbox pattern converts a distributed consistency problem into a local database problem plus an eventually-consistent relay.
- At-least-once delivery from the relay means consumers must handle duplicates.
- Polling-based relay is the simplest approach; CDC (Debezium) is the production-grade alternative.
- The outbox table acts as a durable buffer -- events are never lost even if Kafka is temporarily unavailable.

## What This Teaches You About System Design Interviews

- Always address the dual-write problem when a service writes to a database and publishes events.
- Interviewers want to hear that you understand why naive dual writes are unsafe and what patterns exist to fix them.
- Mention the spectrum of solutions: outbox + polling, outbox + CDC, Kafka transactions (for consume-transform-produce only).
- Discuss the tradeoff between simplicity (polling) and latency (CDC).
- Show operational awareness: relay monitoring, outbox table cleanup, idempotent consumers.
