# Example 08: Async Notification Fan-Out

## Problem

When a user registers, multiple downstream services need to react independently: an email service sends a welcome message, an analytics service records signup metrics, and a CRM service syncs the new user profile. Each service must process events at its own pace without blocking or affecting the others.

## Production Analogy

A SaaS platform receives a burst of signups during a product launch. The email service throttles sends to respect rate limits, the analytics pipeline batches writes for efficiency, and the CRM sync retries on third-party API failures. Because each service consumes from the same topic with its own consumer group, a slow CRM sync does not delay welcome emails, and a backlogged analytics pipeline does not block either of the other two.

## Architecture

```mermaid
flowchart LR
    P[producer.py<br/>Registration Service] -->|user_registered event| T[user-registrations<br/>3 partitions]

    subgraph Kafka Cluster
        T
        P0[Partition 0]
        P1[Partition 1]
        P2[Partition 2]
        T --- P0
        T --- P1
        T --- P2
    end

    subgraph email-service group
        E[email_consumer.py]
    end

    subgraph analytics-service group
        A[analytics_consumer.py]
    end

    subgraph crm-sync group
        C[crm_consumer.py]
    end

    P0 --> E
    P1 --> E
    P2 --> E

    P0 --> A
    P1 --> A
    P2 --> A

    P0 --> C
    P1 --> C
    P2 --> C
```

## Event Flow

1. **Producer** creates the `user-registrations` topic (3 partitions, replication factor 1).
2. Producer constructs 8 `user_registered` events with realistic user details (name, email, signup source) and publishes them with `user_id` as the message key.
3. **Email consumer** (`email-service` group) reads every event and simulates sending a welcome email, logging the recipient address.
4. **Analytics consumer** (`analytics-service` group) reads every event independently and simulates recording signup metrics, logging the user ID.
5. **CRM consumer** (`crm-sync` group) reads every event independently and simulates syncing the user profile to an external CRM, logging the user ID.
6. All three consumers maintain their own committed offsets. Each can be stopped, restarted, or scaled independently without affecting the others.

## Key Concept: Consumer Group Isolation

Different consumer groups are **independent readers** of the same topic. Kafka maintains a separate offset for each group, so:

- Each group receives **every message** -- this is the broadcast/fan-out pattern.
- Each group processes at its own pace -- a slow consumer in one group does not block consumers in another group.
- Each group can be scaled independently by adding more consumer instances (up to the partition count).
- If one group's consumer crashes and restarts, it resumes from its own last committed offset without affecting the other groups.

This is fundamentally different from consumers within the same group, where partitions are divided among members and each message is delivered to exactly one consumer.

## Why Not HTTP Webhooks?

| Concern | Kafka Fan-Out | HTTP Webhooks |
|---------|--------------|---------------|
| Coupling | Producer knows only the topic; consumers are unknown to it | Producer must know every endpoint URL |
| Reliability | Messages are durably stored; consumers retry at their own pace | Failed deliveries require retry logic in the producer |
| Ordering | Guaranteed within partition | No ordering guarantee across retries |
| Backpressure | Each consumer controls its own poll rate | Producer must handle HTTP timeouts and back-off |
| Adding consumers | Deploy a new service with a new group ID; no producer changes | Update producer config with a new webhook URL |
| Replay | Reset consumer offset to reprocess historical events | Not possible without storing payloads separately |

## Delivery Semantics

**At-least-once per consumer group.** Each consumer commits offsets manually after processing. If a consumer crashes before committing, the message is redelivered on restart. Handlers should be idempotent.

## Failure Modes

| Failure | What Happens | Mitigation |
|---------|-------------|------------|
| Email consumer crashes | Email group stops processing; analytics and CRM continue unaffected | Restart consumer; it resumes from last committed offset |
| CRM API is slow | CRM consumer lag grows; other groups are unaffected | Scale CRM consumers or implement backoff; Kafka retains messages |
| Duplicate delivery after crash | A consumer reprocesses messages between last commit and crash point | Use event_id for idempotent handling (e.g., dedup in database) |
| One consumer group falls far behind | Lag grows but messages are retained by Kafka's retention policy | Monitor consumer lag; add consumers to the group |
| Topic partition count too low | Cannot scale a group beyond partition count | Plan partition count based on expected peak consumer parallelism |

## Tradeoffs

| Choice | Benefit | Cost |
|--------|---------|------|
| Separate consumer groups per service | Independent processing, no cross-service interference | Each group maintains its own state; more offset tracking overhead |
| Message key = user_id | Same user's events always land on the same partition (ordering) | Potential hot partitions if some users generate many events |
| 3 partitions | Each group can scale to 3 parallel consumers | More partitions = more broker overhead; overkill for low throughput |
| Fan-out via Kafka vs. HTTP | Decoupled, durable, replayable | Higher infrastructure complexity than simple HTTP calls |
| At-least-once per group | No message loss | Each service must handle duplicates independently |

## Interview Explanation

> "This example demonstrates the fan-out pattern using Kafka consumer groups. A single `user-registrations` topic receives registration events, and three independent services -- email, analytics, and CRM -- each subscribe with their own consumer group. Because Kafka tracks offsets per group, every service receives every message independently. The email service can throttle sends without slowing down analytics, and if the CRM sync falls behind, the other two services are unaffected. This is eventual consistency in practice: all three services will eventually process every event, but they do so at their own pace. Compared to HTTP webhooks, this approach decouples the producer from consumers, provides built-in durability and replay, and makes adding new downstream services trivial -- just deploy with a new group ID."

## Extension Ideas

- **Add a fourth consumer** (e.g., a fraud-detection service) without modifying the producer.
- **Simulate a slow consumer** by adding a sleep in one handler and observe that the others are unaffected.
- **Scale one group** by running two instances of the same consumer to see partition assignment.
- **Reset one group's offset** to `earliest` to reprocess all events for just that service.
- **Add filtering logic** so that the email consumer skips users who opted out of marketing.
- **Measure consumer lag** per group using `kafka-consumer-groups.sh --describe`.

## What This Teaches You About Kafka

- Consumer groups are the mechanism for both parallel processing (same group) and broadcast/fan-out (different groups).
- Kafka maintains offsets independently per consumer group, enabling each service to process at its own rate.
- The producer is fully decoupled from consumers -- it does not know how many groups exist or what they do.
- Fan-out over Kafka replaces point-to-point HTTP webhooks with a durable, ordered, replayable event bus.
- Eventual consistency is the natural model: all services converge to the same state, but not at the same time.

## What This Teaches You About System Design Interviews

- The fan-out pattern is a staple of event-driven architecture questions; know when to use Kafka vs. direct HTTP.
- Always explain consumer group isolation when discussing multiple downstream services.
- Mention eventual consistency proactively -- interviewers want to hear that you understand the tradeoff.
- Discuss independent failure domains: one service's outage should not cascade to others.
- Know the scaling story per group: partitions are the upper bound on parallelism within a single group.
