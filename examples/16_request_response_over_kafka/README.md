# Example 16: Request-Response Over Kafka

## Problem

Implement a synchronous-style request-response interaction over Kafka using correlation IDs. A requester sends credit check requests and waits for matching responses, correlated by a unique `correlation_id`. This pattern is deliberately presented as an **anti-pattern** in most cases -- understanding *why* it is wrong is as valuable as knowing how it works.

## Production Analogy

An API gateway receives an HTTP request from a client. Instead of calling a downstream microservice directly via HTTP/gRPC, it publishes a request message to Kafka, then blocks (or polls) waiting for a response on a separate topic. The downstream service consumes the request, processes it, and publishes the result back to a response topic with the same `correlation_id`. The gateway matches the response and returns it to the original HTTP caller.

## Architecture

```mermaid
flowchart LR
    R[requester.py<br/>API Gateway] -->|credit check request<br/>correlation_id=abc123| REQ[credit-check-requests<br/>3 partitions]

    subgraph Kafka Cluster
        REQ
        RES[credit-check-responses<br/>3 partitions]
    end

    REQ --> S[responder.py<br/>credit-check-service group]
    S -->|credit check response<br/>key=abc123| RES
    RES -->|match by correlation_id| R
```

## Event Flow

1. **Requester** creates both `credit-check-requests` and `credit-check-responses` topics (3 partitions each).
2. Requester generates 5 credit check request events, each with a unique `correlation_id` in the payload and as the message key.
3. Requests are published to `credit-check-requests`. The requester stores each `correlation_id` in a pending set.
4. **Responder** consumes from `credit-check-requests` as part of the `credit-check-service` consumer group.
5. For each request, the responder simulates processing time (random delay), generates a random credit score, and publishes the result to `credit-check-responses` with the same `correlation_id` as the message key.
6. **Requester** then consumes from `credit-check-responses`, matching each response's `correlation_id` against its pending set. Matched pairs are printed. A timeout mechanism stops waiting after a configurable period.

## Why This Is Usually an Anti-Pattern

Kafka is designed for **asynchronous, decoupled event streaming** -- not for synchronous request-response. Using Kafka for request-response introduces several problems:

| Problem | Explanation |
|---------|-------------|
| **Added latency** | A direct HTTP/gRPC call takes milliseconds; routing through two Kafka topics adds broker writes, replication, consumer polling intervals, and a second broker write for the response |
| **Complexity** | You need two topics, correlation ID management, timeout handling, and a mechanism to route responses back to the correct requester instance |
| **Tight coupling in disguise** | The requester blocks waiting for a specific response, defeating the purpose of asynchronous messaging |
| **Scaling headaches** | If you have N requester instances, each must either consume all response partitions or use a unique response topic/partition |
| **No built-in timeout** | Kafka has no request timeout concept; you must implement your own deadline logic |
| **Zombie responses** | If the requester times out but the responder eventually replies, orphaned responses accumulate in the response topic |

## When It Actually Makes Sense

Despite the above, there are narrow cases where request-response over Kafka is justified:

- **Async gateway with existing Kafka backbone:** The organization already routes all inter-service communication through Kafka, and adding an HTTP sidecar is not viable.
- **Audit trail requirement:** Every request and response must be durably logged. Kafka naturally provides this as a side effect.
- **Fan-out responses:** One request triggers work from multiple services that each publish partial results to the response topic.
- **Cross-datacenter communication:** Kafka replication is already set up between regions; adding a separate HTTP mesh is operationally costly.

In most cases, **HTTP/gRPC is simpler, faster, and more appropriate** for synchronous request-response.

## Partitioning Strategy

**Key-based (correlation_id).** Both requests and responses use the `correlation_id` as the message key. This ensures all messages for the same correlation land on the same partition, which is useful if partition-aware consumers are employed for response routing.

## Delivery Semantics

**At-least-once.** Both requester and responder use manual offset commits. Duplicate responses are possible; the requester deduplicates by removing matched `correlation_id` values from its pending set.

## Failure Modes

| Failure | What Happens | Mitigation |
|---------|-------------|------------|
| Responder crashes mid-processing | Request is redelivered after rebalance; duplicate response possible | Requester deduplicates by correlation_id |
| Requester times out before response arrives | Requester logs unmatched requests; orphan response sits in response topic | Set reasonable timeouts; monitor for orphaned responses |
| Responder is slow | Requester timeout fires before response is produced | Increase timeout or switch to fully async pattern |
| Response topic partition reassignment | A different requester instance may receive the response | Use correlation_id matching, not partition affinity |
| Network partition between requester and broker | Requester cannot consume responses | Circuit-break and fall back to direct HTTP call |

## Tradeoffs

| Choice | Benefit | Cost |
|--------|---------|------|
| Kafka for request-response | Durable audit trail of every request and response | Much higher latency and complexity vs. HTTP |
| correlation_id as message key | Deterministic partition routing; easy matching | Requires careful key management and uniqueness |
| Timeout on response wait | Prevents requester from blocking forever | May miss slow but valid responses |
| Separate request/response topics | Clear separation of concerns | Two topics to manage, monitor, and retain |
| Consumer group for responder | Multiple responder instances can share the load | Response routing back to the correct requester requires correlation matching |

## Interview Explanation

> "This example demonstrates a request-response pattern over Kafka, which is intentionally an anti-pattern in most situations. The requester publishes a credit check request with a unique correlation_id, then polls a response topic waiting for a message with the same correlation_id. The responder consumes requests, generates a credit score, and publishes the result back with the matching correlation_id. The key insight is that this adds latency, complexity, and coupling compared to a simple HTTP call. You should reach for this pattern only when you specifically need durable logging of every request-response pair, or when Kafka is your only inter-service transport. In almost all other cases, HTTP or gRPC is simpler and faster for synchronous interactions."

## Extension Ideas

- **Add response routing by instance ID:** Each requester publishes a `reply_to` header with a unique instance identifier, and the responder includes it in the response so each requester can filter efficiently.
- **Implement exponential backoff on timeout:** Instead of a fixed timeout, retry with increasing delays.
- **Add a dead-letter topic** for requests that never receive a response.
- **Compare latency:** Measure end-to-end time for Kafka request-response vs. a direct HTTP call to the same service.
- **Fan-out pattern:** Have multiple responder services each contribute partial results, aggregated by the requester.
- **Switch to a truly async pattern:** Instead of blocking for a response, publish the request and process the response asynchronously via a callback.

## What This Teaches You About Kafka

- Kafka is not a message broker designed for request-response; it is a distributed commit log optimized for streaming.
- Correlation IDs are the standard mechanism for matching request-response pairs across topics.
- Response routing in a multi-instance environment is non-trivial and requires careful design.
- Timeouts are essential when simulating synchronous behavior over an asynchronous system.
- The anti-pattern label does not mean "never do it" -- it means "know the costs and justify them."

## What This Teaches You About System Design Interviews

- Knowing when **not** to use Kafka is as important as knowing how to use it.
- Interviewers value candidates who can articulate tradeoffs: "We could do request-response over Kafka, but HTTP is simpler here because..."
- Mentioning correlation IDs, timeout handling, and zombie responses shows depth of understanding.
- The best answer often starts with "This is an anti-pattern, but here is when it makes sense..."
- Demonstrating awareness of the right tool for the job (Kafka for streaming, HTTP/gRPC for request-response) signals architectural maturity.
