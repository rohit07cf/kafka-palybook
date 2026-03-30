# Interview Notes: Request-Response Over Kafka

## 60-Second Explanation

> "Request-response over Kafka uses two topics -- one for requests and one for responses -- linked by a correlation_id. The requester publishes a request, then polls the response topic looking for a message with the matching correlation_id. The responder consumes requests, processes them, and publishes results back with the same correlation_id. This is usually an **anti-pattern** because it adds latency and complexity compared to a direct HTTP or gRPC call. Kafka is designed for asynchronous, decoupled streaming -- not for synchronous request-response. You should only use this pattern when you specifically need a durable audit trail of every request-response pair, or when Kafka is your only available inter-service transport."

## 3-Minute Deep Dive

1. **Why it is an anti-pattern.** A direct HTTP call between two services takes a few milliseconds. Routing through Kafka means: serialize the request, write to broker, replicate, consumer polls and picks it up, processes it, serialize the response, write to a second broker topic, replicate again, requester polls and picks it up, match by correlation_id. Every step adds latency. You also need timeout logic, dead-letter handling for orphaned requests, and a strategy for routing responses back to the correct requester instance. HTTP gives you all of this for free with built-in timeouts, error codes, and connection pooling.

2. **The correlation_id pattern.** Each request gets a UUID as its correlation_id, used as the message key on both topics. The requester stores pending correlation_ids in a local map. When a response arrives, the requester checks its map. If the correlation_id matches, the response is paired with the original request. Unmatched responses are ignored (they may belong to another requester instance or be zombie responses from timed-out requests).

3. **Timeout handling.** Kafka has no built-in concept of a request deadline. The requester must implement its own timeout: track the wall-clock time when each request was sent, and stop waiting after a configurable period. Timed-out requests should be logged, alerted on, and potentially retried or escalated. Meanwhile, the responder may still process and publish a response after the requester has given up -- these "zombie responses" accumulate in the response topic and must be handled (or simply ignored and left to retention-based cleanup).

4. **When it makes sense.** The pattern is justified in narrow cases: (a) the organization mandates that all inter-service traffic goes through Kafka for audit and compliance reasons; (b) you need fan-out where one request triggers multiple responders that each contribute partial results; (c) cross-datacenter communication where Kafka replication is already in place and adding an HTTP mesh is operationally expensive; (d) you want a durable log of every request and response without building a separate logging layer.

## Common Follow-Up Questions

### "Why not just use HTTP/gRPC?"

You should. In almost all cases, HTTP/gRPC is the right choice for synchronous request-response. It provides built-in timeouts, status codes, retry semantics, load balancing, circuit breaking (with a sidecar or library), and connection pooling. Kafka adds value when you need **durability, replay, fan-out, or decoupling** -- none of which are typically needed for a simple request-response interaction.

### "How do you route responses to the correct requester instance?"

Several strategies:

- **Unique consumer group per requester instance:** Each requester uses a unique group ID so it receives all response messages, then filters by correlation_id. Simple but wasteful -- every instance reads every response.
- **Reply-to header:** The requester includes a `reply_to` header with its instance ID or a dedicated response partition. The responder uses this to target the response. More efficient but adds coupling.
- **Partitioned response topic:** Hash the correlation_id to a partition; assign each requester instance to specific partitions. Breaks down under scaling and rebalancing.
- **External store:** Write responses to Redis or a database keyed by correlation_id. The requester polls the store instead of Kafka. Simple but adds another dependency.

### "How do you handle timeouts?"

Track the send timestamp for each pending request. In the response consumer loop, periodically check elapsed time. When the timeout fires:

1. Log unmatched correlation_ids as timed out.
2. Return an error to the upstream caller (e.g., HTTP 504 Gateway Timeout).
3. Optionally publish a timeout event to a dead-letter topic for monitoring.
4. Do **not** assume the responder failed -- it may still be processing. A late response will arrive as a zombie.

### "What about zombie responses?"

A zombie response is a response that arrives after the requester has already timed out. Strategies:

- **Ignore:** The requester has moved on; the zombie sits in the response topic until retention deletes it. This is the simplest approach and usually fine.
- **TTL header:** Include an expiration timestamp in the request. The responder checks this before processing and skips expired requests.
- **Monitoring:** Track the ratio of zombie responses to total responses. A high ratio suggests the timeout is too aggressive or the responder is too slow.

### "How does this compare to a message broker like RabbitMQ?"

RabbitMQ has built-in support for request-response via **reply-to queues** and **correlation_id** in the AMQP protocol. It creates temporary exclusive queues for responses, routes them back to the caller, and cleans up automatically. Kafka has none of this -- you build it yourself. If your primary use case is request-response, RabbitMQ (or any traditional message broker) is a better fit than Kafka.

### "What about Kafka Streams or ksqlDB for this?"

Kafka Streams can join request and response topics by key (correlation_id) within a time window, which automates the matching logic. However, this still does not solve the fundamental latency problem. ksqlDB can express the join as a SQL query, which simplifies the code but not the architecture. These tools are better suited for **stream enrichment** than for request-response.

## What the Interviewer Is Testing

1. **Anti-pattern awareness:** Do you recognize when Kafka is the wrong tool? Can you articulate *why* HTTP is better for request-response?
2. **Correlation_id pattern:** Do you know the standard mechanism for linking requests to responses across topics?
3. **Timeout reasoning:** Do you think about what happens when a response never arrives? Do you mention zombie responses unprompted?
4. **Architectural judgment:** Can you name the narrow cases where Kafka request-response is justified, and explain why?
5. **Tooling awareness:** Do you know that RabbitMQ has native request-response support while Kafka does not?
6. **Production maturity:** Do you mention monitoring, dead-letter handling, and response routing in multi-instance deployments?
