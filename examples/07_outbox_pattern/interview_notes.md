# Interview Notes: Transactional Outbox Pattern

## 60-Second Explanation

> "When a service needs to update its database and publish a Kafka event, doing both independently creates a dual-write problem -- if either operation fails, the system is inconsistent. The transactional outbox pattern solves this by writing the event to an outbox table in the **same database transaction** as the business data. A separate relay process polls the outbox for unpublished rows, publishes them to Kafka, and marks them as published. Because the business write and the outbox write share a single ACID transaction, they either both succeed or both roll back. The relay provides at-least-once delivery, so consumers must be idempotent."

## 3-Minute Deep Dive

1. **The dual-write problem.** A service writes to its database, then publishes to Kafka. If the database write succeeds but the Kafka publish fails, downstream consumers miss the event. If Kafka succeeds but the database fails, consumers act on data that does not exist. There is no distributed transaction spanning a relational database and Kafka, so you cannot make both writes atomic without a coordination pattern.

2. **The outbox as a solution.** Instead of writing to two systems, the service writes only to the database. It inserts both the business row (e.g., an order) and an outbox row (the event to be published) in a single transaction. If the transaction commits, both rows exist. If it rolls back, neither does. The outbox table is a durable queue inside the database.

3. **The relay process.** A separate process polls the outbox table for unpublished rows. For each row, it publishes the event to the appropriate Kafka topic and marks the row as published. The relay is stateless and restartable -- if it crashes, it simply resumes from the unpublished rows on restart.

4. **At-least-once delivery.** The relay publishes to Kafka, then marks the row as published. If it crashes between those two steps, the event will be published again on the next poll cycle. Consumers must deduplicate on `event_id` to handle this.

5. **Polling vs. CDC.** Polling is simple but introduces latency proportional to the poll interval and puts load on the database. Change data capture (CDC) using a tool like Debezium tails the database write-ahead log (WAL) and streams changes to Kafka in near real-time, eliminating poll latency and reducing database load. CDC is more complex to operate but is the production-grade approach.

## Common Follow-Up Questions

### "Why not just write to Kafka directly?"

If you write to Kafka before the database, and the database write fails, you have published an event for data that does not exist. If you write to the database first, and the Kafka publish fails, downstream consumers miss the event. You cannot make two independent writes atomic without coordination. The outbox pattern reduces the problem to a single database write (which is atomic) plus an eventually-consistent relay.

### "What is the dual-write problem?"

The dual-write problem occurs when a service must write to two independent systems (e.g., a database and a message broker) and there is no way to make both writes atomic. Any failure between the two writes leaves the systems inconsistent. Common scenarios: DB succeeds but Kafka fails, Kafka succeeds but DB fails, or the process crashes between the two writes.

### "How does the relay guarantee delivery?"

The relay provides at-least-once delivery. It only marks a row as published **after** Kafka confirms the write. If the relay crashes before marking, the row remains unpublished and will be picked up again. The worst case is a duplicate publish, which consumers handle via idempotency (deduplicate on `event_id`).

### "Polling vs. CDC (Debezium) -- when would you use each?"

| Approach | Pros | Cons |
|----------|------|------|
| Polling | Simple; no extra infrastructure; works with any database | Latency = poll interval; DB load from repeated queries; harder to scale |
| CDC (Debezium) | Near real-time; no poll load on DB; captures all changes | Requires WAL access; more infrastructure (Debezium, Kafka Connect); database-specific connectors |

Use polling for low-throughput systems or prototypes. Use CDC for production systems where latency matters and throughput is high.

### "What if the relay publishes the same event twice?"

This is expected with at-least-once delivery. Consumers must be idempotent. Common strategies:

- **Deduplication table:** Store processed `event_id` values in a database table with a unique constraint. Before processing, check if the event_id already exists.
- **Upsert semantics:** Use `INSERT ... ON CONFLICT UPDATE` so reprocessing the same event produces the same result.
- **Idempotency key in downstream systems:** Pass `event_id` to downstream APIs that support idempotency keys.

### "How do you make the relay reliable?"

- **Run multiple relay instances** with a database-level lock (e.g., `SELECT ... FOR UPDATE SKIP LOCKED`) so only one instance processes each row. This provides high availability without duplicate processing.
- **Monitor unpublished backlog:** Alert when the count of unpublished outbox rows grows, indicating the relay is falling behind or has stopped.
- **Outbox cleanup:** Periodically delete published rows older than a retention window to prevent unbounded table growth.
- **Health checks:** Expose a health endpoint that verifies the relay can connect to both the database and Kafka.

### "Can you use Kafka transactions instead?"

Kafka transactions (`transactional.id`, `enable.idempotence`) provide exactly-once semantics for **consume-transform-produce** pipelines within Kafka. They do **not** span an external database. If your service must write to a relational database and publish to Kafka, Kafka transactions alone do not solve the dual-write problem -- you still need the outbox pattern (or CDC) for the database-to-Kafka leg.

## What the Interviewer Is Testing

1. **Distributed systems reasoning:** Do you understand why dual writes are unsafe and that there is no distributed transaction spanning a database and Kafka?
2. **Pattern knowledge:** Can you describe the outbox pattern, explain why it works, and articulate its guarantees (at-least-once, not exactly-once)?
3. **Tradeoff analysis:** Can you compare polling vs. CDC and explain when each is appropriate?
4. **Failure reasoning:** What happens when the relay crashes? What about duplicate publishes? Do you immediately mention idempotent consumers?
5. **Production awareness:** Do you mention monitoring (outbox backlog depth), cleanup, relay high availability, and consumer deduplication without being prompted?
