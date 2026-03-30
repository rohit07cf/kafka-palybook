# Interview Notes: Exactly-Once Semantics & Transactions

## 60-Second Explanation

"Kafka's default delivery is at-least-once — messages may be delivered more than once if a consumer crashes after processing but before committing its offset. There are three levels of exactly-once protection:

1. **Idempotent producer** (`enable.idempotence=true`) — prevents duplicate messages from producer retries. The broker deduplicates based on producer ID and sequence number.
2. **Kafka transactions** — enable atomic read-process-write within Kafka. A consumer reads from topic A, transforms, and writes to topic B atomically.
3. **End-to-end exactly-once** — requires idempotent consumers that can safely handle duplicate deliveries when writing to external systems (databases, APIs)."

## 3-Minute Deep Dive

### Level 1: Idempotent Producer
- Enabled with `enable.idempotence=true`
- Broker assigns each producer a PID (producer ID) and tracks sequence numbers
- If a produce request is retried (network timeout), broker detects the duplicate and returns success without writing twice
- **Scope**: Only prevents duplicates from a single producer session's retries
- **Cost**: Minimal — slight latency increase

### Level 2: Kafka Transactions
- Producer configured with `transactional.id`
- Call `init_transactions()`, `begin_transaction()`, produce messages, `commit_transaction()` or `abort_transaction()`
- Consumers configured with `isolation.level=read_committed` only see committed messages
- **Use case**: Consume from topic A → transform → produce to topic B, atomically
- **Scope**: Within Kafka only. Does NOT extend to external systems.
- **Cost**: Higher latency, reduced throughput, more complex failure handling

### Level 3: End-to-End Exactly-Once
- There is NO magic Kafka setting that gives you exactly-once delivery to an external database
- You MUST build idempotent consumers:
  - Use `event_id` as a deduplication key
  - Use database upserts (INSERT ON CONFLICT DO NOTHING)
  - Use idempotent operations (setting a value, not incrementing)
- Kafka transactions + idempotent consumer = practical exactly-once for most systems

## Common Follow-Up Questions

### "Is Kafka exactly-once?"
**Answer**: "It depends on the scope. Within Kafka (producer to broker, or consume-transform-produce), yes — with idempotent producers and transactions enabled. But end-to-end with external systems, you need idempotent consumers. Most production systems use at-least-once delivery with idempotent consumers."

### "When would you use Kafka transactions?"
**Answer**: "The primary use case is consume-transform-produce patterns within Kafka — like reading from one topic, enriching the data, and writing to another topic. You want either all writes to succeed or none. I would NOT use transactions for simple produce-consume patterns where idempotent consumers are sufficient."

### "What's the performance cost of transactions?"
**Answer**: "Transactions add latency because of the two-phase commit protocol. Throughput drops because messages aren't visible to consumers until committed. For high-throughput scenarios, at-least-once with idempotent consumers often performs better."

### "What happens if a transactional producer crashes mid-transaction?"
**Answer**: "The transaction times out and is automatically aborted by the broker. Consumers with `read_committed` isolation never see the uncommitted messages. When the producer restarts with the same `transactional.id`, it fences the old producer instance."

### "How is idempotent producer different from idempotent consumer?"
**Answer**: "Different problems, different solutions. Idempotent producer prevents duplicates at the broker level when the producer retries a send. Idempotent consumer prevents duplicate side effects at the application level when a message is delivered more than once. You typically need both."

## What the Interviewer Is Testing

1. **Do you understand the nuance?** — Candidates who say "just enable exactly-once" without qualification are showing surface-level knowledge
2. **Can you reason about failure modes?** — What happens during crashes, retries, rebalances?
3. **Do you know the practical solution?** — Idempotent consumers are the real answer for most systems
4. **Can you make tradeoffs?** — Transactions have costs. When are they worth it?

## Scaling Discussion

- Transactions reduce throughput because of commit overhead
- At scale, most companies use at-least-once + idempotent consumers rather than transactions
- Transactions are most useful in stream processing pipelines (consume-transform-produce)
- For external systems, design for idempotency from the start

## Common Misconceptions

| Misconception | Reality |
|---|---|
| "enable.idempotence=true gives exactly-once everywhere" | Only prevents producer retry duplicates |
| "Kafka transactions = exactly-once to my database" | Transactions only cover Kafka-to-Kafka operations |
| "At-least-once is unacceptable for financial systems" | Most financial systems use at-least-once + idempotent writes (debit once per transaction ID) |
| "Exactly-once is always better" | It has performance costs; at-least-once + dedup is often more practical |

## How to Explain in an Interview

"For this system, I'd use Kafka's default at-least-once delivery with idempotent consumers. Each event carries a unique `event_id`, and consumers use an upsert pattern — INSERT IF NOT EXISTS — so processing the same event twice has no additional effect. This gives us practical exactly-once semantics without the performance overhead of Kafka transactions. I'd only reach for transactions if I had a consume-transform-produce pipeline where I needed atomic writes across multiple topics within Kafka."
