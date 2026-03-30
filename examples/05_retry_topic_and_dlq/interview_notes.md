# Interview Notes: Retry Topics and Dead-Letter Queues

## Core Concept

When a consumer cannot process a message, it must decide: **retry or discard?**
A retry topic gives transient failures another chance. A dead-letter queue (DLQ)
captures messages that can never succeed, preventing them from blocking the
pipeline while preserving them for diagnosis and replay.

---

## Key Points to Articulate

### 1. Why a DLQ Matters

"Without a DLQ, a poison message -- one that always fails processing -- blocks
the entire partition. The consumer retries forever or crashes, and every message
behind it is stuck. A DLQ lets us move the bad message aside, commit the offset,
and keep consuming. The operations team can inspect the DLQ later, fix the root
cause, and replay the messages."

### 2. Transient vs. Permanent Failure Classification

"Not all errors deserve a retry. Transient errors -- network timeouts, temporary
service unavailability, rate limiting -- are worth retrying because the same
message is likely to succeed later. Permanent errors -- invalid data, business
rule violations, schema mismatches -- will never succeed no matter how many times
we retry. Misclassifying a permanent error as transient wastes resources and
delays the message's arrival in the DLQ."

**Follow-up trap:** "What if you are unsure whether an error is transient?"
Answer: Default to treating unknown errors as permanent and routing to the DLQ.
It is safer to inspect and replay than to retry infinitely. You can always
refine classification later once you understand the failure mode.

### 3. Retry with Exponential Backoff

"We use a separate retry topic rather than retrying in-place because in-place
retries block the partition. The retry consumer applies exponential backoff --
base delay times 2 to the power of the attempt number -- so each successive
retry waits longer. This prevents hammering a recovering downstream service.
Adding jitter (a small random component) avoids a thundering herd when many
messages fail at the same time."

**Concrete example:** "With a base delay of 1 second and max 3 retries, the
waits are approximately 1s, 2s, 4s. With jitter, they might be 0.8s, 2.3s,
4.1s."

### 4. The Poison Message Pattern

"A poison message is one that deterministically crashes or fails the consumer.
Without proper handling, it creates an infinite loop: consume, fail, rebalance,
consume the same message, fail again. The solution is to cap retries with a
counter (tracked in message headers) and route to the DLQ once the cap is
reached. This is sometimes called the 'circuit breaker' for message processing."

### 5. Not Blocking the Partition

"The key insight is that the main consumer should never pause on a single message.
When it encounters a failure, it produces to the retry or DLQ topic and commits
the original offset immediately. The failed message is now someone else's problem
(the retry consumer or the DLQ consumer). The main consumer moves on to the next
message in the partition."

### 6. Monitoring DLQ Depth

"A DLQ is not a fire-and-forget bin. In production, we monitor the DLQ topic's
consumer lag (or message count). A spike in DLQ depth means something systemic
is wrong -- maybe a downstream service changed its API, a schema evolved
incompatibly, or a deployment introduced a bug. We set alerts on DLQ depth and
treat a growing DLQ as a P1 incident."

---

## Common Interview Questions

**Q: Why not just retry in the consumer loop instead of using a separate topic?**
A: Retrying in the consumer loop blocks the partition. No other messages on that
partition are processed while you wait for the backoff timer. A separate retry
topic decouples the retry delay from consumption progress. It also lets you
scale the retry consumer independently and apply different SLAs.

**Q: How do you track how many times a message has been retried?**
A: We use Kafka message headers. Each time a message is routed to the retry
topic, we set or increment a `retry_count` header. Headers are metadata
attached to the message that do not require schema changes. The retry consumer
reads this header to decide whether to re-publish or route to the DLQ.

**Q: What happens to messages in the DLQ?**
A: They sit in the DLQ topic until someone acts on them. Typically an operations
team reviews them via a dashboard or alerting system. Once the root cause is
fixed (e.g., a bug is patched, a downstream service is restored), the DLQ
messages can be replayed by re-publishing them to the main topic. Some teams
build a DLQ replay tool for this purpose.

**Q: How do you prevent the retry consumer from overwhelming the main topic?**
A: Exponential backoff with jitter spreads out the retries over time. A max
retry limit (e.g., 3 attempts) caps the total number of re-publications.
Together, these ensure that even a large batch of failures does not flood the
main topic.

**Q: Can a message be processed more than once because of the retry flow?**
A: Yes. If the main consumer crashes after producing to the retry topic but
before committing the offset, the original message will be redelivered. This
is inherent in at-least-once semantics. The handler should be idempotent, or
you should use deduplication (e.g., tracking processed event IDs) to handle
duplicates safely.

**Q: How would you design a multi-level retry system?**
A: Use multiple retry topics with increasing delays: `topic.retry-1` (1 min),
`topic.retry-2` (10 min), `topic.retry-3` (1 hour). Each level consumes from
its topic, waits the appropriate delay, and either re-publishes to the main
topic or promotes to the next retry level. After the last level, the message
goes to the DLQ. This gives transient issues more time to resolve.

---

## Red Flags in Interviews

- Ignoring the failure path entirely -- only discussing the happy path.
- Retrying in a loop inside the consumer without mentioning partition blocking.
- No mention of retry limits, leading to infinite retry loops.
- Treating the DLQ as a garbage bin with no monitoring or replay strategy.
- Not distinguishing between transient and permanent errors.
- Forgetting that the retry/DLQ pattern adds at-least-once duplication risk.
- Using a database instead of Kafka headers for retry count (over-engineering
  for simple cases).
