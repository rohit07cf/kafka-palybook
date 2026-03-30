# Interview Notes: Async Notification Fan-Out

## 60-Second Explanation

> "This example demonstrates the fan-out pattern in Kafka. A single topic `user-registrations` receives registration events, and three independent services -- email, analytics, and CRM -- each consume with their own **consumer group**. Because Kafka tracks committed offsets per group, every group receives every message independently. The email service can throttle sends, the analytics service can batch writes, and the CRM service can retry on external API failures -- none of them interfere with each other. This is the broadcast pattern: one producer, one topic, multiple consumer groups, each getting a full copy of the event stream."

## 3-Minute Deep Dive

1. **Fan-out via consumer groups.** When multiple consumer groups subscribe to the same topic, Kafka delivers every message to each group independently. This is fundamentally different from consumers within the same group, where partitions are divided among members. Here, each group gets all 3 partitions assigned to its single consumer, so each group sees all 8 events.

2. **Independent offset tracking.** Kafka stores committed offsets per (group, topic, partition) tuple. The email service might be at offset 5 while the CRM service is still at offset 2. Neither blocks the other. This is how Kafka naturally supports eventual consistency across services -- all services converge to the same state, but not at the same time.

3. **Independent processing rates.** The analytics consumer processes in 50ms per event, the email consumer in 100ms, and the CRM consumer in 200ms. In a production setting this disparity is much larger. Kafka absorbs this naturally because each consumer pulls at its own pace. Consumer lag (the gap between latest produced offset and a group's committed offset) is the key metric to monitor per group.

4. **Independent failure domains.** If the CRM service crashes, the email and analytics services continue unaffected. When the CRM service restarts, it resumes from its last committed offset and catches up. No events are lost because Kafka retains them according to the topic's retention policy.

5. **Decoupled producer.** The producer publishes to the topic and does not know how many consumer groups exist or what they do. Adding a fourth service (e.g., fraud detection) requires zero producer changes -- just deploy a new consumer with a new group ID.

## Common Follow-Up Questions

### "Why not use HTTP webhooks for fan-out?"

HTTP webhooks tightly couple the producer to every consumer. The producer must know every endpoint, handle retries for each, manage timeouts, and deal with partial failures (webhook A succeeds, B fails). With Kafka, the producer writes once and the message is durably stored. Each consumer retries independently by re-reading from its committed offset. Adding or removing consumers requires no producer changes. You also get replay for free -- reset a consumer group's offset to reprocess historical data.

### "How is this different from consumers in the same group?"

Consumers in the **same group** divide partitions among themselves -- each message is delivered to exactly one consumer in the group. This is the competing-consumers pattern for parallel processing. Consumers in **different groups** each get every message -- this is the fan-out/broadcast pattern. In this example, each service uses a separate group ID so all three receive all events.

### "What about eventual consistency?"

All three services will eventually process every event, but they do so at different rates. At any point in time, one service might be ahead of another. This is eventual consistency in practice. If your system requires that all three services process an event before some action can proceed, you need a saga or orchestration layer -- but that is rarely needed for notification-style fan-out.

### "How would you add a new downstream service?"

Deploy a new service with a new consumer group ID, configured with `auto.offset.reset=earliest` to start from the beginning of the topic. It will read all retained events and catch up to the present. No changes to the producer, no changes to existing consumers, no redeployment of anything else.

### "What if one service needs to reprocess all events?"

Reset that group's offsets to the earliest available offset using `kafka-consumer-groups.sh --reset-offsets --to-earliest`. Only that group reprocesses; the other groups are unaffected. This is a major advantage over HTTP webhooks, where historical replay is not possible without a separate event store.

### "How do you monitor fan-out health?"

Monitor **consumer lag per group**. Each group has its own lag metric (latest offset minus committed offset per partition). Rising lag in one group indicates that service is falling behind. Tools: `kafka-consumer-groups.sh --describe`, Burrow, Prometheus with JMX exporters, or Confluent Control Center. Alert on sustained lag growth, not momentary spikes.

### "What about message ordering across services?"

Ordering is guaranteed within a partition, and using `user_id` as the key ensures all events for a user go to the same partition. However, ordering across services is not guaranteed -- the email service might process user A's event before the CRM service processes it. If cross-service ordering matters, you need a coordination mechanism (saga, two-phase commit), but for independent notifications this is not a concern.

## What the Interviewer Is Testing

1. **Fan-out pattern:** Do you know that different consumer groups are independent readers and each receives every message?
2. **Consumer group mechanics:** Can you clearly distinguish between consumers in the same group (competing) vs. different groups (broadcast)?
3. **Decoupling intuition:** Do you understand that the producer should not know about consumers, and that adding new consumers is a deployment-only change?
4. **Failure reasoning:** Can you explain that one service's failure does not cascade to others, and that Kafka's retention enables recovery?
5. **Eventual consistency:** Do you proactively mention that services converge to the same state at different rates, and that this is acceptable for notification workloads?
6. **HTTP vs. Kafka tradeoff:** Can you articulate when Kafka fan-out is preferable to webhooks (durability, replay, decoupling) and when HTTP might be simpler (low fan-out, synchronous requirements)?
