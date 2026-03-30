# Interview Notes: Compacted Topic State Rebuild

## 60-Second Explanation

> "Log compaction is an alternative retention strategy where Kafka keeps only the latest record per key in a topic, rather than all records within a time window. This turns a topic into a distributed, durable key-value store. The classic use case is CDC -- whenever a row changes in a database, a connector publishes the new row state to a compacted topic keyed by the primary key. Downstream services read the topic from the beginning to build a local materialized view, then keep it updated as new messages arrive. If a service crashes, it just re-reads the compacted topic from scratch -- the replay is fast because compaction has removed all the superseded values."

## 3-Minute Deep Dive

1. **Log compaction vs. time-based retention.** By default, Kafka deletes records older than `retention.ms` (7 days). With `cleanup.policy=compact`, Kafka instead retains the latest value per key indefinitely. The compaction thread runs in the background on each broker, scanning log segments and removing older records that share a key with a newer record. Compaction never removes the current (latest) record for any key.

2. **Compacted topics as materialized views.** A compacted topic is conceptually a changelog: each message represents the latest state for its key. A consumer reading from offset 0 to the end reconstructs the full state table. This is exactly how Kafka Streams implements KTables -- each KTable is backed by a compacted changelog topic. When a Kafka Streams app starts, it replays the changelog to populate its local RocksDB state store.

3. **CDC and Debezium.** Change Data Capture connectors like Debezium publish database row changes to compacted topics. The key is the row's primary key; the value is the full row after the change. Downstream consumers get a real-time, eventually consistent copy of the database. If the source database has 1 million rows but 100 million historical changes, compaction ensures the topic holds only the 1 million current rows.

4. **Tombstones and deletion.** To delete a key from a compacted topic, produce a record with the key and a `null` value. This is called a tombstone. Compaction retains the tombstone for a configurable period (`delete.retention.ms`, default 24 hours) so that consumers that are behind can see the deletion, then eventually removes the tombstone entirely.

5. **State rebuild on startup.** When a new service instance starts, it creates a consumer with `auto.offset.reset=earliest` and reads the entire compacted topic. Because compaction has removed superseded records, the replay is proportional to the number of unique keys, not the total number of writes over time. This is far more efficient than replaying a full event log.

## Common Follow-Up Questions

### "How does log compaction actually work at the broker level?"

Each partition's log is divided into a **clean** portion (already compacted) and a **dirty** portion (not yet compacted). The log cleaner thread periodically scans the dirty portion, builds a map of keys to their latest offsets, then rewrites the log segments keeping only the latest record per key. The `min.cleanable.dirty.ratio` config controls how dirty the log must be before compaction triggers (default 0.5 = 50%). The process is I/O-intensive but runs in the background and does not block producers or consumers.

### "What is the difference between a compacted topic and a KTable?"

A KTable is a Kafka Streams abstraction. Under the hood, a KTable is backed by a compacted changelog topic. The KTable provides a local, queryable view of the topic's state (typically in RocksDB). The compacted topic is the source of truth; the KTable is the materialized, in-process view. You can use compacted topics without Kafka Streams -- just build the dict/map yourself as this example demonstrates.

### "How would you use compacted topics for configuration distribution?"

Publish each config key-value pair to a compacted topic keyed by the config name. Every service instance subscribes and builds a local config map. When a config value changes, publish a new record with the same key. All service instances receive the update and refresh their local cache. New instances get the full current config by reading from the beginning. This avoids polling a config server and provides real-time push updates with Kafka's durability guarantees.

### "What happens if compaction has not run yet?"

The consumer will see all records, including older values for keys that have since been updated. The consumer logic must handle this correctly -- in our case, the "latest wins" overwrite ensures the final state is always correct regardless of whether compaction has run. Compaction is an optimization for storage and rebuild speed, not a correctness requirement.

### "How does this compare to event sourcing?"

| Aspect | Compacted Topic | Event Sourcing |
|--------|----------------|----------------|
| What is stored | Latest state per key | Full event history |
| Rebuild produces | Current snapshot | Current state via event replay |
| Storage growth | Bounded by number of keys | Grows with every event |
| Audit trail | No (overwritten) | Yes (all events preserved) |
| Use case | CDC, config, materialized views | Financial ledgers, audit logs |

You can combine both: publish full events to a regular topic for audit and aggregate/snapshot state to a compacted topic for fast reads.

### "How do you handle schema evolution on a compacted topic?"

Use Schema Registry with a compatibility mode (typically BACKWARD or FULL). Since compacted topics retain records indefinitely, old records written with v1 of the schema may coexist with new records written with v2. Consumers must be able to deserialize both. BACKWARD compatibility ensures that a new consumer can read old data. Schema evolution is especially important for compacted topics because records are never aged out.

## What the Interviewer Is Testing

1. **Compaction mechanics:** Do you understand how `cleanup.policy=compact` differs from `cleanup.policy=delete` and what the broker does under the hood?
2. **KTable concept:** Can you explain that a compacted topic is the changelog behind a KTable and how Kafka Streams uses it?
3. **CDC awareness:** Do you know how Debezium and similar tools use compacted topics for change data capture?
4. **Tombstone handling:** Do you know that null values signal key deletion in compacted topics?
5. **State rebuild:** Can you explain why replaying a compacted topic is efficient and how new service instances bootstrap their state?
6. **Tradeoffs:** Do you understand that compaction trades full event history for bounded storage and faster rebuilds?
