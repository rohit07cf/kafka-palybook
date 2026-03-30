# Example 04 -- Replay and Offset Reset

## Goal

Demonstrate one of Kafka's most powerful features: the ability to **replay**
previously consumed events.  Traditional message queues delete a message once a
consumer acknowledges it.  Kafka retains messages for a configurable period
(or indefinitely with compacted topics), allowing consumers to re-read history
at will.

This example covers:

* **Auto-commit vs manual-commit** semantics and their trade-offs.
* **`auto.offset.reset`** behaviour (`earliest` vs `latest`).
* **Replaying events** by resetting offsets or using a fresh consumer group.
* **Retention policies** and how they affect replay windows.

---

## Architecture

```mermaid
flowchart LR
    P[producer.py] -->|15 events| T[[replay-events\n2 partitions]]

    subgraph "Normal consumption"
        T --> C1[consumer.py\ngroup: replay-consumer-group]
    end

    subgraph "Replay / reprocessing"
        T --> R1[replay_consumer.py\ngroup: replay-reprocess-group\nauto.offset.reset=earliest]
    end

    style T fill:#f5f5f5,stroke:#333
```

### Offset positions

```mermaid
graph LR
    subgraph "Partition 0"
        direction LR
        O0["offset 0"] --> O1["offset 1"] --> O2["offset 2"] --> O3["offset 3"] --> O4["..."]
    end

    CO["committed\noffset ▼"]
    CO -.-> O2

    LEO["log-end\noffset ▼"]
    LEO -.-> O4
```

When a consumer starts:

| `auto.offset.reset` | Behaviour |
|----------------------|-----------|
| `earliest`           | Start from offset 0 (beginning of retained data) |
| `latest`             | Start from the log-end offset (only new messages) |

---

## Auto-commit vs Manual Commit

| Aspect | Auto-commit (`enable.auto.commit=true`) | Manual commit |
|--------|----------------------------------------|---------------|
| **When offsets are stored** | Periodically (default every 5 s) | After your code explicitly calls `commit()` |
| **At-least-once guarantee** | No -- crashes between auto-commit intervals can skip messages | Yes -- commit only after successful processing |
| **Duplicate risk** | Lower (but silent data loss risk) | Higher (reprocessing on crash before commit) |
| **Complexity** | Simpler code | Slightly more code, much safer |

**This example uses manual commit** (the default in our `BaseConsumer`).

---

## Replaying Events

### Why replay?

1. **Bug fix** -- A consumer had a bug that corrupted derived data.  After
   fixing the code, replay the source events to rebuild correct state.
2. **Backfill** -- A new downstream service needs the full event history to
   build its materialised view.
3. **Auditing / debugging** -- Re-read events to understand what happened.

### How to replay

| Technique | How | When to use |
|-----------|-----|-------------|
| **New consumer group** | Start a consumer with a *different* `group.id` and `auto.offset.reset=earliest` | Quick replay without disturbing the existing consumer's offsets |
| **`assign()` + `seek()`** | Manually assign partitions and seek to a specific offset or timestamp | Surgical replay of a specific partition range |
| **Reset offsets via CLI** | `kafka-consumer-groups.sh --reset-offsets` | Ops-driven replay of an existing group |

`replay_consumer.py` demonstrates the first approach (new group) and also
shows how `assign()` + `seek()` works.

---

## Retention

Kafka retains messages according to **retention policies** set on the topic:

| Setting | Default | Effect |
|---------|---------|--------|
| `retention.ms` | 604 800 000 (7 days) | Messages older than this are eligible for deletion |
| `retention.bytes` | -1 (unlimited) | Max bytes per partition before old segments are deleted |
| `cleanup.policy` | `delete` | `delete` removes old segments; `compact` keeps latest value per key |

Replay is only possible for events **within the retention window**.

---

## Files

| File | Purpose |
|------|---------|
| `producer.py` | Creates the `replay-events` topic (2 partitions) and sends 15 timestamped events |
| `consumer.py` | Normal consumer with manual commit (`replay-consumer-group`) |
| `replay_consumer.py` | Replay consumer using a fresh group (`replay-reprocess-group`) and `assign()`/`seek()` demo |
| `interview_notes.md` | Key talking points for interviews |

---

## Running

```bash
# 1. Produce 15 events
python examples/04_replay_and_offset_reset/producer.py

# 2. Consume normally (reads all 15, commits offsets)
python examples/04_replay_and_offset_reset/consumer.py

# 3. Run the replay consumer -- reads all 15 again from the beginning
python examples/04_replay_and_offset_reset/replay_consumer.py
```

Press **Ctrl+C** to stop the consumers.

---

## Key Takeaways

* Kafka is a **durable log**, not a transient queue -- consumers can always go
  back and re-read within the retention window.
* **Manual commit** gives at-least-once semantics; combine with idempotent
  processing for exactly-once behaviour (see Example 06).
* A fresh consumer group with `auto.offset.reset=earliest` is the simplest
  way to replay all retained events.
* `assign()` + `seek()` enables fine-grained control over which offsets to
  read from.
