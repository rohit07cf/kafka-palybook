# Example 03: Consumer Groups and Parallelism

## Overview

This example demonstrates how Kafka consumer groups enable parallel processing
of messages across multiple workers. A producer sends task events to a topic
with 4 partitions, and multiple consumer workers in the same group divide the
partitions among themselves automatically.

## Architecture

```mermaid
graph LR
    P[Producer] -->|task events| T[task-events topic]

    subgraph "task-events (4 partitions)"
        T0[Partition 0]
        T1[Partition 1]
        T2[Partition 2]
        T3[Partition 3]
    end

    subgraph "Consumer Group: task-workers"
        W1[worker-1]
        W2[worker-2]
    end

    T --> T0
    T --> T1
    T --> T2
    T --> T3

    T0 --> W1
    T1 --> W1
    T2 --> W2
    T3 --> W2
```

With 2 workers and 4 partitions, each worker gets 2 partitions. If a third
worker joins, the group **rebalances** and redistributes partitions (e.g.,
2-1-1). If a fourth worker joins, each gets exactly 1 partition. A fifth worker
would sit **idle** because there are no remaining partitions to assign.

## Key Concepts

### One Partition Per Consumer (Within a Group)

Each partition in a topic is assigned to exactly one consumer within a consumer
group. This is how Kafka guarantees that messages in a partition are processed
in order by a single consumer.

### Scaling Limit = Number of Partitions

The maximum parallelism for a consumer group equals the number of partitions on
the topic. Extra consumers beyond the partition count are idle -- they serve as
standby members that only activate if another consumer fails.

### Rebalancing

When a consumer joins or leaves a group, Kafka triggers a **rebalance**. During
rebalancing:

- Partition assignments are redistributed among the remaining consumers.
- Consumers pause processing briefly while the rebalance protocol completes.
- After rebalancing, each consumer picks up from the last committed offset of
  its newly assigned partitions.

Frequent rebalances (e.g., from unstable consumers) can hurt throughput. This is
why connection stability and appropriate `session.timeout.ms` settings matter.

### Idle Consumers

If you have more consumers than partitions, the extra consumers receive no
partitions and do no work. They act as hot standbys: if an active consumer
crashes, the idle consumer picks up its partitions on the next rebalance.

## How to Run

### 1. Start Kafka

```bash
docker compose up -d
```

### 2. Produce Task Events

```bash
python examples/03_consumer_groups_and_parallelism/producer.py
```

This creates the `task-events` topic with 4 partitions and sends 20 task events.

### 3. Start Consumer Workers

Open **two or three separate terminals** and run a worker in each:

**Terminal 1:**
```bash
python examples/03_consumer_groups_and_parallelism/consumer.py --worker-id worker-1
```

**Terminal 2:**
```bash
python examples/03_consumer_groups_and_parallelism/consumer.py --worker-id worker-2
```

**Terminal 3 (optional):**
```bash
python examples/03_consumer_groups_and_parallelism/consumer.py --worker-id worker-3
```

### 4. Observe Partition Distribution

Each worker logs which partitions it has been assigned. With 2 workers you
should see each handling 2 partitions. Adding a third triggers a rebalance and
the partitions are redistributed.

Press `Ctrl+C` in any terminal to stop a worker and observe how the remaining
workers pick up the freed partitions.

## What to Watch For

- **Partition assignment messages** -- each worker logs its assigned partitions
  on start and after every rebalance.
- **Message distribution** -- messages are spread across workers based on
  partition assignment, not round-robin.
- **Rebalance events** -- starting or stopping a worker triggers a rebalance
  visible in all active workers.
- **Key-based routing** -- messages with the same key always land on the same
  partition (and therefore the same worker within a group).

## Configuration

| Setting | Value | Purpose |
|---------|-------|---------|
| Topic | `task-events` | Target topic for task events |
| Partitions | 4 | Controls max parallelism |
| Group ID | `task-workers` | Shared group for all workers |
| Auto commit | `false` | Manual commit after processing |
| Offset reset | `earliest` | New groups start from beginning |
