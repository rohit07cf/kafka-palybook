# Mini Kafka Use Cases — Build Plan

## Philosophy

This repo teaches Kafka through 20 small, production-inspired, interview-relevant examples.
Each example is self-contained, runnable, and designed to deeply teach one or two Kafka concepts.

## Phases

### Phase 1: Infrastructure & Foundation
**Goal**: Get Kafka running locally with shared utilities.

| Task | Why |
|------|-----|
| `docker-compose.yml` | Local Kafka + UI with zero config |
| `Makefile` | One-command operations |
| `requirements.txt` | Python dependencies |
| `.env.example` | Config reference |
| `common/config.py` | Centralized broker config |
| `common/logging_utils.py` | Structured logging with partition/offset/key |
| `common/schemas.py` | Pydantic base event schema |
| `common/kafka_admin.py` | Topic create/delete helpers |
| `common/base_producer.py` | Reusable producer with logging |
| `common/base_consumer.py` | Reusable consumer loop with logging |
| `common/utils.py` | Small helpers (retry classification, dedup) |

### Phase 2: Beginner Examples (01-05)
**Goal**: Teach the fundamental Kafka primitives.

| # | Example | Concepts |
|---|---------|----------|
| 01 | Basic Producer → Consumer | Topics, produce, consume, offsets, partitions |
| 02 | Partitioning and Ordering | Keys, partition assignment, per-partition ordering |
| 03 | Consumer Groups and Parallelism | Groups, rebalancing, scaling limits |
| 04 | Replay and Offset Reset | Offset management, earliest/latest, manual commit, replay |
| 05 | Retry Topic + DLQ | Error handling, retry topics, dead letter queues |

**Why this phase exists**: These are the building blocks. Every Kafka interview starts here. You cannot discuss advanced patterns without these fundamentals being rock-solid.

### Phase 3: Intermediate Examples (06-10)
**Goal**: Teach patterns that come up in every system design interview.

| # | Example | Concepts |
|---|---------|----------|
| 06 | Idempotent Consumer | Deduplication, event_id tracking, safe reprocessing |
| 07 | Outbox Pattern | Dual-write problem, transactional outbox, relay |
| 08 | Notification Fanout | Multiple consumer groups, event-driven architecture |
| 09 | Clickstream Aggregation | Streaming analytics, windowed counting |
| 10 | Inventory Updates by Key | Key strategy, per-product ordering, race conditions |

**Why this phase exists**: These are the patterns interviewers expect you to know. "How do you handle duplicates?" and "How do you avoid dual writes?" are top-5 Kafka interview questions.

### Phase 4: Intermediate-Advanced Examples (11-15)
**Goal**: Teach multi-stage pipelines and operational patterns.

| # | Example | Concepts |
|---|---------|----------|
| 11 | Payment Events Pipeline | Multi-consumer pipeline, exactly-once discussion |
| 12 | Metrics / Log Ingestion | Kafka as buffer, high-throughput ingestion |
| 13 | Cache Invalidation Events | Eventual consistency, CDC-lite |
| 14 | Work Queue Style Processing | Kafka vs dedicated queues |
| 15 | Compacted Topic State Rebuild | Log compaction, state materialization |

**Why this phase exists**: These patterns show production maturity. Discussing payment pipelines, cache invalidation, and compaction demonstrates you've built real systems.

### Phase 5: Advanced Examples (16-20)
**Goal**: Teach advanced patterns and operational awareness.

| # | Example | Concepts |
|---|---------|----------|
| 16 | Request-Response over Kafka | Correlation IDs, anti-pattern awareness |
| 17 | Backpressure and Lag | Lag monitoring, scaling, operational debugging |
| 18 | Poison Message Handling | Error isolation, DLQ with context |
| 19 | Exactly-Once / Transactions | Idempotent producer, transactions, EOS semantics |
| 20 | Stream Join / Enrichment | Stateful processing, event enrichment |

**Why this phase exists**: These separate senior candidates from junior. Knowing when NOT to use Kafka (request-response), understanding lag, and explaining exactly-once nuance are staff-level topics.

### Phase 6: Documentation & Testing
**Goal**: Production-quality docs, tests, and interview prep materials.

| Task | Why |
|------|-----|
| Root `README.md` | Repo overview, Kafka primer, how to run |
| `SYSTEM_DESIGN_KAFKA_GUIDE.md` | Interview-focused reference |
| `CLAUDE.md` | Developer guide for extending |
| Unit tests | Validate dedup, retry, partition, outbox logic |
| Integration smoke tests | Verify examples work end-to-end |

## Milestones

1. ✅ `docker-compose up` starts Kafka + UI
2. ✅ Common utilities importable
3. ✅ Examples 01-05 runnable
4. ✅ Examples 06-10 runnable
5. ✅ Examples 11-15 runnable
6. ✅ Examples 16-20 runnable
7. ✅ Tests pass
8. ✅ All docs complete
