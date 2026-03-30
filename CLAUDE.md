# Kafka Playbook

## Build

```bash
docker compose up -d && pip install -r requirements.txt
```

## Run

```bash
make example N=01
```

Runs the example script at `examples/example_01.py`. Replace `01` with any example number.

## Test

```bash
make test
```

Runs `pytest tests/ -v`.

## Architecture Decisions

- **KRaft mode (no Zookeeper):** The Kafka broker runs in KRaft combined mode (broker + controller in a single node). This removes the Zookeeper dependency, simplifies the docker-compose stack, and reflects the direction Kafka is heading (Zookeeper is deprecated as of Kafka 3.5+).
- **confluent-kafka Python client:** Uses the librdkafka-based `confluent-kafka` package rather than `kafka-python`. It is actively maintained, performant, and supports the full Kafka protocol including transactions and admin APIs.
- **Pydantic for message schemas:** Message payloads are modeled as Pydantic v2 models. This gives automatic validation, serialization to/from JSON, and self-documenting schemas for every message type.
- **Single broker:** One broker is sufficient for learning and local development. Replication factor is set to 1 throughout.
- **No Schema Registry:** Kept out intentionally to reduce resource usage and complexity. Pydantic handles schema validation on the application side.
- **rich for console output:** Provides readable, color-coded logs and tables in the terminal without heavy dependencies.

## How to Add New Examples

1. Create a new file in `examples/` named `example_NN.py` (zero-padded number).
2. If the example needs a new topic, add a `kafka-topics --create` line to the `create-topics` target in the Makefile.
3. Use `python-dotenv` to load `.env` for broker connection settings.
4. Define Pydantic models for any message payloads.
5. Run with `make example N=NN`.

## Assumptions and Tradeoffs

- The stack is designed for **local development and learning only** -- not production use. Single broker, no TLS, no auth.
- Kafka is exposed on `localhost:9092` for host-side Python scripts and on `kafka:29092` for inter-container communication (e.g., kafka-ui).
- `docker compose down -v` destroys all topic data (volumes are removed). This is intentional for a scratch-pad environment.
- No pinning of `kafka-ui` image version (`latest` tag). Acceptable for a dev tool but would not be appropriate in CI.
- `.env.example` is committed; `.env` should be copied from it and is gitignored.
