.PHONY: up down logs ui install test lint example topics create-topics lag clean

up:
	docker compose up -d

down:
	docker compose down -v

logs:
	docker compose logs -f kafka

ui:
	@echo "Kafka UI is available at http://localhost:$${KAFKA_UI_PORT:-8080}"

install:
	pip install -r requirements.txt

test:
	pytest tests/ -v

lint:
	@command -v ruff >/dev/null 2>&1 && ruff check . || flake8 .

example:
	@if [ -z "$(N)" ]; then echo "Usage: make example N=01"; exit 1; fi
	python examples/example_$(N).py

topics:
	docker compose exec kafka kafka-topics --bootstrap-server localhost:9092 --list

create-topics:
	@echo "Creating example topics..."
	docker compose exec kafka kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists --topic example-basic --partitions 3 --replication-factor 1
	docker compose exec kafka kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists --topic example-json --partitions 3 --replication-factor 1
	docker compose exec kafka kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists --topic example-partitioned --partitions 6 --replication-factor 1
	@echo "Done."

lag:
	docker compose exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --all-groups --describe

clean:
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	find . -type f -name "*.pyc" -delete 2>/dev/null || true
	find . -type d -name ".pytest_cache" -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name "*.egg-info" -exec rm -rf {} + 2>/dev/null || true
