"""Kafka admin operations using confluent_kafka AdminClient."""

from __future__ import annotations

from confluent_kafka.admin import AdminClient, NewTopic

from common.config import BOOTSTRAP_SERVERS
from common.logging_utils import log_error, log_info


def _get_admin_client() -> AdminClient:
    """Create and return an AdminClient instance."""
    return AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})


def create_topic(
    name: str,
    num_partitions: int = 3,
    replication_factor: int = 1,
    config: dict[str, str] | None = None,
) -> bool:
    """Create a Kafka topic. Returns True on success, False on failure."""
    admin = _get_admin_client()
    new_topic = NewTopic(
        name,
        num_partitions=num_partitions,
        replication_factor=replication_factor,
        config=config or {},
    )
    futures = admin.create_topics([new_topic])
    for topic, future in futures.items():
        try:
            future.result()  # block until complete
            log_info(f"Topic '{topic}' created (partitions={num_partitions}, rf={replication_factor})")
            return True
        except Exception as exc:
            log_error(f"Failed to create topic '{topic}'", exc)
            return False
    return False


def delete_topic(name: str) -> bool:
    """Delete a Kafka topic. Returns True on success, False on failure."""
    admin = _get_admin_client()
    futures = admin.delete_topics([name])
    for topic, future in futures.items():
        try:
            future.result()
            log_info(f"Topic '{topic}' deleted")
            return True
        except Exception as exc:
            log_error(f"Failed to delete topic '{topic}'", exc)
            return False
    return False


def list_topics() -> list[str]:
    """Return a sorted list of topic names in the cluster."""
    admin = _get_admin_client()
    metadata = admin.list_topics(timeout=10)
    return sorted(metadata.topics.keys())


def topic_exists(name: str) -> bool:
    """Check whether a topic exists in the cluster."""
    return name in list_topics()
