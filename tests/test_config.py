"""Tests for common/config.py — configuration helpers."""

import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from common.config import get_producer_config, get_consumer_config


class TestProducerConfig:
    def test_has_bootstrap_servers(self):
        config = get_producer_config()
        assert "bootstrap.servers" in config

    def test_has_client_id(self):
        config = get_producer_config()
        assert "client.id" in config

    def test_overrides_applied(self):
        config = get_producer_config({"acks": "all", "retries": "3"})
        assert config["acks"] == "all"
        assert config["retries"] == "3"

    def test_override_replaces_defaults(self):
        config = get_producer_config({"client.id": "my-producer"})
        assert config["client.id"] == "my-producer"


class TestConsumerConfig:
    def test_has_bootstrap_servers(self):
        config = get_consumer_config("test-group")
        assert "bootstrap.servers" in config

    def test_has_group_id(self):
        config = get_consumer_config("test-group")
        assert config["group.id"] == "test-group"

    def test_manual_commit_by_default(self):
        config = get_consumer_config("test-group")
        assert config["enable.auto.commit"] == "false"

    def test_earliest_offset_by_default(self):
        config = get_consumer_config("test-group")
        assert config["auto.offset.reset"] == "earliest"

    def test_overrides_applied(self):
        config = get_consumer_config(
            "test-group",
            {"enable.auto.commit": "true", "max.poll.interval.ms": "30000"},
        )
        assert config["enable.auto.commit"] == "true"
        assert config["max.poll.interval.ms"] == "30000"
