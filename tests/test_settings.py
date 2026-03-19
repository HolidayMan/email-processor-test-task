"""Unit tests for settings."""

from pathlib import Path

import pytest

from src.enums import KafkaAutoOffsetReset, LLMProvider
from src.settings import AppSettings


@pytest.mark.unit
def test_settings_parse_connection_fields() -> None:
    """Settings should parse env-style inputs and derived properties."""
    settings = AppSettings(
        _env_file=None,
        POSTGRES_HOST="db",
        POSTGRES_PORT=5433,
        POSTGRES_DB="emails",
        POSTGRES_USER="service",
        POSTGRES_PASSWORD="secret",
        KAFKA_BOOTSTRAP_SERVERS="kafka-1:9092,kafka-2:9092",
        KAFKA_INPUT_TOPIC="input",
        KAFKA_SUMMARY_TOPIC="summary",
        KAFKA_CLASSIFICATION_TOPIC="classification",
        KAFKA_CONSUMER_GROUP="group",
        KAFKA_AUTO_OFFSET_RESET=KafkaAutoOffsetReset.EARLIEST,
        KAFKA_MAX_POLL_RECORDS=5,
        KAFKA_POLL_TIMEOUT_MS=250,
        KAFKA_PUBLISH_TIMEOUT_SECONDS=10,
        KAFKA_TOPIC_PARTITIONS=1,
        BLOB_ROOT="./blobs",
        LLM_PROVIDER=LLMProvider.OPENAI,
        OPENAI_API_KEY="test-key",
        OPENAI_MODEL="gpt-4.1-mini",
        OPENAI_BASE_URL="",
        OPENAI_TIMEOUT_SECONDS=30,
        LOG_LEVEL="INFO",
    )

    assert settings.postgres_url == "postgresql://service:secret@db:5433/emails"
    assert settings.kafka_bootstrap_servers_list == ["kafka-1:9092", "kafka-2:9092"]
    assert settings.blob_root_path == Path("./blobs").resolve()
    assert settings.resolved_openai_base_url is None
