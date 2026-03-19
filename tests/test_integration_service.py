"""Integration tests for the full email processing flow."""

import json
from types import SimpleNamespace

import psycopg2
import pytest
from kafka import KafkaConsumer

from src.enums import ClassificationLabel, KafkaAutoOffsetReset, LLMProvider
from src.kafka_consumer import KafkaConsumerRunner, KafkaResultPublisher, build_kafka_consumer, build_kafka_producer
from src.llm import LLMClient
from src.models import AIProcessingResult, EmailMessage
from src.processing import EmailProcessor
from src.repository import EmailProcessingRepository
from src.service import EmailProcessingService
from src.settings import AppSettings
from src.storage import LocalBlobStorage


class StubLLMClient(LLMClient):
    """Deterministic LLM stub for integration tests."""

    def __init__(self, result: AIProcessingResult | None = None, error: Exception | None = None) -> None:
        """Initialize the stub."""
        self._result = result or AIProcessingResult(
            classification=ClassificationLabel.NOTIFICATION,
            summary="Stub summary.",
        )
        self._error = error

    def analyze_email(self, email: EmailMessage, body: str) -> AIProcessingResult:
        """Return a result or raise an error."""
        _ = (email, body)
        if self._error is not None:
            raise self._error
        return self._result


def build_settings(
    postgres_params: dict[str, str | int],
    kafka_bootstrap: str,
    topics: dict[str, str],
    blob_root: str,
) -> AppSettings:
    """Create app settings for integration tests."""
    return AppSettings(
        _env_file=None,
        POSTGRES_HOST=postgres_params["host"],
        POSTGRES_PORT=postgres_params["port"],
        POSTGRES_DB=postgres_params["db"],
        POSTGRES_USER=postgres_params["user"],
        POSTGRES_PASSWORD=postgres_params["password"],
        KAFKA_BOOTSTRAP_SERVERS=kafka_bootstrap,
        KAFKA_INPUT_TOPIC=topics["input"],
        KAFKA_SUMMARY_TOPIC=topics["summary"],
        KAFKA_CLASSIFICATION_TOPIC=topics["classification"],
        KAFKA_CONSUMER_GROUP=f"group-{topics['input']}",
        KAFKA_AUTO_OFFSET_RESET=KafkaAutoOffsetReset.EARLIEST,
        KAFKA_MAX_POLL_RECORDS=10,
        KAFKA_POLL_TIMEOUT_MS=10_000,
        KAFKA_PUBLISH_TIMEOUT_SECONDS=10,
        KAFKA_TOPIC_PARTITIONS=1,
        BLOB_ROOT=blob_root,
        LLM_PROVIDER=LLMProvider.OPENAI,
        OPENAI_API_KEY="test-key",
        OPENAI_MODEL="gpt-4.1-mini",
        OPENAI_BASE_URL="",
        OPENAI_TIMEOUT_SECONDS=30,
        LOG_LEVEL="INFO",
    )


def read_topic_messages(kafka_bootstrap: str, topic: str) -> list[dict[str, str]]:
    """Read all currently available messages from a Kafka topic."""
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=kafka_bootstrap,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=5000,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    )
    try:
        return [message.value for message in consumer]
    finally:
        consumer.close()


@pytest.mark.integration
def test_service_processes_message_end_to_end(
    postgres_url: str,
    postgres_params: dict[str, str | int],
    kafka_bootstrap: str,
    create_topics,
    clean_db,
    tmp_path,
) -> None:
    """Service should store and publish a successful processing result."""
    _ = clean_db
    topics = create_topics()
    blobs_root = tmp_path / "blobs"
    email_dir = blobs_root / "emails"
    email_dir.mkdir(parents=True)
    (email_dir / "report.txt").write_text("Please review the attached numbers before Friday.", encoding="utf-8")
    settings = build_settings(postgres_params, kafka_bootstrap, topics, str(blobs_root))

    input_producer = build_kafka_producer(settings)
    output_producer = build_kafka_producer(settings)
    consumer = build_kafka_consumer(settings)
    connection = psycopg2.connect(postgres_url)
    connection.autocommit = False

    try:
        input_producer.send(
            settings.KAFKA_INPUT_TOPIC,
            key="test-message",
            value={
                "recipients": ["finance@example.com"],
                "subject": "Quarterly report",
                "body_path": "emails/report.txt",
            },
        )
        input_producer.flush()

        repository = EmailProcessingRepository(connection)
        processor = EmailProcessor(LocalBlobStorage(settings.blob_root_path), StubLLMClient())
        publisher = KafkaResultPublisher(
            producer=output_producer,
            summary_topic=settings.KAFKA_SUMMARY_TOPIC,
            classification_topic=settings.KAFKA_CLASSIFICATION_TOPIC,
            publish_timeout_seconds=settings.KAFKA_PUBLISH_TIMEOUT_SECONDS,
        )
        service = EmailProcessingService(repository=repository, processor=processor, publisher=publisher)
        runner = KafkaConsumerRunner(
            consumer=consumer,
            service=service,
            poll_timeout_ms=settings.KAFKA_POLL_TIMEOUT_MS,
        )

        assert runner.process_batch() == 1

        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT classification, summary, status, recipients, subject, body_path
                FROM email_processing_results
                """
            )
            row = cursor.fetchone()

        assert row == (
            "notification",
            "Stub summary.",
            "completed",
            ["finance@example.com"],
            "Quarterly report",
            "emails/report.txt",
        )

        summary_messages = read_topic_messages(kafka_bootstrap, settings.KAFKA_SUMMARY_TOPIC)
        classification_messages = read_topic_messages(kafka_bootstrap, settings.KAFKA_CLASSIFICATION_TOPIC)

        assert len(summary_messages) == 1
        assert summary_messages[0]["summary"] == "Stub summary."
        assert len(classification_messages) == 1
        assert classification_messages[0]["classification"] == "notification"
    finally:
        consumer.close()
        input_producer.close()
        output_producer.close()
        connection.close()


@pytest.mark.integration
def test_service_persists_failure_without_publishing_messages(
    postgres_url: str,
    postgres_params: dict[str, str | int],
    kafka_bootstrap: str,
    create_topics,
    clean_db,
    tmp_path,
) -> None:
    """Service should persist a failure row and skip outbound publishing."""
    _ = clean_db
    topics = create_topics()
    blobs_root = tmp_path / "blobs"
    email_dir = blobs_root / "emails"
    email_dir.mkdir(parents=True)
    (email_dir / "report.txt").write_text("This message will fail AI processing.", encoding="utf-8")
    settings = build_settings(postgres_params, kafka_bootstrap, topics, str(blobs_root))

    input_producer = build_kafka_producer(settings)
    output_producer = build_kafka_producer(settings)
    consumer = build_kafka_consumer(settings)
    connection = psycopg2.connect(postgres_url)
    connection.autocommit = False

    try:
        input_producer.send(
            settings.KAFKA_INPUT_TOPIC,
            key="test-message",
            value={
                "recipients": ["alerts@example.com"],
                "subject": "Failure case",
                "body_path": "emails/report.txt",
            },
        )
        input_producer.flush()

        repository = EmailProcessingRepository(connection)
        processor = EmailProcessor(
            LocalBlobStorage(settings.blob_root_path),
            StubLLMClient(error=RuntimeError("Mocked LLM failure")),
        )
        publisher = KafkaResultPublisher(
            producer=output_producer,
            summary_topic=settings.KAFKA_SUMMARY_TOPIC,
            classification_topic=settings.KAFKA_CLASSIFICATION_TOPIC,
            publish_timeout_seconds=settings.KAFKA_PUBLISH_TIMEOUT_SECONDS,
        )
        service = EmailProcessingService(repository=repository, processor=processor, publisher=publisher)
        runner = KafkaConsumerRunner(
            consumer=consumer,
            service=service,
            poll_timeout_ms=settings.KAFKA_POLL_TIMEOUT_MS,
        )

        assert runner.process_batch() == 1

        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT status, error, classification, summary
                FROM email_processing_results
                """
            )
            row = cursor.fetchone()

        assert row == ("failed", "Mocked LLM failure", None, None)
        assert read_topic_messages(kafka_bootstrap, settings.KAFKA_SUMMARY_TOPIC) == []
        assert read_topic_messages(kafka_bootstrap, settings.KAFKA_CLASSIFICATION_TOPIC) == []
    finally:
        consumer.close()
        input_producer.close()
        output_producer.close()
        connection.close()
