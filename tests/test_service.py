"""Unit tests for the application service."""

from datetime import UTC, datetime

import pytest
from psycopg2 import errors

from src.enums import ClassificationLabel, ProcessingStatus
from src.models import AIProcessingResult, ConsumedKafkaMessage, EmailMessage, SourceMetadata, StoredEmailResult
from src.service import EmailProcessingService, ResultPublisher


def build_pending_record() -> StoredEmailResult:
    """Create a stored row waiting for Kafka publishing."""
    now = datetime.now(UTC)
    return StoredEmailResult(
        source_topic="input",
        source_partition=0,
        source_offset=1,
        recipients=["user@example.com"],
        subject="Subject",
        body_path="emails/body.txt",
        classification=ClassificationLabel.IMPORTANT,
        summary="Done.",
        status=ProcessingStatus.PENDING_PUBLISH,
        error=None,
        processed_at=now,
        created_at=now,
        updated_at=now,
    )


def build_completed_record() -> StoredEmailResult:
    """Create a fully completed stored record for tests."""
    now = datetime.now(UTC)
    return StoredEmailResult(
        source_topic="input",
        source_partition=0,
        source_offset=1,
        recipients=["user@example.com"],
        subject="Subject",
        body_path="emails/body.txt",
        classification=ClassificationLabel.IMPORTANT,
        summary="Done.",
        status=ProcessingStatus.COMPLETED,
        error=None,
        processed_at=now,
        created_at=now,
        updated_at=now,
    )


def build_failed_record() -> StoredEmailResult:
    """Create a failed stored record for tests."""
    now = datetime.now(UTC)
    return StoredEmailResult(
        source_topic="input",
        source_partition=0,
        source_offset=1,
        recipients=["user@example.com"],
        subject="Subject",
        body_path="emails/body.txt",
        classification=None,
        summary=None,
        status=ProcessingStatus.FAILED,
        error="boom",
        processed_at=now,
        created_at=now,
        updated_at=now,
    )


class FakeProcessor:
    """Configurable processor stub."""

    def __init__(self, result: AIProcessingResult | None = None, error: Exception | None = None) -> None:
        """Initialize the processor."""
        self._result = result or AIProcessingResult(
            classification=ClassificationLabel.IMPORTANT,
            summary="Done.",
        )
        self._error = error
        self.calls: list[EmailMessage] = []

    def process(self, email: EmailMessage) -> AIProcessingResult:
        """Return a result or raise an error."""
        self.calls.append(email)
        if self._error is not None:
            raise self._error
        return self._result


class FakeRepository:
    """Configurable repository stub."""

    def __init__(self) -> None:
        """Initialize repository state."""
        self.existing: StoredEmailResult | None = None
        self.existing_responses: list[StoredEmailResult | None] | None = None
        self.saved_processed: list[tuple[SourceMetadata, EmailMessage, AIProcessingResult]] = []
        self.saved_failed: list[tuple[SourceMetadata, EmailMessage | None, str]] = []
        self.processed_result: StoredEmailResult = build_pending_record()
        self.completed_result: StoredEmailResult = build_completed_record()
        self.failed_result: StoredEmailResult = build_failed_record()
        self.processed_error: Exception | None = None
        self.failed_error: Exception | None = None
        self.completed_calls: list[SourceMetadata] = []

    def get_by_source(self, metadata: SourceMetadata) -> StoredEmailResult | None:
        """Return an existing row if configured."""
        _ = metadata
        if self.existing_responses is not None:
            return self.existing_responses.pop(0)
        return self.existing

    def save_processed(
        self,
        metadata: SourceMetadata,
        email: EmailMessage,
        result: AIProcessingResult,
    ) -> StoredEmailResult:
        """Save a processed row or raise."""
        self.saved_processed.append((metadata, email, result))
        if self.processed_error is not None:
            raise self.processed_error
        return self.processed_result

    def save_failed(
        self,
        metadata: SourceMetadata,
        email: EmailMessage | None,
        error: str,
    ) -> StoredEmailResult:
        """Save a failed row or raise."""
        self.saved_failed.append((metadata, email, error))
        if self.failed_error is not None:
            raise self.failed_error
        return self.failed_result

    def mark_completed(self, metadata: SourceMetadata) -> StoredEmailResult:
        """Mark a row as completed."""
        self.completed_calls.append(metadata)
        return self.completed_result


class FakePublisher(ResultPublisher):
    """Collect published records."""

    def __init__(self) -> None:
        """Initialize published records."""
        self.records: list[StoredEmailResult] = []

    def publish(self, record: StoredEmailResult) -> None:
        """Store the published record."""
        self.records.append(record)


def build_record(value: dict[str, object]) -> ConsumedKafkaMessage:
    """Create a Kafka message envelope."""
    return ConsumedKafkaMessage(topic="input", partition=0, offset=1, value=value)


@pytest.mark.unit
def test_service_processes_and_publishes_successfully() -> None:
    """Successful processing should save and publish the record."""
    repository = FakeRepository()
    processor = FakeProcessor()
    publisher = FakePublisher()
    service = EmailProcessingService(repository=repository, processor=processor, publisher=publisher)

    service.handle_record(
        build_record(
            {"recipients": ["user@example.com"], "subject": "Hello", "body_path": "emails/body.txt"}
        )
    )

    assert len(repository.saved_processed) == 1
    assert len(repository.saved_failed) == 0
    assert len(publisher.records) == 1
    assert len(repository.completed_calls) == 1


@pytest.mark.unit
def test_service_persists_failure_without_publishing() -> None:
    """Processing failure should save an error row and skip publishing."""
    repository = FakeRepository()
    processor = FakeProcessor(error=RuntimeError("LLM failed"))
    publisher = FakePublisher()
    service = EmailProcessingService(repository=repository, processor=processor, publisher=publisher)

    service.handle_record(
        build_record(
            {"recipients": ["user@example.com"], "subject": "Hello", "body_path": "emails/body.txt"}
        )
    )

    assert len(repository.saved_processed) == 0
    assert len(repository.saved_failed) == 1
    assert publisher.records == []


@pytest.mark.unit
def test_service_skips_existing_completed_record() -> None:
    """Existing completed rows should not be published again."""
    repository = FakeRepository()
    repository.existing = build_completed_record()
    publisher = FakePublisher()
    service = EmailProcessingService(repository=repository, processor=FakeProcessor(), publisher=publisher)

    service.handle_record(build_record({"recipients": [], "subject": "Hello", "body_path": "emails/body.txt"}))

    assert len(repository.saved_processed) == 0
    assert publisher.records == []
    assert repository.completed_calls == []


@pytest.mark.unit
def test_service_publishes_existing_pending_row_and_marks_it_completed() -> None:
    """Existing pending rows should be published and marked completed."""
    repository = FakeRepository()
    repository.existing = build_pending_record()
    publisher = FakePublisher()
    service = EmailProcessingService(repository=repository, processor=FakeProcessor(), publisher=publisher)

    service.handle_record(build_record({"recipients": [], "subject": "Hello", "body_path": "emails/body.txt"}))

    assert len(publisher.records) == 1
    assert len(repository.completed_calls) == 1


@pytest.mark.unit
def test_service_skips_existing_failed_record() -> None:
    """Existing failed rows should not be published."""
    repository = FakeRepository()
    repository.existing = build_failed_record()
    publisher = FakePublisher()
    service = EmailProcessingService(repository=repository, processor=FakeProcessor(), publisher=publisher)

    service.handle_record(build_record({"recipients": [], "subject": "Hello", "body_path": "emails/body.txt"}))

    assert publisher.records == []


@pytest.mark.unit
def test_service_uses_existing_row_after_duplicate_insert() -> None:
    """Duplicate inserts should load the existing processed record."""
    repository = FakeRepository()
    repository.processed_error = errors.UniqueViolation()
    repository.existing_responses = [None, build_pending_record()]
    publisher = FakePublisher()
    service = EmailProcessingService(repository=repository, processor=FakeProcessor(), publisher=publisher)

    service.handle_record(
        build_record(
            {"recipients": ["user@example.com"], "subject": "Hello", "body_path": "emails/body.txt"}
        )
    )

    assert len(repository.saved_processed) == 1
    assert len(publisher.records) == 1
    assert len(repository.completed_calls) == 1
