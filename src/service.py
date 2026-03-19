"""Application service orchestration."""

from abc import ABC, abstractmethod

from psycopg2 import errors

from src.enums import ProcessingStatus
from src.models import AIProcessingResult, ConsumedKafkaMessage, EmailMessage, SourceMetadata, StoredEmailResult
from src.processing import EmailProcessor
from src.repository import EmailProcessingRepository


class ResultPublisher(ABC):
    """Abstract outbound result publisher."""

    @abstractmethod
    def publish(self, record: StoredEmailResult) -> None:
        """Publish summary and classification events."""


class EmailProcessingService:
    """Coordinate parsing, processing, persistence, and publishing."""

    def __init__(
        self,
        repository: EmailProcessingRepository,
        processor: EmailProcessor,
        publisher: ResultPublisher,
    ) -> None:
        """Initialize the service."""
        self._repository = repository
        self._processor = processor
        self._publisher = publisher

    def handle_record(self, record: ConsumedKafkaMessage) -> None:
        """Handle one Kafka record end to end."""
        metadata = record.source_metadata
        existing = self._repository.get_by_source(metadata)
        if existing is not None:
            self._handle_existing(existing)
            return

        email: EmailMessage | None = None
        try:
            email = record.to_email_message()
            result = self._processor.process(email)
            stored = self._save_processed_or_load_duplicate(metadata, email, result)
        except Exception as exc:
            stored = self._save_failed_or_load_duplicate(metadata, email, exc)
            self._handle_existing(stored)
            return

        self._handle_existing(stored)

    def _save_processed_or_load_duplicate(
        self,
        metadata: SourceMetadata,
        email: EmailMessage,
        result: AIProcessingResult,
    ) -> StoredEmailResult:
        """Persist a processed result or load the existing duplicate."""
        try:
            return self._repository.save_processed(metadata, email, result)
        except errors.UniqueViolation:
            return self._load_existing_result(metadata)

    def _save_failed_or_load_duplicate(
        self,
        metadata: SourceMetadata,
        email: EmailMessage | None,
        exc: Exception,
    ) -> StoredEmailResult:
        """Persist a failed result or load the existing duplicate."""
        try:
            return self._repository.save_failed(metadata, email, str(exc))
        except errors.UniqueViolation:
            return self._load_existing_result(metadata)

    def _load_existing_result(self, metadata: SourceMetadata) -> StoredEmailResult:
        """Load a record that won the duplicate race."""
        existing = self._repository.get_by_source(metadata)
        if existing is None:
            raise RuntimeError("Duplicate detected but no stored record was found.")
        return existing

    def _handle_existing(self, record: StoredEmailResult) -> None:
        """Handle a stored record based on its current state."""
        if record.status is ProcessingStatus.PENDING_PUBLISH:
            self._publisher.publish(record)
            self._repository.mark_completed(record.source_metadata)
