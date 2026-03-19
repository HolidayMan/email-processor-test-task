"""Shared application models."""

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field


ClassificationLabel = Literal["important", "promotional", "notification", "spam", "other"]
ProcessingStatus = Literal["processed", "failed"]


class EmailMessage(BaseModel):
    """Inbound email payload from Kafka."""

    recipients: list[str] = Field(default_factory=list)
    subject: str
    body_path: str


class ConsumedKafkaMessage(BaseModel):
    """Kafka message envelope passed into the service layer."""

    topic: str
    partition: int
    offset: int
    value: dict[str, object]

    @property
    def source_metadata(self) -> "SourceMetadata":
        """Return Kafka metadata for deduplication."""
        return SourceMetadata(
            source_topic=self.topic,
            source_partition=self.partition,
            source_offset=self.offset,
        )

    def to_email_message(self) -> EmailMessage:
        """Validate the Kafka payload as an email message."""
        return EmailMessage.model_validate(self.value)


class SourceMetadata(BaseModel):
    """Kafka source metadata used for idempotency."""

    source_topic: str
    source_partition: int
    source_offset: int

    @property
    def kafka_key(self) -> str:
        """Build a deterministic Kafka key for output events."""
        return f"{self.source_topic}:{self.source_partition}:{self.source_offset}"


class AIProcessingResult(BaseModel):
    """Validated AI processing result."""

    classification: ClassificationLabel
    summary: str


class EmailProcessingState(BaseModel):
    """LangGraph state for email processing."""

    recipients: list[str]
    subject: str
    body_path: str
    body: str | None = None
    result: AIProcessingResult | None = None


class StoredEmailResult(BaseModel):
    """Email processing result persisted in PostgreSQL."""

    source_topic: str
    source_partition: int
    source_offset: int
    recipients: list[str] | None = None
    subject: str | None = None
    body_path: str | None = None
    classification: ClassificationLabel | None = None
    summary: str | None = None
    status: ProcessingStatus
    error: str | None = None
    processed_at: datetime
    created_at: datetime
    updated_at: datetime

    @property
    def source_metadata(self) -> SourceMetadata:
        """Return the stored Kafka metadata."""
        return SourceMetadata(
            source_topic=self.source_topic,
            source_partition=self.source_partition,
            source_offset=self.source_offset,
        )

    def to_summary_event(self) -> "SummaryResultEvent":
        """Build a summary Kafka event."""
        if self.summary is None:
            raise ValueError("Summary is missing for a processed record.")
        return SummaryResultEvent(
            source_topic=self.source_topic,
            source_partition=self.source_partition,
            source_offset=self.source_offset,
            recipients=self.recipients or [],
            subject=self.subject,
            body_path=self.body_path,
            summary=self.summary,
            processed_at=self.processed_at,
        )

    def to_classification_event(self) -> "ClassificationResultEvent":
        """Build a classification Kafka event."""
        if self.classification is None:
            raise ValueError("Classification is missing for a processed record.")
        return ClassificationResultEvent(
            source_topic=self.source_topic,
            source_partition=self.source_partition,
            source_offset=self.source_offset,
            recipients=self.recipients or [],
            subject=self.subject,
            body_path=self.body_path,
            classification=self.classification,
            processed_at=self.processed_at,
        )


class ResultEventBase(BaseModel):
    """Common fields for outbound Kafka events."""

    source_topic: str
    source_partition: int
    source_offset: int
    recipients: list[str] = Field(default_factory=list)
    subject: str | None = None
    body_path: str | None = None
    processed_at: datetime


class SummaryResultEvent(ResultEventBase):
    """Outbound summary Kafka message."""

    summary: str


class ClassificationResultEvent(ResultEventBase):
    """Outbound classification Kafka message."""

    classification: ClassificationLabel
