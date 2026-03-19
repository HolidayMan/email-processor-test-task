"""Shared application enums."""

from enum import StrEnum


class ClassificationLabel(StrEnum):
    """Supported email classification labels."""

    IMPORTANT = "important"
    PROMOTIONAL = "promotional"
    NOTIFICATION = "notification"
    SPAM = "spam"
    OTHER = "other"


class ProcessingStatus(StrEnum):
    """Persistence status for an email processing record."""

    PENDING_PUBLISH = "pending_publish"
    COMPLETED = "completed"
    FAILED = "failed"


class KafkaAutoOffsetReset(StrEnum):
    """Supported Kafka auto-offset reset policies."""

    EARLIEST = "earliest"
    LATEST = "latest"


class LLMProvider(StrEnum):
    """Supported LLM providers."""

    OPENAI = "openai"
