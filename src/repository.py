"""PostgreSQL repository for email processing results."""

from contextlib import contextmanager
from typing import Iterator

from psycopg2.extensions import connection
from psycopg2.extras import RealDictCursor, RealDictRow

from src.enums import ProcessingStatus
from src.models import AIProcessingResult, EmailMessage, SourceMetadata, StoredEmailResult


class EmailProcessingRepository:
    """Persist and retrieve email processing results."""

    def __init__(self, connection: connection) -> None:
        """Initialize the repository."""
        self._connection = connection

    @contextmanager
    def _cursor(self) -> Iterator[RealDictCursor]:
        """Open a database cursor without transaction management."""
        cursor = self._connection.cursor(cursor_factory=RealDictCursor)
        try:
            yield cursor
        finally:
            cursor.close()

    @contextmanager
    def _transaction(self) -> Iterator[RealDictCursor]:
        """Open a transaction-scoped cursor."""
        with self._cursor() as cursor:
            try:
                yield cursor
                self._connection.commit()
            except Exception:
                self._connection.rollback()
                raise

    def get_by_source(self, metadata: SourceMetadata) -> StoredEmailResult | None:
        """Load an existing processing result by Kafka metadata."""
        with self._cursor() as cursor:
            cursor.execute(
                """
                SELECT
                    source_topic,
                    source_partition,
                    source_offset,
                    recipients,
                    subject,
                    body_path,
                    classification,
                    summary,
                    status,
                    error,
                    processed_at,
                    created_at,
                    updated_at
                FROM email_processing_results
                WHERE source_topic = %s
                  AND source_partition = %s
                  AND source_offset = %s
                """,
                (metadata.source_topic, metadata.source_partition, metadata.source_offset),
            )
            row = cursor.fetchone()

        return self._map_row(row) if row is not None else None

    def save_processed(
        self,
        metadata: SourceMetadata,
        email: EmailMessage,
        result: AIProcessingResult,
    ) -> StoredEmailResult:
        """Insert an AI-processed row that still needs Kafka publishing."""
        with self._transaction() as cursor:
            cursor.execute(
                """
                INSERT INTO email_processing_results (
                    source_topic,
                    source_partition,
                    source_offset,
                    recipients,
                    subject,
                    body_path,
                    classification,
                    summary,
                    status,
                    error
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, NULL)
                RETURNING
                    source_topic,
                    source_partition,
                    source_offset,
                    recipients,
                    subject,
                    body_path,
                    classification,
                    summary,
                    status,
                    error,
                    processed_at,
                    created_at,
                    updated_at
                """,
                (
                    metadata.source_topic,
                    metadata.source_partition,
                    metadata.source_offset,
                    email.recipients,
                    email.subject,
                    email.body_path,
                    result.classification,
                    result.summary,
                    ProcessingStatus.PENDING_PUBLISH,
                ),
            )
            row = cursor.fetchone()

        return self._map_row(row)

    def mark_completed(self, metadata: SourceMetadata) -> StoredEmailResult:
        """Mark a published row as fully completed."""
        with self._transaction() as cursor:
            cursor.execute(
                """
                UPDATE email_processing_results
                SET status = %s,
                    updated_at = NOW()
                WHERE source_topic = %s
                  AND source_partition = %s
                  AND source_offset = %s
                RETURNING
                    source_topic,
                    source_partition,
                    source_offset,
                    recipients,
                    subject,
                    body_path,
                    classification,
                    summary,
                    status,
                    error,
                    processed_at,
                    created_at,
                    updated_at
                """,
                (
                    ProcessingStatus.COMPLETED,
                    metadata.source_topic,
                    metadata.source_partition,
                    metadata.source_offset,
                ),
            )
            row = cursor.fetchone()

        return self._map_row(row)

    def save_failed(
        self,
        metadata: SourceMetadata,
        email: EmailMessage | None,
        error: str,
    ) -> StoredEmailResult:
        """Insert a failed email result."""
        with self._transaction() as cursor:
            cursor.execute(
                """
                INSERT INTO email_processing_results (
                    source_topic,
                    source_partition,
                    source_offset,
                    recipients,
                    subject,
                    body_path,
                    classification,
                    summary,
                    status,
                    error
                )
                VALUES (%s, %s, %s, %s, %s, %s, NULL, NULL, %s, %s)
                RETURNING
                    source_topic,
                    source_partition,
                    source_offset,
                    recipients,
                    subject,
                    body_path,
                    classification,
                    summary,
                    status,
                    error,
                    processed_at,
                    created_at,
                    updated_at
                """,
                (
                    metadata.source_topic,
                    metadata.source_partition,
                    metadata.source_offset,
                    email.recipients if email is not None else None,
                    email.subject if email is not None else None,
                    email.body_path if email is not None else None,
                    ProcessingStatus.FAILED,
                    error,
                ),
            )
            row = cursor.fetchone()

        return self._map_row(row)

    @staticmethod
    def _map_row(row: RealDictRow | None) -> StoredEmailResult:
        """Convert a database row into a model."""
        if row is None:
            raise ValueError("Expected a database row but received None.")
        return StoredEmailResult.model_validate(dict(row))
