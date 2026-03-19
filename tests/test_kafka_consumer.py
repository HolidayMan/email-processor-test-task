"""Unit tests for Kafka consumer runner behavior."""

from types import SimpleNamespace

import pytest
from kafka.structs import OffsetAndMetadata, TopicPartition

from src.kafka_consumer import KafkaConsumerRunner


class FakeService:
    """Service stub for Kafka runner tests."""

    def __init__(self, fail_offsets: set[int] | None = None) -> None:
        """Initialize the stub."""
        self._fail_offsets = fail_offsets or set()
        self.handled_offsets: list[int] = []

    def handle_record(self, record) -> None:  # type: ignore[no-untyped-def]
        """Handle or fail a record."""
        self.handled_offsets.append(record.offset)
        if record.offset in self._fail_offsets:
            raise RuntimeError(f"boom-{record.offset}")


class FakeConsumer:
    """Consumer stub for Kafka runner tests."""

    def __init__(self, poll_responses: list[object]) -> None:
        """Initialize the consumer."""
        self._poll_responses = poll_responses
        self.commit_calls: list[dict[TopicPartition, OffsetAndMetadata]] = []
        self.closed = False

    def poll(self, timeout_ms: int):  # type: ignore[no-untyped-def]
        """Return the next configured poll response."""
        _ = timeout_ms
        response = self._poll_responses.pop(0)
        if isinstance(response, BaseException):
            raise response
        return response

    def commit(self, offsets: dict[TopicPartition, OffsetAndMetadata]) -> None:
        """Record committed offsets."""
        self.commit_calls.append(offsets)

    def close(self) -> None:
        """Mark the consumer as closed."""
        self.closed = True


def build_raw_record(topic: str, partition: int, offset: int, value: dict[str, object]) -> SimpleNamespace:
    """Build a Kafka-like raw consumer record."""
    return SimpleNamespace(topic=topic, partition=partition, offset=offset, value=value)


@pytest.mark.unit
def test_process_batch_commits_max_offset_per_partition() -> None:
    """Runner should batch-commit the highest successful offset per partition."""
    poll_response = {
        TopicPartition("input", 0): [
            build_raw_record("input", 0, 0, {"recipients": [], "subject": "a", "body_path": "emails/a.txt"}),
            build_raw_record("input", 0, 1, {"recipients": [], "subject": "b", "body_path": "emails/b.txt"}),
        ],
        TopicPartition("input", 1): [
            build_raw_record("input", 1, 0, {"recipients": [], "subject": "c", "body_path": "emails/c.txt"}),
        ],
    }
    consumer = FakeConsumer([poll_response])
    runner = KafkaConsumerRunner(consumer=consumer, service=FakeService(), poll_timeout_ms=1000)

    processed_count = runner.process_batch()

    assert processed_count == 3
    assert len(consumer.commit_calls) == 1
    assert consumer.commit_calls[0] == {
        TopicPartition("input", 0): OffsetAndMetadata(2, "", -1),
        TopicPartition("input", 1): OffsetAndMetadata(1, "", -1),
    }


@pytest.mark.unit
def test_process_batch_stops_committing_past_failed_offset_in_partition() -> None:
    """Runner should stop processing the failing partition and commit only prior successes."""
    poll_response = {
        TopicPartition("input", 0): [
            build_raw_record("input", 0, 0, {"recipients": [], "subject": "a", "body_path": "emails/a.txt"}),
            build_raw_record("input", 0, 1, {"recipients": [], "subject": "b", "body_path": "emails/b.txt"}),
            build_raw_record("input", 0, 2, {"recipients": [], "subject": "c", "body_path": "emails/c.txt"}),
        ],
        TopicPartition("input", 1): [
            build_raw_record("input", 1, 0, {"recipients": [], "subject": "d", "body_path": "emails/d.txt"}),
        ],
    }
    service = FakeService(fail_offsets={1})
    consumer = FakeConsumer([poll_response])
    runner = KafkaConsumerRunner(consumer=consumer, service=service, poll_timeout_ms=1000)

    processed_count = runner.process_batch()

    assert processed_count == 2
    assert service.handled_offsets == [0, 1, 0]
    assert consumer.commit_calls[0] == {
        TopicPartition("input", 0): OffsetAndMetadata(1, "", -1),
        TopicPartition("input", 1): OffsetAndMetadata(1, "", -1),
    }


@pytest.mark.unit
def test_run_forever_continues_after_transient_error_and_closes_consumer() -> None:
    """Runner should log-and-continue on transient errors and close the consumer on exit."""
    consumer = FakeConsumer([RuntimeError("network"), KeyboardInterrupt()])
    runner = KafkaConsumerRunner(consumer=consumer, service=FakeService(), poll_timeout_ms=1000)

    with pytest.raises(KeyboardInterrupt):
        runner.run_forever()

    assert consumer.closed is True
