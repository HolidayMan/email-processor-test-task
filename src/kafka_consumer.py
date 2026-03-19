"""Kafka consumer and producer wiring."""

import json
import logging
from collections import defaultdict

from kafka import KafkaConsumer, KafkaProducer
from kafka.structs import OffsetAndMetadata, TopicPartition

from src.models import ConsumedKafkaMessage, StoredEmailResult
from src.service import EmailProcessingService, ResultPublisher
from src.settings import AppSettings


LOGGER = logging.getLogger(__name__)


def build_kafka_consumer(settings: AppSettings) -> KafkaConsumer:
    """Build the Kafka consumer for inbound messages."""
    return KafkaConsumer(
        settings.KAFKA_INPUT_TOPIC,
        bootstrap_servers=settings.kafka_bootstrap_servers_list,
        group_id=settings.KAFKA_CONSUMER_GROUP,
        enable_auto_commit=False,
        auto_offset_reset=settings.KAFKA_AUTO_OFFSET_RESET,
        max_poll_records=settings.KAFKA_MAX_POLL_RECORDS,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    )


def build_kafka_producer(settings: AppSettings) -> KafkaProducer:
    """Build the Kafka producer for outbound messages."""
    return KafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers_list,
        key_serializer=lambda value: value.encode("utf-8"),
        value_serializer=_serialize_json,
    )


class KafkaResultPublisher(ResultPublisher):
    """Publish processed email results to Kafka topics."""

    def __init__(
        self,
        producer: KafkaProducer,
        summary_topic: str,
        classification_topic: str,
        publish_timeout_seconds: int,
    ) -> None:
        """Initialize the publisher."""
        self._producer = producer
        self._summary_topic = summary_topic
        self._classification_topic = classification_topic
        self._publish_timeout_seconds = publish_timeout_seconds

    def publish(self, record: StoredEmailResult) -> None:
        """Publish summary and classification results."""
        metadata_key = record.source_metadata.kafka_key
        summary_event = record.to_summary_event()
        classification_event = record.to_classification_event()

        summary_future = self._producer.send(
            self._summary_topic,
            key=metadata_key,
            value=summary_event.model_dump(mode="json"),
        )
        classification_future = self._producer.send(
            self._classification_topic,
            key=metadata_key,
            value=classification_event.model_dump(mode="json"),
        )

        try:
            summary_future.get(timeout=self._publish_timeout_seconds)
        except Exception:
            LOGGER.exception(
                "Summary publish failed for Kafka key=%s; classification may have already been sent.",
                metadata_key,
            )
            raise

        try:
            classification_future.get(timeout=self._publish_timeout_seconds)
        except Exception:
            LOGGER.exception(
                "Classification publish failed for Kafka key=%s after summary was already sent.",
                metadata_key,
            )
            raise


class KafkaConsumerRunner:
    """Run the Kafka consumer loop."""

    def __init__(
        self,
        consumer: KafkaConsumer,
        service: EmailProcessingService,
        poll_timeout_ms: int,
    ) -> None:
        """Initialize the consumer runner."""
        self._consumer = consumer
        self._service = service
        self._poll_timeout_ms = poll_timeout_ms

    def process_batch(self) -> int:
        """Poll and process a single Kafka batch."""
        polled_records = self._consumer.poll(timeout_ms=self._poll_timeout_ms)
        processed_count = 0
        commit_offsets: dict[TopicPartition, int] = defaultdict(int)

        for partition, records in polled_records.items():
            for record in records:
                try:
                    message = ConsumedKafkaMessage(
                        topic=record.topic,
                        partition=record.partition,
                        offset=record.offset,
                        value=record.value,
                    )
                    LOGGER.info(
                        "Processing Kafka record topic=%s partition=%s offset=%s",
                        record.topic,
                        record.partition,
                        record.offset,
                    )
                    self._service.handle_record(message)
                except Exception:
                    LOGGER.exception(
                        "Failed to process Kafka record topic=%s partition=%s offset=%s",
                        record.topic,
                        record.partition,
                        record.offset,
                    )
                    break

                commit_offsets[partition] = max(commit_offsets[partition], record.offset + 1)
                processed_count += 1

        self._commit_offsets(commit_offsets)

        return processed_count

    def run_forever(self) -> None:
        """Run the consumer loop until interrupted."""
        try:
            while True:
                try:
                    self.process_batch()
                except KeyboardInterrupt:
                    raise
                except Exception:
                    LOGGER.exception("Kafka consumer loop failed; continuing.")
        finally:
            self._consumer.close()

    def _commit_offsets(self, offsets: dict[TopicPartition, int]) -> None:
        """Commit processed offsets for all successful partitions in the batch."""
        if not offsets:
            return

        self._consumer.commit(
            {
                partition: OffsetAndMetadata(offset, "", None)
                for partition, offset in offsets.items()
            }
        )


def _serialize_json(value: dict[str, object]) -> bytes:
    """Serialize a JSON payload for Kafka."""
    return json.dumps(value).encode("utf-8")
