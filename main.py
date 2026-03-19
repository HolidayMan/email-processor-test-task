"""Service entrypoint."""

import logging

import psycopg2

from src.kafka_consumer import KafkaConsumerRunner, KafkaResultPublisher, build_kafka_consumer, build_kafka_producer
from src.llm import build_llm_client
from src.processing import EmailProcessor
from src.repository import EmailProcessingRepository
from src.service import EmailProcessingService
from src.settings import get_settings
from src.storage import LocalBlobStorage


def main() -> None:
    """Start the email processing service."""
    settings = get_settings()
    logging.basicConfig(
        level=getattr(logging, settings.LOG_LEVEL.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )

    connection = psycopg2.connect(settings.postgres_url)
    connection.autocommit = False
    producer = build_kafka_producer(settings)
    consumer = build_kafka_consumer(settings)

    try:
        repository = EmailProcessingRepository(connection)
        blob_storage = LocalBlobStorage(settings.blob_root_path)
        llm_client = build_llm_client(settings)
        processor = EmailProcessor(blob_storage=blob_storage, llm_client=llm_client)
        publisher = KafkaResultPublisher(
            producer=producer,
            summary_topic=settings.KAFKA_SUMMARY_TOPIC,
            classification_topic=settings.KAFKA_CLASSIFICATION_TOPIC,
            publish_timeout_seconds=settings.KAFKA_PUBLISH_TIMEOUT_SECONDS,
        )
        service = EmailProcessingService(
            repository=repository,
            processor=processor,
            publisher=publisher,
        )
        runner = KafkaConsumerRunner(
            consumer=consumer,
            service=service,
            poll_timeout_ms=settings.KAFKA_POLL_TIMEOUT_MS,
        )
        runner.run_forever()
    except KeyboardInterrupt:
        logging.getLogger(__name__).info("Stopping service.")
    finally:
        consumer.close()
        producer.close()
        connection.close()


if __name__ == "__main__":
    main()
