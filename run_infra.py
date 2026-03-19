"""Run local PostgreSQL and Kafka infrastructure with Testcontainers."""

import signal
from pathlib import Path
from threading import Event
from urllib.parse import urlparse

import psycopg2
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from testcontainers.kafka import KafkaContainer
from testcontainers.postgres import PostgresContainer

from src.settings import AppSettings, get_settings


INIT_SQL_PATH = Path(__file__).with_name("init.sql")


def main() -> None:
    """Start PostgreSQL and Kafka containers and wait for Ctrl+C."""
    settings = get_settings()
    stop_event = Event()

    def _handle_signal(_signum: int, _frame: object | None) -> None:
        stop_event.set()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    with PostgresContainer("postgres:18-alpine") as postgres, KafkaContainer("confluentinc/cp-kafka:7.9.0") as kafka:
        postgres_url = postgres.get_connection_url().replace("+psycopg2", "")
        kafka_bootstrap = kafka.get_bootstrap_server()
        _apply_schema(postgres_url)
        _create_topics(
            kafka_bootstrap,
            [
                settings.KAFKA_INPUT_TOPIC,
                settings.KAFKA_SUMMARY_TOPIC,
                settings.KAFKA_CLASSIFICATION_TOPIC,
            ],
            settings.KAFKA_TOPIC_PARTITIONS,
        )
        _print_connection_hints(
            postgres_url=postgres_url,
            kafka_bootstrap=kafka_bootstrap,
            settings=settings,
        )
        print("Infrastructure is ready. Press Ctrl+C to stop.")
        while not stop_event.wait(1):
            continue


def _apply_schema(postgres_url: str) -> None:
    """Apply the SQL schema to PostgreSQL."""
    connection = psycopg2.connect(postgres_url)
    connection.autocommit = True
    try:
        with connection.cursor() as cursor:
            cursor.execute(INIT_SQL_PATH.read_text(encoding="utf-8"))
    finally:
        connection.close()


def _create_topics(bootstrap_servers: str, topic_names: list[str], partitions: int) -> None:
    """Create required Kafka topics."""
    admin = KafkaAdminClient(bootstrap_servers=bootstrap_servers)
    try:
        topics = [
            NewTopic(name=topic_name, num_partitions=partitions, replication_factor=1)
            for topic_name in topic_names
        ]
        admin.create_topics(new_topics=topics, validate_only=False)
    except TopicAlreadyExistsError:
        return
    finally:
        admin.close()


def _print_connection_hints(postgres_url: str, kafka_bootstrap: str, settings: AppSettings) -> None:
    """Print effective local environment values."""
    parsed = urlparse(postgres_url)
    values = {
        "POSTGRES_HOST": parsed.hostname,
        "POSTGRES_PORT": parsed.port,
        "POSTGRES_DB": parsed.path.lstrip("/"),
        "POSTGRES_USER": parsed.username,
        "POSTGRES_PASSWORD": parsed.password,
        "KAFKA_BOOTSTRAP_SERVERS": kafka_bootstrap,
        "KAFKA_INPUT_TOPIC": settings.KAFKA_INPUT_TOPIC,
        "KAFKA_SUMMARY_TOPIC": settings.KAFKA_SUMMARY_TOPIC,
        "KAFKA_CLASSIFICATION_TOPIC": settings.KAFKA_CLASSIFICATION_TOPIC,
    }
    print("Use these environment values for the service:")
    for key, value in values.items():
        print(f"{key}={value}")
    print("\nCopy-paste exports:")
    for key, value in values.items():
        print(f"export {key}={value}")


if __name__ == "__main__":
    main()
