"""Shared pytest fixtures."""

from pathlib import Path
from urllib.parse import urlparse
from uuid import uuid4

import psycopg2
import pytest
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from testcontainers.kafka import KafkaContainer
from testcontainers.postgres import PostgresContainer


INIT_SQL = Path(__file__).resolve().parent.parent / "init.sql"


@pytest.fixture(scope="session")
def postgres_container() -> PostgresContainer:
    """Start PostgreSQL for integration tests."""
    try:
        with PostgresContainer("postgres:18-alpine") as postgres:
            connection = psycopg2.connect(postgres.get_connection_url().replace("+psycopg2", ""))
            connection.autocommit = True
            with connection.cursor() as cursor:
                cursor.execute(INIT_SQL.read_text(encoding="utf-8"))
            connection.close()
            yield postgres
    except Exception as exc:
        pytest.skip(f"Docker is unavailable for PostgreSQL Testcontainers: {exc}")


@pytest.fixture(scope="session")
def kafka_container() -> KafkaContainer:
    """Start Kafka for integration tests."""
    try:
        with KafkaContainer("confluentinc/cp-kafka:7.9.0") as kafka:
            yield kafka
    except Exception as exc:
        pytest.skip(f"Docker is unavailable for Kafka Testcontainers: {exc}")


@pytest.fixture(scope="session")
def postgres_url(postgres_container: PostgresContainer) -> str:
    """Return a psycopg2-compatible PostgreSQL URL."""
    return postgres_container.get_connection_url().replace("+psycopg2", "")


@pytest.fixture(scope="session")
def postgres_params(postgres_url: str) -> dict[str, str | int]:
    """Split the PostgreSQL URL into connection parameters."""
    parsed = urlparse(postgres_url)
    return {
        "host": parsed.hostname or "localhost",
        "port": parsed.port or 5432,
        "db": parsed.path.lstrip("/"),
        "user": parsed.username or "postgres",
        "password": parsed.password or "postgres",
    }


@pytest.fixture
def db_conn(postgres_url: str):
    """Open a PostgreSQL connection for a test."""
    connection = psycopg2.connect(postgres_url)
    connection.autocommit = True
    try:
        yield connection
    finally:
        connection.close()


@pytest.fixture
def clean_db(db_conn) -> None:
    """Clean the database table before and after a test."""
    with db_conn.cursor() as cursor:
        cursor.execute("TRUNCATE email_processing_results RESTART IDENTITY")
    yield
    with db_conn.cursor() as cursor:
        cursor.execute("TRUNCATE email_processing_results RESTART IDENTITY")


@pytest.fixture(scope="session")
def kafka_bootstrap(kafka_container: KafkaContainer) -> str:
    """Return the Kafka bootstrap server."""
    return kafka_container.get_bootstrap_server()


@pytest.fixture
def create_topics(kafka_bootstrap: str):
    """Create unique Kafka topics for a test."""

    def _create() -> dict[str, str]:
        suffix = uuid4().hex
        topics = {
            "input": f"email.processing.input.{suffix}",
            "summary": f"email.processing.summary.{suffix}",
            "classification": f"email.processing.classification.{suffix}",
        }

        admin = KafkaAdminClient(bootstrap_servers=kafka_bootstrap)
        try:
            new_topics = [
                NewTopic(name=topic_name, num_partitions=1, replication_factor=1)
                for topic_name in topics.values()
            ]
            admin.create_topics(new_topics=new_topics, validate_only=False)
        except TopicAlreadyExistsError:
            pass
        finally:
            admin.close()

        return topics

    return _create
