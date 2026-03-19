# conftest.py

import pytest
import psycopg2
from pathlib import Path
from testcontainers.kafka import KafkaContainer
from testcontainers.postgres import PostgresContainer

INIT_SQL = Path(__file__).parent.parent / "init.sql"


@pytest.fixture(scope="session")
def postgres_container():
    with PostgresContainer("postgres:18-alpine") as postgres:
        conn = psycopg2.connect(postgres.get_connection_url().replace("+psycopg2", ""))
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(INIT_SQL.read_text())
        conn.close()
        yield postgres


@pytest.fixture(scope="session")
def kafka_container():
    with KafkaContainer("confluentinc/cp-kafka:7.9.0") as kafka:
        yield kafka


@pytest.fixture(scope="session")
def postgres_url(postgres_container):
    return postgres_container.get_connection_url().replace("+psycopg2", "")


@pytest.fixture
def db_conn(postgres_url):
    conn = psycopg2.connect(postgres_url)
    conn.autocommit = True
    yield conn
    conn.close()


@pytest.fixture(autouse=True)
def clean_db(db_conn):
    yield
    with db_conn.cursor() as cur:
        cur.execute("TRUNCATE email_processing_results RESTART IDENTITY CASCADE")


@pytest.fixture(scope="session")
def kafka_bootstrap(kafka_container) -> str:
    return kafka_container.get_bootstrap_server()
