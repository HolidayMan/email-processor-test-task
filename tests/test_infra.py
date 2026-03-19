import pytest
from kafka import KafkaProducer


@pytest.mark.integration
def test_infra(db_conn, kafka_bootstrap: str):
    """Test that the test infrastructure is working"""
    assert db_conn is not None
    assert kafka_bootstrap is not None

    # Test database connection
    cursor = db_conn.cursor()
    cursor.execute("SELECT 1")
    assert cursor.fetchone()[0] == 1

    # Test Kafka connection
    producer = KafkaProducer(bootstrap_servers=kafka_bootstrap)
    assert producer is not None
    producer.close()
